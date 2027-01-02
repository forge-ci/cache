#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.13"
# ///
"""cache-server: sessions, replay and a store, over HTTP.

Deployment 2 of `docs/design.md`. The server decides; the client transfers.

    POST /sessions                      open a session   -> {id, ...}
    GET  /sessions/{id}                 session + events
    GET  /sessions?repo=&limit=         recent sessions
    POST /sessions/{id}/restore         plan a restore    -> {hit, layers[], signature}
    POST /sessions/{id}/present         is this fingerprint stored already -> {present}
    POST /sessions/{id}/publish         upload layer bytes -> {kind, seq, digest}
    GET  /blobs/{digest}                the bytes a restore named, digest-checked
    POST /sessions/{id}/close           seal it           -> {status}
    POST /sessions/{id}/replay          re-derive it      -> {identical, steps[]}
    GET  /health                        liveness + counts

Every session operation appends to `sqlite.db`; nothing is updated in place.
`restore` returns a *decision* and the layer digests -- the following `GET
/blobs/...` is what moves bytes, so a client can decide not to download.

Errors are HTTP codes with a JSON body: 400 malformed input or an unusable
digest, 401 no valid token, 403 a token without the access or the scope, 404
unknown session/blob, 409 an operation on a sealed session, 500 an unexpected
failure. A cache server that returns 500 for "no cache" would be a
worse cache than no cache at all, so a miss is a 200 with `"hit": false`.
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import sys
import threading
import time
import urllib.parse
from collections.abc import Callable, Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from enum import Enum
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Protocol, TypedDict

from cachelib._env import EnvKey, get_env, get_env_flag, get_env_int
from cachelib.access import (
    Access,
    AccessPolicy,
    Grant,
    PolicyError,
    load_policy,
    single_token_policy,
)
from cachelib.chain import PushPlan, RestorePlan, plan_push, plan_restore
from cachelib.fingerprint import Fingerprint
from cachelib.manifest import FULL, Key, LayerKind, Manifest, ManifestError
from cachelib.retention import (
    DEFAULT_MAX_IDLE_S,
    SweepGuard,
    SweepReport,
    SweepReportWire,
    SweepScheduler,
    sweep_all,
)
from cachelib.sessions import (
    EventOutcome,
    ReplayStep,
    ReplayStepWire,
    Session,
    SessionEvent,
    SessionEventWire,
    SessionLog,
    SessionOp,
    SessionStatus,
    publish_signature,
    record_publish,
    record_restore,
    replay,
    restore_signature,
)
from cachelib.store import FileStore
from cachelib.store_lock import StoreInUse, hold_store
from cachelib.verified import VerifiedBlobs

QueryParams = dict[str, list[str]]


class HttpMethod(Enum):
    GET = "GET"
    POST = "POST"


class RouteName(Enum):
    SESSIONS = "sessions"
    SESSION = "session"
    RESTORE = "restore"
    PUBLISH = "publish"
    PRESENT = "present"
    CLOSE = "close"
    REPLAY = "replay"
    BLOB = "blob"
    LAYER_BLOB = "layer_blob"
    SWEEP = "sweep"
    HEALTH = "health"


MAX_PUBLISH_BYTES = get_env_int(EnvKey.CACHECTL_MAX_PUBLISH_BYTES, 8 << 30)
# A refused body up to this size is read and dropped, so that the client gets the
# answer. For a larger one the connection is closed.
MAX_DRAIN_BYTES = 1 << 20
# A session that restored and was never closed is taken for dead after this long.
# Until then a sweep leaves its chain alone.
RUNNING_RESTORE_S = 24 * 3600


class WireSerializable(Protocol):
    def to_wire(self) -> Mapping[str, object]: ...


class ErrorWire(TypedDict):
    error: str


class HealthWire(TypedDict):
    ok: bool
    store: str
    db: str
    keys: int
    has_sessions: bool


class SessionWire(TypedDict, total=False):
    id: str
    repo: str
    family: str
    platform: str
    identity: str
    ref: str
    sha: str
    run_id: str
    job: str
    started_at: str
    status: str
    events: list[SessionEventWire]


class SessionsListWire(TypedDict):
    sessions: list[SessionWire]


class RestoreLayerWire(TypedDict):
    seq: int
    digest: str
    bytes: int
    kind: str


class RestoreWire(TypedDict):
    hit: bool
    reason: str
    layers: list[RestoreLayerWire]
    bytes: int
    signature: str


class PublishWire(TypedDict):
    kind: str
    seq: int
    digest: str
    bytes: int
    signature: str


class PresentWire(TypedDict):
    present: bool


class SweepWire(TypedDict):
    dry_run: bool
    keys: int
    reports: list[SweepReportWire]


class CloseWire(TypedDict):
    id: str
    status: str
    outcome: str


class ReplayWire(TypedDict):
    session: str
    dry_run: bool
    identical: bool
    steps: list[ReplayStepWire]


@dataclass(frozen=True)
class ErrorResponse:
    error: str

    def to_wire(self) -> ErrorWire:
        return {"error": self.error}


@dataclass(frozen=True)
class HealthResponse:
    ok: bool
    store: str
    db: str
    keys: int
    has_sessions: bool

    def to_wire(self) -> HealthWire:
        return {
            "ok": self.ok,
            "store": self.store,
            "db": self.db,
            "keys": self.keys,
            "has_sessions": self.has_sessions,
        }


@dataclass(frozen=True)
class SessionResponse:
    id: str
    repo: str
    family: str
    platform: str
    identity: str
    ref: str
    sha: str
    run_id: str
    job: str
    started_at: str
    status: SessionStatus
    events: tuple[SessionEvent, ...] | None = None

    @classmethod
    def from_session(
        cls,
        session: Session,
        events: tuple[SessionEvent, ...] | None = None,
    ) -> SessionResponse:
        return cls(
            id=session.id,
            repo=session.key.repo,
            family=session.key.family,
            platform=session.key.platform,
            identity=session.identity,
            ref=session.ref,
            sha=session.sha,
            run_id=session.run_id,
            job=session.job,
            started_at=session.started_at,
            status=session.status,
            events=events,
        )

    def to_wire(self) -> SessionWire:
        wire: SessionWire = {
            "id": self.id,
            "repo": self.repo,
            "family": self.family,
            "platform": self.platform,
            "identity": self.identity,
            "ref": self.ref,
            "sha": self.sha,
            "run_id": self.run_id,
            "job": self.job,
            "started_at": self.started_at,
            "status": self.status.value,
        }
        if self.events is not None:
            wire["events"] = [event.to_wire() for event in self.events]
        return wire


@dataclass(frozen=True)
class SessionsListResponse:
    sessions: tuple[SessionResponse, ...]

    def to_wire(self) -> SessionsListWire:
        return {"sessions": [session.to_wire() for session in self.sessions]}


@dataclass(frozen=True)
class RestoreLayerResponse:
    seq: int
    digest: str
    bytes: int
    kind: LayerKind

    def to_wire(self) -> RestoreLayerWire:
        return {
            "seq": self.seq,
            "digest": self.digest,
            "bytes": self.bytes,
            "kind": self.kind.value,
        }


@dataclass(frozen=True)
class RestoreResponse:
    hit: bool
    reason: str
    layers: tuple[RestoreLayerResponse, ...]
    bytes: int
    signature: str

    def to_wire(self) -> RestoreWire:
        return {
            "hit": self.hit,
            "reason": self.reason,
            "layers": [layer.to_wire() for layer in self.layers],
            "bytes": self.bytes,
            "signature": self.signature,
        }


@dataclass(frozen=True)
class PublishResponse:
    kind: LayerKind
    seq: int
    digest: str
    bytes: int
    signature: str

    def to_wire(self) -> PublishWire:
        return {
            "kind": self.kind.value,
            "seq": self.seq,
            "digest": self.digest,
            "bytes": self.bytes,
            "signature": self.signature,
        }


@dataclass(frozen=True)
class PresentResponse:
    present: bool

    def to_wire(self) -> PresentWire:
        return {"present": self.present}


@dataclass(frozen=True)
class SweepResponse:
    dry_run: bool
    keys: int
    reports: tuple[SweepReport, ...]

    def to_wire(self) -> SweepWire:
        return {
            "dry_run": self.dry_run,
            "keys": self.keys,
            "reports": [report.to_wire() for report in self.reports],
        }


@dataclass(frozen=True)
class CloseResponse:
    id: str
    status: SessionStatus
    outcome: SessionStatus

    def to_wire(self) -> CloseWire:
        return {
            "id": self.id,
            "status": self.status.value,
            "outcome": self.outcome.value,
        }


@dataclass(frozen=True)
class ReplayResponse:
    session: str
    dry_run: bool
    identical: bool
    steps: tuple[ReplayStep, ...]

    def to_wire(self) -> ReplayWire:
        return {
            "session": self.session,
            "dry_run": self.dry_run,
            "identical": self.identical,
            "steps": [step.to_wire() for step in self.steps],
        }


@dataclass(frozen=True)
class OpenSessionRequest:
    repo: str
    family: str
    platform: str
    identity: str
    ref: str
    sha: str
    run_id: str
    job: str

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> OpenSessionRequest:
        required: dict[str, str] = {}
        for field_name in ("repo", "family", "platform", "identity"):
            value = raw.get(field_name)
            if not isinstance(value, str) or not value:
                raise ValueError(f"{field_name} is required")
            required[field_name] = value
        return cls(
            repo=required["repo"],
            family=required["family"],
            platform=required["platform"],
            identity=required["identity"],
            ref=_optional_str(raw, "ref"),
            sha=_optional_str(raw, "sha"),
            run_id=_optional_str(raw, "run_id"),
            job=_optional_str(raw, "job"),
        )


@dataclass(frozen=True)
class SweepRequest:
    keep: int
    max_bytes: int | None
    protect: frozenset[str]
    dry_run: bool
    max_idle_s: int | None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> SweepRequest:
        raw_keep = raw.get("keep", 2)
        if isinstance(raw_keep, bool) or not isinstance(raw_keep, (int, str)):
            raise ValueError("keep must be an integer")
        keep = int(raw_keep)
        if keep < 1:
            # Validate the request, not the store: a bad keep is a bad keep even
            # when there is nothing to sweep.
            raise ValueError("keep must be at least 1")
        raw_max_bytes = raw.get("max_bytes")
        if raw_max_bytes is None:
            max_bytes: int | None = None
        elif isinstance(raw_max_bytes, bool) or not isinstance(raw_max_bytes, int):
            raise ValueError("max_bytes must be an integer or null")
        else:
            max_bytes = raw_max_bytes
        raw_protect = raw.get("protect")
        if raw_protect is None:
            protect: frozenset[str] = frozenset()
        elif isinstance(raw_protect, list) and all(isinstance(item, str) for item in raw_protect):
            protect = frozenset(raw_protect)
        else:
            raise ValueError("protect must be a list of digest strings")
        return cls(
            keep=keep,
            max_bytes=max_bytes,
            protect=protect,
            dry_run=bool(raw.get("dry_run", True)),
            max_idle_s=_positive_or_null(raw, "max_idle_s", DEFAULT_MAX_IDLE_S),
        )


@dataclass(frozen=True)
class CloseRequest:
    outcome: SessionStatus
    detail: str

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> CloseRequest:
        raw_outcome = raw.get("outcome", SessionStatus.CLOSED.value)
        if not isinstance(raw_outcome, str):
            raise ValueError("outcome must be a string")
        outcome = SessionStatus.parse(raw_outcome)
        if outcome is SessionStatus.OPEN:
            raise ValueError("close outcome must be 'closed' or 'failed'")
        return cls(outcome=outcome, detail=_optional_str(raw, "detail"))


@dataclass(frozen=True)
class ReplayRequest:
    dry_run: bool

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> ReplayRequest:
        return cls(dry_run=bool(raw.get("dry_run", True)))


def _positive_or_null(  # pyrighter: edge
    raw: Mapping[str, object], field_name: str, default: int
) -> int | None:
    value = raw.get(field_name, default)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{field_name} must be a positive integer or null")
    return value


def _optional_str(raw: Mapping[str, object], field_name: str) -> str:
    value = raw.get(field_name, "")
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    return value


class Conflict(ValueError):
    """Well-formed request, forbidden by the session's state (409, not 400)."""


class Forbidden(Exception):
    """A valid token without the access or the scope for this (403)."""


class ChunkMirror(Protocol):
    """The mirror verifies bytes and atomically installs a restored destination."""

    def publish(self, source: Path, digest: str, /) -> None: ...
    def restore(self, destination: Path, digest: str, /) -> None: ...


class State:
    """Everything a request needs, injected rather than imported as globals."""

    def __init__(
        self,
        store_root: Path,
        db_path: Path,
        mirror: ChunkMirror | None = None,
        policy: AccessPolicy | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.clock = clock
        # No explicit policy means CACHECTL_TOKEN decides, so that an embedder
        # that forgets the argument does not drop a configured token.
        self.policy = (
            policy if policy is not None else single_token_policy(get_env(EnvKey.CACHECTL_TOKEN))
        )
        self.store_root = store_root
        self.db_path = db_path
        self.blobs = VerifiedBlobs(FileStore(store_root))
        self.mirror = mirror
        # Held while entries are added, chosen for a restore, or swept, so a sweep
        # sees each of them either not yet or completely.
        self.index_lock = threading.Lock()
        # Fixed stripes bound lock count, even for arbitrary unknown digests.
        self.restore_locks = [threading.Lock() for _ in range(64)]

    def log(self) -> SessionLog:
        return SessionLog(self.db_path, self.clock)

    def sweep(self, request: SweepRequest) -> list[SweepReport]:
        return sweep_all(
            self.store(),
            keep=request.keep,
            max_bytes=request.max_bytes,
            protect=set(request.protect),
            dry_run=request.dry_run,
            max_idle=request.max_idle_s,
            clock=self.clock,
            guard=self.sweep_guard(),
        )

    def sweep_guard(self) -> SweepGuard:
        return SweepGuard(lock=self.index_lock, in_use=self._restoring)

    def _restoring(self) -> set[str]:
        with self.log() as log:
            return log.restoring(self.clock() - RUNNING_RESTORE_S)

    def mark_used(self, manifest: Manifest) -> None:
        try:
            self.store().mark_used(manifest, self.clock())
        except OSError as error:
            # Another user's file, for example. The entry may expire early, but
            # the request itself succeeded.
            print(f"cache-server: cannot record a use: {error.strerror}", file=sys.stderr)

    def store(self) -> FileStore:
        return FileStore(self.store_root)


class Handler(BaseHTTPRequestHandler):
    state: State  # set by the factory
    grant: Grant  # set by _route for each request, before any handler runs
    body_read: bool
    protocol_version = "HTTP/1.1"

    # -- plumbing ----------------------------------------------------------
    def log_message(self, format: str, *args: object) -> None:  # noqa: A003
        if get_env_flag(EnvKey.CACHECTL_VERBOSE):
            sys.stderr.write(f"{self.address_string()} {format % args}\n")

    def _send(
        self, code: int, payload: WireSerializable | None = None, close: bool = False
    ) -> None:
        data = json.dumps(payload.to_wire() if payload is not None else {}).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        if close:
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def _error(self, code: int, message: str) -> None:
        self._send(code, ErrorResponse(message), close=not self._drain())

    def _drain(self) -> bool:
        """Drop an unread request body. False when it is still on the connection.

        A body left there would be parsed as the next request, so the caller has
        to close the connection.
        """
        if self.body_read:
            return True
        if self.headers.get("Transfer-Encoding") is not None:
            return False
        try:
            length = self._content_length()
        except ValueError:
            return False
        if length > MAX_DRAIN_BYTES:
            return False
        self._body()
        return True

    def _content_length(self) -> int:
        length = int(self.headers.get("Content-Length") or 0)
        if length < 0 or length > MAX_PUBLISH_BYTES:
            raise ValueError(f"body of {length} bytes is outside the accepted range")
        return length

    def _body(self) -> bytes:
        length = self._content_length()
        self.body_read = True
        return self.rfile.read(length)

    def _json_body(self) -> dict[str, object]:
        raw = self._body()
        if not raw:
            return {}
        try:
            parsed: object = json.loads(raw)
        except json.JSONDecodeError as error:
            raise ValueError(f"body is not JSON: {error}") from error
        if not isinstance(parsed, dict):
            raise ValueError("body must be a JSON object")
        return {str(key): value for key, value in parsed.items()}

    # -- routing -----------------------------------------------------------
    def do_GET(self) -> None:
        self._route(HttpMethod.GET)

    def do_POST(self) -> None:
        self._route(HttpMethod.POST)

    def _route(self, method: HttpMethod) -> None:
        self.body_read = False
        grant = self.state.policy.authenticate(self.headers.get("Authorization", ""))
        if grant is None:
            self._error(401, "missing or wrong bearer token")
            return
        self.grant = grant
        parsed = urllib.parse.urlsplit(self.path)
        known = [
            (route, match)
            for route in ROUTES
            if (match := route.pattern.match(parsed.path)) is not None
        ]
        served = [(route, match) for route, match in known if route.method is method]
        # Whatever the table does not list needs the highest level.
        needed = served[0][0].access if served else Access.ADMIN
        if not grant.access.covers(needed):
            self._error(
                403, f"this needs {needed.to_wire()} access; the token has {grant.access.to_wire()}"
            )
            return
        if not served:
            if known:
                self._error(405, f"{method.value} is not allowed on {parsed.path}")
            else:
                self._error(404, f"no route for {parsed.path}")
            return
        route, match = served[0]
        try:
            route.handle(self, match, urllib.parse.parse_qs(parsed.query))
        except Forbidden as error:
            self._error(403, str(error))
        except KeyError as error:
            self._error(404, str(error).strip("'\""))
        except ManifestError as error:
            self._error(400, str(error))
        except Conflict as error:
            self._error(409, str(error))
        except ValueError as error:
            self._error(400, str(error))
        except FileNotFoundError as error:
            self._error(404, str(error))
        except Exception as error:  # noqa: BLE001 - the last line of defence
            self._error(500, f"{type(error).__name__}: {error}")

    # -- operations --------------------------------------------------------
    def get_health(self, _match: re.Match[str], _query: QueryParams) -> None:
        with self.state.log() as log:
            sessions = log.sessions(limit=1)
        store = self.state.store()
        self._send(
            200,
            HealthResponse(
                ok=True,
                store=str(self.state.store_root),
                db=str(self.state.db_path),
                keys=len(store.keys()),
                has_sessions=bool(sessions),
            ),
        )

    def post_sessions(self, _match: re.Match[str], _query: QueryParams) -> None:
        req = OpenSessionRequest.from_mapping(self._json_body())
        key = Key(req.repo, req.family, req.platform)
        self._require_scope(key)
        with self.state.log() as log:
            session = log.open(
                key,
                req.identity,
                ref=req.ref,
                sha=req.sha,
                run_id=req.run_id,
                job=req.job,
                access=self.grant.access,
            )
            response = SessionResponse.from_session(session, events=())
        self._send(201, response)

    def get_sessions(self, _match: re.Match[str], query: QueryParams) -> None:
        repo = (query.get("repo") or [None])[0]
        limit = int((query.get("limit") or ["50"])[0])
        with self.state.log() as log:
            sessions = log.sessions(repo=repo, limit=limit, visible=self.grant.permits)
        self._send(
            200,
            SessionsListResponse(
                sessions=tuple(SessionResponse.from_session(s) for s in sessions),
            ),
        )

    def get_session(self, match: re.Match[str], _query: QueryParams) -> None:
        session_id = match["id"]
        with self.state.log() as log:
            session = self._session(log, session_id)
            response = SessionResponse.from_session(session, events=tuple(log.events(session_id)))
        self._send(200, response)

    def post_restore(self, match: re.Match[str], _query: QueryParams) -> None:
        session_id = match["id"]
        with self.state.log() as log:
            session = self._open_session(log, session_id)
            store = self.state.store()
            with self.state.index_lock:
                plan = plan_restore(store.entries(session.key), session.identity)
                record_restore(log, session_id, plan)
                if plan.tip is not None and not self.state.blobs.any_damaged(plan.layers):
                    self.state.mark_used(plan.tip)
            layers = tuple(
                RestoreLayerResponse(
                    seq=layer.seq,
                    digest=layer.digest,
                    bytes=layer.bytes,
                    kind=layer.kind,
                )
                for layer in plan.layers
            )
            signature = restore_signature(plan)
        self._send(
            200,
            RestoreResponse(
                hit=plan.hit,
                reason=plan.reason,
                layers=layers,
                bytes=plan.missing_bytes(),
                signature=signature,
            ),
        )

    def post_present(self, match: re.Match[str], _query: QueryParams) -> None:
        """Would a restore in this session already give these dependencies?"""
        session_id = match["id"]
        fingerprint = Fingerprint(_optional_str(self._json_body(), "fingerprint"))
        with self.state.log() as log:
            session = self._open_session(log, session_id)
            store = self.state.store()
            with self.state.index_lock:
                plan = plan_restore(store.entries(session.key), session.identity)
                claimed = self._claims(log, session, plan, fingerprint)
            if claimed:
                # Outside the lock: the first time this hashes every layer.
                self.state.blobs.verify(plan.layers)
            with self.state.index_lock:
                plan = plan_restore(store.entries(session.key), session.identity)
                present = self._holds(log, session, plan, fingerprint)
                if present and plan.tip is not None:
                    # The caller now skips its upload, so this stands for one.
                    self.state.mark_used(plan.tip)
            log.append(
                session_id,
                SessionOp.PRESENT,
                outcome=EventOutcome.OK if present else EventOutcome.MISS,
                detail=fingerprint.digest,
            )
        self._send(200, PresentResponse(present))

    def _claims(
        self, log: SessionLog, session: Session, plan: RestorePlan, fingerprint: Fingerprint
    ) -> bool:
        """Whether the chain a restore would pick was published for FINGERPRINT."""
        return plan.hit and log.has_fingerprint(
            session.key, session.identity, restore_signature(plan), fingerprint
        )

    def _holds(
        self, log: SessionLog, session: Session, plan: RestorePlan, fingerprint: Fingerprint
    ) -> bool:
        """The same, with every byte of it known to be intact."""
        return self._claims(log, session, plan, fingerprint) and self.state.blobs.all_intact(
            plan.layers
        )

    def post_publish(self, match: re.Match[str], _query: QueryParams) -> None:
        session_id = match["id"]
        with self.state.log() as log:
            session = self._open_session(log, session_id)
            if not session.access.covers(Access.PUBLISH):
                raise Forbidden("this session was opened for reading and cannot publish")
            length = self._content_length()
            if not length:
                raise ValueError("publish needs the layer bytes as the request body")
            header = self.headers.get("X-Cache-Fingerprint")
            fingerprint = Fingerprint(header) if header is not None else None
            store = self.state.store()
            self.body_read = True
            with store.staged_blob(self.rfile, length) as staged, self.state.index_lock:
                # The blob is committed under the lock, with its manifest. Before
                # that a sweep could delete it again as unreferenced.
                entries = store.entries(session.key)
                current = plan_restore(entries, session.identity)
                tip = current.tip
                blobs = self.state.blobs
                if tip is not None and tip.digest == staged.digest:
                    # The same bytes again also repair a blob that was damaged.
                    store.commit_blob(staged)
                    blobs.trust(staged.digest)
                    stored = not blobs.any_damaged(current.layers)
                else:
                    stored = fingerprint is not None and self._holds(
                        log, session, current, fingerprint
                    )
                if tip is not None and stored:
                    manifest = tip
                    signature = restore_signature(current)
                    log.append(
                        session_id,
                        SessionOp.PRESENT,
                        seq=tip.seq,
                        digest=tip.digest,
                        detail="already stored; upload dropped",
                    )
                else:
                    plan = plan_push(entries, session.key, session.identity, digest=staged.digest)
                    if not plan.is_full and blobs.any_damaged(current.layers):
                        # A delta would make this layer as unusable as its base.
                        reason = "a layer of the chain is damaged: start a new base"
                        plan = PushPlan(FULL, None, plan.seq, reason)
                    manifest = Manifest(
                        key=session.key,
                        seq=plan.seq,
                        identity=session.identity,
                        kind=plan.kind,
                        parent=plan.parent.digest if plan.parent else None,
                        digest=staged.digest,
                        bytes=length,
                        created_at=session.started_at,
                        ref=session.ref,
                        source_sha=session.sha,
                        run_id=session.run_id,
                    )
                    if tip is None or tip.digest != staged.digest:
                        store.commit_blob(staged)
                        blobs.trust(staged.digest)
                    store.put_manifest(manifest)
                    record_publish(log, session_id, plan, manifest)
                    signature = publish_signature(plan)
                    current = plan_restore([*entries, manifest], session.identity)
                self.state.mark_used(manifest)
                if fingerprint is not None:
                    log.record_fingerprint(
                        session.key, session.identity, restore_signature(current), fingerprint
                    )
        if self.state.mirror is not None and not stored:
            digest = manifest.digest
            try:
                self.state.mirror.publish(store.blob_path(digest), digest)
            except OSError:
                # Do not log backend URLs or credentials.
                print(f"cache-server: mirror publish failed for {digest}", file=sys.stderr)
        self._send(
            200 if stored else 201,
            PublishResponse(
                kind=manifest.kind,
                seq=manifest.seq,
                digest=manifest.digest,
                bytes=manifest.bytes,
                signature=signature,
            ),
        )

    def post_sweep(self, _match: re.Match[str], _query: QueryParams) -> None:
        """Bound the store: the scheduled sweep, on demand.

        Defaults to a dry run on purpose -- deletion is an administrative decision
        and a caller that wants it has to say so. Restores and publishes wait
        while one key is swept, never for the whole store.
        """
        req = SweepRequest.from_mapping(self._json_body())
        reports = self.state.sweep(req)
        self._send(
            200,
            SweepResponse(
                dry_run=req.dry_run,
                keys=len(reports),
                reports=tuple(reports),
            ),
        )

    def get_blob(self, match: re.Match[str], _query: QueryParams) -> None:
        digest = match["digest"]
        if not self._may_read_blob(digest):
            # The same answer as for an absent blob: what other repositories
            # hold is not this token's business.
            raise FileNotFoundError(f"blob {digest} is not in the store")
        path = self.state.store().blob_path(digest)
        mirror = self.state.mirror
        if mirror is not None and not path.exists():
            locks = self.state.restore_locks
            with locks[int(digest[-2:], 16) % len(locks)]:
                if not path.exists():
                    try:
                        path.parent.mkdir(parents=True, exist_ok=True)
                        mirror.restore(path, digest)
                    except OSError:
                        raise FileNotFoundError(f"blob {digest} is not in the store") from None
        if not path.exists():
            raise FileNotFoundError(f"blob {digest} is not in the store")
        self._send_file(path)

    def get_layer_blob(self, match: re.Match[str], _query: QueryParams) -> None:
        path = self.state.store_root / "layers" / "blobs" / "sha256" / match["digest"][7:]
        self._send_file(path)

    def _send_file(self, path: Path) -> None:
        with path.open("rb") as blob:
            size = os.fstat(blob.fileno()).st_size
            start = 0
            byte_range = self.headers.get("Range")
            if byte_range is not None:
                requested = re.fullmatch(r"bytes=([0-9]{1,20})-", byte_range)
                if requested is None or (start := int(requested[1])) >= size:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
            self.send_response(206 if byte_range is not None else 200)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(size - start))
            if byte_range is not None:
                self.send_header("Content-Range", f"bytes {start}-{size - 1}/{size}")
            self.end_headers()
            try:
                self.connection.sendfile(blob, offset=start)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True

    def post_close(self, match: re.Match[str], _query: QueryParams) -> None:
        session_id = match["id"]
        req = CloseRequest.from_mapping(self._json_body())
        with self.state.log() as log:
            self._open_session(log, session_id, allow_sealed=True)
            log.seal(session_id, outcome=req.outcome, detail=req.detail)
            session = log.get(session_id)
        assert session is not None
        self._send(200, CloseResponse(id=session_id, status=session.status, outcome=req.outcome))

    def post_replay(self, match: re.Match[str], _query: QueryParams) -> None:
        session_id = match["id"]
        req = ReplayRequest.from_mapping(self._json_body())
        with self.state.log() as log:
            self._session(log, session_id)
            report = replay(log, self.state.store(), session_id, dry_run=req.dry_run)
        self._send(
            200,
            ReplayResponse(
                session=session_id,
                dry_run=req.dry_run,
                identical=report.identical,
                steps=tuple(report.steps),
            ),
        )

    # -- helpers -----------------------------------------------------------
    def _require_scope(self, key: Key) -> None:
        if not self.grant.permits(key):
            raise Forbidden("this token does not cover that repository and family")

    def _may_read_blob(self, digest: str) -> bool:
        """A scoped token reads a blob only if an entry in its scope names it."""
        if self.grant.access is Access.ADMIN:
            return True
        store = self.state.store()
        return any(
            manifest.digest == digest
            for scope in self.grant.scopes
            for key in store.keys_matching(scope.key_pattern)
            for manifest in store.entries(key)
        )

    def _session(self, log: SessionLog, session_id: str) -> Session:
        session = log.get(session_id)
        if session is None:
            raise KeyError(f"no session {session_id}")
        self._require_scope(session.key)
        return session

    def _open_session(
        self, log: SessionLog, session_id: str, allow_sealed: bool = False
    ) -> Session:
        """A session this request may append to."""
        session = self._session(log, session_id)
        if not self.grant.access.covers(session.access):
            # Otherwise a reader could seal a release run's session.
            raise Forbidden(f"this session needs {session.access.to_wire()} access")
        if session.closed and not allow_sealed:
            raise Conflict(
                f"session {session_id} is {session.status.value}; close is the last word"
            )
        return session


@dataclass(frozen=True)
class Route:
    """One operation. `access` has no default: a route without one cannot exist."""

    method: HttpMethod
    name: RouteName
    pattern: re.Pattern[str]
    access: Access
    handle: Callable[[Handler, re.Match[str], QueryParams], None]


_SESSION = r"^/sessions/(?P<id>[0-9a-f]{32})"
_SHA256 = r"(?P<digest>sha256:[0-9a-f]{64})"

# The whole HTTP surface. READ and PUBLISH are further limited to the token's
# repositories and families inside the handlers. Layer blobs are ADMIN because
# nothing on the server says which repository such a blob belongs to.
ROUTES: tuple[Route, ...] = (
    Route(
        HttpMethod.GET,
        RouteName.HEALTH,
        re.compile(r"^/health$"),
        Access.READ,
        Handler.get_health,
    ),
    Route(
        HttpMethod.POST,
        RouteName.SESSIONS,
        re.compile(r"^/sessions$"),
        Access.READ,
        Handler.post_sessions,
    ),
    Route(
        HttpMethod.GET,
        RouteName.SESSIONS,
        re.compile(r"^/sessions$"),
        Access.READ,
        Handler.get_sessions,
    ),
    Route(
        HttpMethod.GET,
        RouteName.SESSION,
        re.compile(_SESSION + "$"),
        Access.READ,
        Handler.get_session,
    ),
    Route(
        HttpMethod.POST,
        RouteName.RESTORE,
        re.compile(_SESSION + "/restore$"),
        Access.READ,
        Handler.post_restore,
    ),
    Route(
        HttpMethod.POST,
        RouteName.PUBLISH,
        re.compile(_SESSION + "/publish$"),
        Access.PUBLISH,
        Handler.post_publish,
    ),
    Route(
        HttpMethod.POST,
        RouteName.PRESENT,
        re.compile(_SESSION + "/present$"),
        Access.READ,
        Handler.post_present,
    ),
    Route(
        HttpMethod.POST,
        RouteName.CLOSE,
        re.compile(_SESSION + "/close$"),
        Access.READ,
        Handler.post_close,
    ),
    Route(
        HttpMethod.POST,
        RouteName.REPLAY,
        re.compile(_SESSION + "/replay$"),
        Access.READ,
        Handler.post_replay,
    ),
    Route(
        HttpMethod.GET,
        RouteName.BLOB,
        re.compile(rf"^/blobs/{_SHA256}$"),
        Access.READ,
        Handler.get_blob,
    ),
    Route(
        HttpMethod.GET,
        RouteName.LAYER_BLOB,
        re.compile(rf"^/layer-blobs/{_SHA256}$"),
        Access.ADMIN,
        Handler.get_layer_blob,
    ),
    Route(
        HttpMethod.POST,
        RouteName.SWEEP,
        re.compile(r"^/sweep$"),
        Access.ADMIN,
        Handler.post_sweep,
    ),
)


class CacheServer(ThreadingHTTPServer):
    """Holds the store and the session log for as long as it exists."""

    def __init__(self, host: str, port: int, handler: type[Handler], state: State) -> None:
        super().__init__((host, port), handler, bind_and_activate=False)
        self._held = ExitStack()
        try:
            self._held.enter_context(hold_store(state.store_root, exclusive=False))
            state.store().track_use(state.clock())
            # While this connection is open, no request is the last one to close
            # the log. The last one writes the whole journal back to disk.
            self._held.enter_context(state.log())
        except BaseException:
            self.server_close()
            raise

    def server_close(self) -> None:
        super().server_close()
        self._held.close()


def make_server(state: State, host: str = "127.0.0.1", port: int = 0) -> ThreadingHTTPServer:
    """Bind and listen. Without authentication only a loopback address is served."""
    handler = type("BoundHandler", (Handler,), {"state": state})
    server = CacheServer(host, port, handler, state)
    try:
        server.server_bind()
        # The bound address, not the requested name: a name can resolve to anything.
        bound = str(server.server_address[0])
        if not state.policy.authenticated and not ipaddress.ip_address(bound).is_loopback:
            raise PolicyError(
                f"{bound} is not a loopback address: set CACHECTL_TOKEN or --access-policy"
            )
        server.server_activate()
    except BaseException:
        server.server_close()
        raise
    return server


def configured_policy(path: Path | None) -> AccessPolicy:
    """The one source of authentication. Two of them at once is an error."""
    token = get_env(EnvKey.CACHECTL_TOKEN)
    if path is None:
        return single_token_policy(token)
    if token.strip():
        raise PolicyError(
            "CACHECTL_TOKEN gives full access and cannot be used together with --access-policy"
        )
    return load_policy(path)


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--store", default=".cachectl", help="store root (file backend)")
    parser.add_argument(
        "--chunk-config", type=Path, help="private TOML configuration for the optional chunk mirror"
    )
    parser.add_argument(
        "--access-policy",
        type=Path,
        help="TOML file that gives each token read, publish or admin access (docs/design.md); "
        "replaces CACHECTL_TOKEN",
    )
    parser.add_argument("--db", default="sqlite.db", help="session log")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument(
        "--sweep-interval",
        type=float,
        default=0.0,
        help="seconds between retention sweeps (0 = off; the timer lives here, next to the store)",
    )
    parser.add_argument(
        "--sweep-keep",
        type=int,
        default=2,
        help="chains to keep per identity when the timer sweeps",
    )
    parser.add_argument(
        "--sweep-max-idle-days",
        type=float,
        default=DEFAULT_MAX_IDLE_S / 86400,
        help="the timer drops chains not restored or published for this long, the newest "
        "of an identity too (0 = no limit)",
    )
    parser.add_argument(
        "--sweep-dry-run",
        action="store_true",
        help="log what the timer would delete without deleting it",
    )
    args = parser.parse_args()
    try:
        policy = configured_policy(args.access_policy)
    except PolicyError as error:
        parser.error(str(error))
    mirror = None
    if args.chunk_config is not None:
        if not policy.authenticated:
            parser.error("--chunk-config requires CACHECTL_TOKEN or --access-policy")
        from cachelib.mirror import open_mirror

        mirror = open_mirror(args.chunk_config)
    state = State(Path(args.store), Path(args.db), mirror, policy)
    try:
        server = make_server(state, args.host, args.port)
    except (PolicyError, StoreInUse) as error:
        parser.error(str(error))
    scheduler = None
    if args.sweep_interval > 0:
        scheduler = SweepScheduler(
            state.store(),
            interval_s=args.sweep_interval,
            keep=args.sweep_keep,
            dry_run=args.sweep_dry_run,
            log=lambda message: print(message, flush=True),
            max_idle=args.sweep_max_idle_days * 86400 if args.sweep_max_idle_days > 0 else None,
            guard=state.sweep_guard(),
        ).start()
        print(
            f"cache-server: sweep every {args.sweep_interval}s "
            f"(keep={args.sweep_keep}, max_idle_days={args.sweep_max_idle_days}, dry_run={args.sweep_dry_run})",
            flush=True,
        )
    host, port = server.server_address[:2]
    print(
        f"cache-server listening on http://{host}:{port} "
        f"(store={state.store_root}, db={state.db_path})",
        flush=True,
    )
    try:
        server.serve_forever()
    finally:
        if scheduler is not None:
            scheduler.stop()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
