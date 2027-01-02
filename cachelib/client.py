"""Client for the cache service: a CI job's whole session, in five calls.

    with CacheClient("http://127.0.0.1:8787") as cache:
        session = cache.open("obs-rust/obs-studio", "app", "linux-x64", identity)
        decision = cache.restore(session)
        if decision.hit:
            for layer in decision.layers:
                cache.download(layer.digest, workdir / f"layer-{layer.seq}")
        ...
        cache.publish(session, layer_bytes)
        cache.close(session)

Everything the client does is a session operation, so the server's log records
it and a later replay can re-derive it. Nothing here decides anything: a
restore that misses is a normal result (`hit is False`), not an exception,
because a probe that raises on a cold cache forces every caller into a
try/except that hides real failures.
"""

from __future__ import annotations

import http.client
import json
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import TypedDict

from .fingerprint import Fingerprint
from .manifest import LayerKind
from .sessions import ReplayStep, SessionEvent, SessionOp, SessionStatus

JSON_TYPE = "application/json"


class HttpMethod(Enum):
    GET = "GET"
    POST = "POST"


class OpenSessionWire(TypedDict):
    repo: str
    family: str
    platform: str
    identity: str
    ref: str
    sha: str
    run_id: str
    job: str


class CloseSessionWire(TypedDict):
    outcome: str
    detail: str


class PresentWire(TypedDict):
    fingerprint: str


class ReplaySessionWire(TypedDict):
    dry_run: bool


class CacheError(RuntimeError):
    """An HTTP failure from the service, carrying the status and its message."""

    def __init__(self, status: int, message: str, path: str = "") -> None:
        super().__init__(f"{status} {path}: {message}".strip())
        self.status = status
        self.message = message
        self.path = path


@dataclass(frozen=True)
class Layer:
    seq: int
    digest: str
    bytes: int
    kind: LayerKind


@dataclass(frozen=True)
class Restore:
    hit: bool
    reason: str
    layers: list[Layer] = field(default_factory=list)
    bytes: int = 0
    signature: str = ""

    @property
    def to_download(self) -> list[Layer]:
        return list(self.layers)


@dataclass(frozen=True)
class HealthStatus:
    ok: bool
    store: str
    db: str
    keys: int
    has_sessions: bool


@dataclass(frozen=True)
class PublishResult:
    kind: LayerKind
    seq: int
    digest: str
    bytes: int
    signature: str


@dataclass(frozen=True)
class CloseResult:
    id: str
    status: SessionStatus
    outcome: SessionStatus


@dataclass(frozen=True)
class ReplayResult:
    session: str
    dry_run: bool
    identical: bool
    steps: tuple[ReplayStep, ...]


@dataclass(frozen=True)
class SessionSummary:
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


@dataclass(frozen=True)
class SessionDetail:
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
    events: tuple[SessionEvent, ...]


def _as_object_map(raw: object, context: str) -> dict[str, object]:
    if not isinstance(raw, dict):
        raise ValueError(f"{context}: expected a JSON object")
    return {str(key): value for key, value in raw.items()}


def _as_str(mapping: Mapping[str, object], key: str, default: str = "") -> str:
    value = mapping.get(key, default)
    return value if isinstance(value, str) else default


def _as_optional_str(mapping: Mapping[str, object], key: str) -> str | None:
    value = mapping.get(key)
    return value if isinstance(value, str) else None


def _as_int(mapping: Mapping[str, object], key: str, default: int = 0) -> int:
    value = mapping.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int):
        return default
    return value


def _as_optional_int(mapping: Mapping[str, object], key: str) -> int | None:
    value = mapping.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _parse_event(raw: object) -> SessionEvent:
    item = _as_object_map(raw, "session event")
    raw_op = _as_str(item, "op")
    parsed_op = SessionOp.parse(raw_op)
    return SessionEvent(
        ordinal=_as_int(item, "ordinal"),
        op=parsed_op if parsed_op is not None else raw_op,
        seq=_as_optional_int(item, "seq"),
        digest=_as_optional_str(item, "digest"),
        bytes=_as_optional_int(item, "bytes"),
        outcome=_as_str(item, "outcome"),
        detail=_as_str(item, "detail"),
        at=_as_str(item, "at"),
    )


def _parse_replay_step(raw: object) -> ReplayStep:
    item = _as_object_map(raw, "replay step")
    raw_op = _as_str(item, "op")
    parsed_op = SessionOp.parse(raw_op)
    return ReplayStep(
        ordinal=_as_int(item, "ordinal"),
        op=parsed_op if parsed_op is not None else raw_op,
        recorded=_as_str(item, "recorded"),
        replayed=_as_str(item, "replayed"),
        matches=bool(item.get("matches")),
        note=_as_str(item, "note"),
    )


def _parse_session_summary(raw: object) -> SessionSummary:
    item = _as_object_map(raw, "session")
    return SessionSummary(
        id=_as_str(item, "id"),
        repo=_as_str(item, "repo"),
        family=_as_str(item, "family"),
        platform=_as_str(item, "platform"),
        identity=_as_str(item, "identity"),
        ref=_as_str(item, "ref"),
        sha=_as_str(item, "sha"),
        run_id=_as_str(item, "run_id"),
        job=_as_str(item, "job"),
        started_at=_as_str(item, "started_at"),
        status=SessionStatus.parse(_as_str(item, "status")),
    )


def _is_true(raw: Mapping[str, object], name: str) -> bool:  # pyrighter: edge
    return raw.get(name) is True


class CacheClient:
    def __init__(self, base_url: str, timeout: float = 60.0, token: str = "") -> None:
        self.token = token
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def __enter__(self) -> CacheClient:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    # -- transport ---------------------------------------------------------
    def _request(
        self,
        method: HttpMethod,
        path: str,
        body: bytes | None = None,
        content_type: str = JSON_TYPE,
        fingerprint: Fingerprint | None = None,
    ) -> bytes:
        request = urllib.request.Request(self.base_url + path, data=body, method=method.value)
        if body is not None:
            request.add_header("Content-Type", content_type)
        if fingerprint is not None:
            request.add_header("X-Cache-Fingerprint", fingerprint.digest)
        if self.token:
            # Unredirected: a redirect must not carry the token to another host.
            request.add_unredirected_header("Authorization", f"Bearer {self.token}")
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            raw = error.read()
            try:
                decoded = json.loads(raw)
                message = (
                    decoded.get("error", raw.decode(errors="replace"))
                    if isinstance(decoded, dict)
                    else raw.decode(errors="replace")
                )
            except (json.JSONDecodeError, AttributeError):
                message = raw.decode(errors="replace")
            raise CacheError(error.code, str(message), path) from error

    def _json(
        self,
        method: HttpMethod,
        path: str,
        payload: Mapping[str, object] | None = None,
    ) -> dict[str, object]:
        body = json.dumps(payload).encode() if payload is not None else None
        raw = json.loads(self._request(method, path, body) or b"{}")
        return _as_object_map(raw, path)

    # -- session -----------------------------------------------------------
    def health(self) -> HealthStatus:
        payload = self._json(HttpMethod.GET, "/health")
        return HealthStatus(
            ok=bool(payload.get("ok")),
            store=_as_str(payload, "store"),
            db=_as_str(payload, "db"),
            keys=_as_int(payload, "keys"),
            has_sessions=bool(payload.get("has_sessions")),
        )

    def open(
        self,
        repo: str,
        family: str,
        platform: str,
        identity: str,
        ref: str = "",
        sha: str = "",
        run_id: str = "",
        job: str = "",
    ) -> str:
        body: OpenSessionWire = {
            "repo": repo,
            "family": family,
            "platform": platform,
            "identity": identity,
            "ref": ref,
            "sha": sha,
            "run_id": run_id,
            "job": job,
        }
        payload = self._json(HttpMethod.POST, "/sessions", body)
        return _as_str(payload, "id")

    def restore(self, session: str) -> Restore:
        payload = self._json(HttpMethod.POST, f"/sessions/{session}/restore")
        raw_layers = payload.get("layers")
        layers: list[Layer] = []
        if isinstance(raw_layers, list):
            for entry in raw_layers:
                item = _as_object_map(entry, "restore layer")
                layers.append(
                    Layer(
                        seq=_as_int(item, "seq"),
                        digest=_as_str(item, "digest"),
                        bytes=_as_int(item, "bytes"),
                        kind=LayerKind.parse(_as_str(item, "kind")),
                    )
                )
        return Restore(
            hit=bool(payload.get("hit")),
            reason=_as_str(payload, "reason"),
            layers=layers,
            bytes=_as_int(payload, "bytes"),
            signature=_as_str(payload, "signature"),
        )

    def has(self, session: str, fingerprint: Fingerprint) -> bool:
        """Whether a restore in SESSION would already give these dependencies.

        Ask before packing. Every failure is a False: a needless upload is cheap,
        a cache that is wrongly taken for present is not.
        """
        body: PresentWire = {"fingerprint": fingerprint.digest}
        try:
            payload = self._json(HttpMethod.POST, f"/sessions/{session}/present", body)
        except (CacheError, OSError, ValueError, http.client.HTTPException):
            return False
        return _is_true(payload, "present")

    def publish_if_needed(
        self, session: str, fingerprint: Fingerprint, pack: Callable[[], bytes]
    ) -> PublishResult | None:
        """Publish what PACK returns. None, without calling it, if nothing changed."""
        if self.has(session, fingerprint):
            return None
        return self.publish(session, pack(), fingerprint)

    def publish(
        self, session: str, data: bytes, fingerprint: Fingerprint | None = None
    ) -> PublishResult:
        body = self._request(
            HttpMethod.POST,
            f"/sessions/{session}/publish",
            data,
            content_type="application/octet-stream",
            fingerprint=fingerprint,
        )
        payload = _as_object_map(json.loads(body or b"{}"), "publish response")
        return PublishResult(
            kind=LayerKind.parse(_as_str(payload, "kind")),
            seq=_as_int(payload, "seq"),
            digest=_as_str(payload, "digest"),
            bytes=_as_int(payload, "bytes"),
            signature=_as_str(payload, "signature"),
        )

    def download(self, digest: str, destination: str | Path) -> Path:
        data = self._request(HttpMethod.GET, f"/blobs/{digest}")
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(data)
        return destination

    def close(
        self,
        session: str,
        outcome: SessionStatus = SessionStatus.CLOSED,
        detail: str = "",
    ) -> CloseResult:
        resolved = SessionStatus.parse(outcome)
        body: CloseSessionWire = {"outcome": resolved.value, "detail": detail}
        payload = self._json(HttpMethod.POST, f"/sessions/{session}/close", body)
        return CloseResult(
            id=_as_str(payload, "id"),
            status=SessionStatus.parse(_as_str(payload, "status")),
            outcome=SessionStatus.parse(_as_str(payload, "outcome")),
        )

    def replay(self, session: str, dry_run: bool = True) -> ReplayResult:
        body: ReplaySessionWire = {"dry_run": dry_run}
        payload = self._json(HttpMethod.POST, f"/sessions/{session}/replay", body)
        raw_steps = payload.get("steps")
        steps = (
            tuple(_parse_replay_step(step) for step in raw_steps)
            if isinstance(raw_steps, list)
            else ()
        )
        return ReplayResult(
            session=_as_str(payload, "session"),
            dry_run=bool(payload.get("dry_run")),
            identical=bool(payload.get("identical")),
            steps=steps,
        )

    def session(self, session: str) -> SessionDetail:
        payload = self._json(HttpMethod.GET, f"/sessions/{session}")
        summary = _parse_session_summary(payload)
        raw_events = payload.get("events")
        events = (
            tuple(_parse_event(event) for event in raw_events)
            if isinstance(raw_events, list)
            else ()
        )
        return SessionDetail(
            id=summary.id,
            repo=summary.repo,
            family=summary.family,
            platform=summary.platform,
            identity=summary.identity,
            ref=summary.ref,
            sha=summary.sha,
            run_id=summary.run_id,
            job=summary.job,
            started_at=summary.started_at,
            status=summary.status,
            events=events,
        )

    def sessions(self, repo: str | None = None, limit: int = 50) -> list[SessionSummary]:
        query = f"?limit={limit}" + (f"&repo={repo}" if repo else "")
        payload = self._json(HttpMethod.GET, "/sessions" + query)
        raw_sessions = payload.get("sessions")
        if not isinstance(raw_sessions, list):
            return []
        return [_parse_session_summary(item) for item in raw_sessions]


__all__ = [
    "CacheClient",
    "CacheError",
    "CloseResult",
    "HealthStatus",
    "HttpMethod",
    "Layer",
    "PublishResult",
    "ReplayResult",
    "Restore",
    "SessionDetail",
    "SessionSummary",
]
