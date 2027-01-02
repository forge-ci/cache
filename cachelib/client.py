"""Client for the cache service: a CI job's whole session, in five calls.

    with CacheClient("http://127.0.0.1:8787") as cache:
        session = cache.open("obs-rust/obs-studio", "app", "linux-x64", identity)
        decision = cache.fetch(session, workdir / "layers")
        if decision.hit:
            ...                                # apply workdir/layers/s000001, ...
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

import hashlib
import http.client
import json
import re
import tempfile
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from enum import Enum
from http.client import HTTPResponse
from pathlib import Path
from typing import TypedDict

from .fingerprint import Fingerprint
from .manifest import LayerKind
from .sessions import ReplayStep, SessionEvent, SessionOp, SessionStatus

JSON_TYPE = "application/json"
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
_BLOCK = 1 << 20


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


class LayerMismatch(RuntimeError):
    """A layer's bytes are not the ones its manifest declares. Nothing was kept."""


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


def _receive_layer(response: HTTPResponse, layer: Layer, staged: Path) -> None:
    sha = hashlib.sha256()
    received = 0
    with staged.open("wb") as out:
        # One byte more than is missing, to notice a body that goes on.
        while block := response.read(min(_BLOCK, layer.bytes - received + 1)):
            received += len(block)
            if received > layer.bytes:
                raise LayerMismatch(f"more than the declared {layer.bytes} bytes arrived")
            sha.update(block)
            out.write(block)
    if received != layer.bytes:
        raise LayerMismatch(f"{received} of {layer.bytes} bytes arrived")
    if f"sha256:{sha.hexdigest()}" != layer.digest:
        raise LayerMismatch(f"the bytes do not match {layer.digest}")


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
        request = self._prepare(method, path, body, content_type, fingerprint)
        with self._opened(request, path) as response:
            return response.read()

    def _prepare(
        self,
        method: HttpMethod,
        path: str,
        body: bytes | None = None,
        content_type: str = JSON_TYPE,
        fingerprint: Fingerprint | None = None,
    ) -> urllib.request.Request:
        request = urllib.request.Request(self.base_url + path, data=body, method=method.value)
        if body is not None:
            request.add_header("Content-Type", content_type)
        if fingerprint is not None:
            request.add_header("X-Cache-Fingerprint", fingerprint.digest)
        if self.token:
            # Unredirected: a redirect must not carry the token to another host.
            request.add_unredirected_header("Authorization", f"Bearer {self.token}")
        return request

    def _opened(
        self, request: urllib.request.Request, path: str
    ) -> AbstractContextManager[HTTPResponse]:
        try:
            return urllib.request.urlopen(request, timeout=self.timeout)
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

    def fetch(self, session: str, directory: str | Path) -> Restore:
        """Restore into DIRECTORY, which must not exist: every layer, or a miss.

        The layers are named `s000001` and so on, to be applied in that order.
        The directory appears only after all of them were verified.
        """
        directory = Path(directory)
        if directory.exists():
            raise FileExistsError(f"{directory} exists")
        decision = self.restore(session)
        if not decision.hit:
            return decision
        directory.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=directory.parent, prefix=".restore-") as tmp:
            staging = Path(tmp) / "layers"
            for layer in decision.layers:
                name = f"s{layer.seq:06d}"
                try:
                    self.download(layer, staging / name)
                except (LayerMismatch, CacheError, OSError, http.client.HTTPException) as error:
                    return Restore(False, f"layer {name} is unusable: {error}", [], 0, "")
            staging.rename(directory)
        return decision

    def download(self, layer: Layer, destination: str | Path) -> Path:
        """One layer. DESTINATION appears only with the declared size and digest."""
        if _DIGEST.fullmatch(layer.digest) is None:
            raise LayerMismatch("the layer has no valid sha256 digest")
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        path = f"/blobs/{layer.digest}"
        with tempfile.TemporaryDirectory(dir=destination.parent, prefix=".download-") as tmp:
            staged = Path(tmp) / "layer"
            with self._opened(self._prepare(HttpMethod.GET, path), path) as response:
                _receive_layer(response, layer, staged)
            staged.replace(destination)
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
    "LayerMismatch",
    "PublishResult",
    "ReplayResult",
    "Restore",
    "SessionDetail",
    "SessionSummary",
]
