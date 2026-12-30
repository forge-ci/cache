"""Optional single-host fleet mirror. The prefix and local CAS share one lock domain."""

from __future__ import annotations

import hashlib
import hmac
import os
import re
import struct
import tempfile
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple, Protocol

import tomllib

from .object_store import ObjectInfo, S3Store


class Layout(NamedTuple):
    size: int
    length: int
    refs: list[str]


_HEADER = struct.Struct(">4sIQ32s")
_LIMIT = 16 * 1024 * 1024
_HEX = re.compile("[0-9a-f]{64}")


class Objects(Protocol):
    def has(self, key: str) -> bool: ...
    def get(self, key: str, limit: int) -> bytes: ...
    def put(self, key: str, data: bytes) -> None: ...
    def keys(self) -> Iterator[ObjectInfo]: ...
    def delete(self, key: str) -> None: ...


def _id(digest: str) -> str:
    if not digest.startswith("sha256:") or not _HEX.fullmatch(digest[7:]):
        raise OSError("expected a SHA-256 layer identity")
    return digest[7:]


class Window:
    """Shared admission across handlers. Halve on failure, recover one slot per window."""

    def __init__(self, ceiling: int):
        self.ceiling = self.limit = ceiling
        self.active = self.successes = 0
        self.condition = threading.Condition()

    @contextmanager
    def slot(self):
        with self.condition:
            self.condition.wait_for(lambda: self.active < self.limit)
            self.active += 1
        ok = False
        try:
            yield
            ok = True
        finally:
            with self.condition:
                self.active -= 1
                if not ok:
                    self.limit = max(1, self.limit // 2)
                    self.successes = 0
                else:
                    self.successes += 1
                    if self.successes >= self.limit:
                        self.limit = min(self.ceiling, self.limit + 1)
                        self.successes = 0
                self.condition.notify_all()


class Mirror:
    def __init__(
        self,
        store: Objects,
        root: Path,
        secret: bytes,
        *,
        chunk_size: int = 4 << 20,
        uploads: int = 8,
        downloads: int = 16,
        bandwidth: int = 0,
        memory: int = 256 << 20,
    ):
        if not (
            1 <= chunk_size <= 256 << 20
            and 1 <= uploads <= 64
            and 1 <= downloads <= 64
            and len(secret) >= 32
            and bandwidth >= 0
            and memory >= chunk_size
        ):
            raise ValueError("invalid mirror limits or signing key")
        self.store, self.root, self.secret = store, root, secret
        self.size, self.memory = chunk_size, memory
        self.up, self.down = Window(uploads), Window(downloads)
        self.bandwidth = bandwidth
        self._pace_lock = threading.Lock()
        self._next = 0.0
        self._jobs = threading.BoundedSemaphore(2)
        self._locks = [threading.Lock() for _ in range(128)]
        root.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def _lock(self, exclusive: bool = False):
        import fcntl

        with self._jobs, (self.root / ".lock").open("a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
            yield

    def _pace(self, size: int) -> None:
        if self.bandwidth:
            with self._pace_lock:
                now = time.monotonic()
                start = max(now, self._next)
                self._next = start + size / self.bandwidth
            time.sleep(max(0, start - now))

    def _transfer(self, window: Window, name: str, action: Callable[[], None]) -> None:
        with self._locks[int(name[:4], 16) % len(self._locks)]:
            for attempt in range(3):
                try:
                    with window.slot():
                        action()
                    return
                except FileNotFoundError:
                    raise
                except OSError:
                    if attempt == 2:
                        raise
                    time.sleep(0.05 * (2**attempt))

    def publish(self, source: Path, digest: str) -> None:
        ident = _id(digest)

        def upload(name: str, data: bytes):
            def put():
                key = "chunks/" + name
                if not self.store.has(key):
                    self._pace(len(data))
                    self.store.put(key, data)

            self._transfer(self.up, name, put)

        workers = min(self.up.ceiling, self.memory // self.size)
        with self._lock(), source.open("rb") as stream, ThreadPoolExecutor(workers) as pool:
            whole = hashlib.sha256()
            pending: deque[Future[None]] = deque()
            seen: set[bytes] = set()
            refs = bytearray()
            length = 0
            while True:
                if len(pending) >= workers:
                    pending.popleft().result()
                block = stream.read(self.size)
                if not block:
                    break
                length += len(block)
                whole.update(block)
                ref = hashlib.sha256(block).digest()
                refs.extend(ref)
                if len(refs) + _HEADER.size + 32 > _LIMIT:
                    raise OSError("manifest too large")
                if ref not in seen:
                    seen.add(ref)
                    pending.append(pool.submit(upload, ref.hex(), block))
                del block
            for task in pending:
                task.result()
            if whole.hexdigest() != ident:
                raise OSError("source digest mismatch")
            body = _HEADER.pack(b"FCM1", self.size, length, whole.digest()) + refs
            self.store.put("manifests/" + ident, body + hmac.digest(self.secret, body, "sha256"))

    def _manifest(self, ident: str) -> Layout:
        raw = self.store.get("manifests/" + ident, _LIMIT)
        body, tag = raw[:-32], raw[-32:]
        if len(body) < _HEADER.size or not hmac.compare_digest(
            tag, hmac.digest(self.secret, body, "sha256")
        ):
            raise OSError("invalid manifest signature")
        magic, size, length, digest = _HEADER.unpack_from(body)
        if (
            magic != b"FCM1"
            or digest.hex() != ident
            or not 1 <= size <= 256 << 20
            or len(body) != _HEADER.size + 32 * ((length + size - 1) // size)
        ):
            raise OSError("invalid mirror manifest")
        return Layout(
            size, length, [body[i : i + 32].hex() for i in range(_HEADER.size, len(body), 32)]
        )

    def _fetch(self, name: str, size: int) -> None:
        path = self.root / name

        def fetch():
            if (
                path.is_file()
                and path.stat().st_size == size
                and hashlib.sha256(path.read_bytes()).hexdigest() == name
            ):
                return
            self._pace(size)
            data = self.store.get("chunks/" + name, size)
            if len(data) != size or hashlib.sha256(data).hexdigest() != name:
                raise OSError("corrupt cache chunk")
            with tempfile.TemporaryDirectory(dir=self.root) as tmp:
                stage = Path(tmp) / "chunk"
                stage.write_bytes(data)
                stage.replace(path)

        self._transfer(self.down, name, fetch)

    def restore(self, destination: Path, digest: str) -> None:
        ident = _id(digest)
        with self._lock():
            size, length, refs = self._manifest(ident)
            if size > self.memory:
                raise OSError("chunk exceeds restore memory budget")
            destination.parent.mkdir(parents=True, exist_ok=True)
            workers = min(self.down.ceiling, self.memory // size)
            with (
                tempfile.TemporaryDirectory(dir=destination.parent) as tmp,
                ThreadPoolExecutor(workers) as pool,
            ):
                stage = Path(tmp) / "layer"
                whole = hashlib.sha256()
                pending: deque[Future[None]] = deque()
                with stage.open("wb") as out:
                    for j in range(min(workers, len(refs))):
                        pending.append(
                            pool.submit(self._fetch, refs[j], min(size, length - j * size))
                        )
                    for i, name in enumerate(refs):
                        pending.popleft().result()
                        j = i + workers
                        if j < len(refs):
                            pending.append(
                                pool.submit(self._fetch, refs[j], min(size, length - j * size))
                            )
                        with (self.root / name).open("rb") as chunk:
                            while block := chunk.read(1 << 20):
                                whole.update(block)
                                out.write(block)
                if whole.hexdigest() != ident:
                    raise OSError("restored layer digest mismatch")
                stage.replace(destination)

    def sweep(self, live: set[str], *, before: float, apply: bool = False) -> list[str]:
        """Single writer host only. Validate every retained reference before deleting."""
        with self._lock(exclusive=True):
            keep = {_id(d) for d in live}
            items = dict(self.store.keys())
            dead: list[str] = []
            reachable: set[str] = set()
            for key, mtime in items.items():
                ident = key.removeprefix("manifests/")
                if ident == key or not _HEX.fullmatch(ident):
                    continue
                if ident in keep or mtime >= before:
                    reachable.update(self._manifest(ident).refs)
                else:
                    dead.append(key)
            for key, mtime in items.items():
                ref = key.removeprefix("chunks/")
                if ref != key and _HEX.fullmatch(ref) and ref not in reachable and mtime < before:
                    dead.append(key)
            if apply:
                for key in dead:
                    self.store.delete(key)
                for path in self.root.iterdir():
                    if _HEX.fullmatch(path.name) and path.stat().st_mtime < before:
                        path.unlink(missing_ok=True)
            return dead


def open_mirror(path: Path) -> Mirror:  # pyrighter: edge

    with path.open("rb") as file:
        if os.fstat(file.fileno()).st_mode & 0o077:
            raise PermissionError("mirror config must be private")
        cfg = tomllib.load(file)
    if not cfg["prefix"].strip("/"):
        raise ValueError("use a dedicated mirror prefix")
    store = S3Store(cfg["endpoint"], cfg["bucket"], cfg["prefix"])
    return Mirror(
        store,
        Path(cfg["root"]),
        bytes.fromhex(cfg["secret"]),
        chunk_size=cfg.get("chunk_size", 4 << 20),
        uploads=cfg.get("uploads", 8),
        downloads=cfg.get("downloads", 16),
        bandwidth=cfg.get("bandwidth", 0),
        memory=cfg.get("memory", 256 << 20),
    )


def main() -> None:
    """Offline administration and CI smoke tests without the HTTP server."""
    import argparse

    from .store import FileStore, digest_of

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    actions = parser.add_subparsers(dest="action", required=True)
    send = actions.add_parser("publish")
    send.add_argument("source", type=Path)
    pull = actions.add_parser("restore")
    pull.add_argument("digest")
    pull.add_argument("output", type=Path)
    clean = actions.add_parser("sweep", help="offline only, stop all writers first")
    clean.add_argument("--store", type=Path, required=True)
    clean.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    mirror = open_mirror(args.config)
    if args.action == "publish":
        digest = digest_of(args.source)
        mirror.publish(args.source, digest)
        print(digest)
    elif args.action == "restore":
        mirror.restore(args.output, args.digest)
    else:
        store = FileStore(args.store)
        live = {entry.digest for key in store.keys() for entry in store.entries(key)}
        if not live:
            parser.error("no live manifests found, check the fleet store root")
        for key in mirror.sweep(live, before=time.time() - 86400, apply=args.apply):
            print(key)


if __name__ == "__main__":
    main()
