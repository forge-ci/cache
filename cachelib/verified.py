"""Whether blobs on disk still have the bytes their digest names.

Hashing a cache takes seconds per gigabyte, so a result is remembered for as
long as the file looks untouched. That includes the change time, which a program
cannot set back the way it can the modification time.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from .manifest import Manifest
from .store import FileStore, digest_of

# Far more blobs than a store keeps; only a bound on memory.
MAX_REMEMBERED = 1 << 16


class BlobState(Enum):
    INTACT = "intact"
    DAMAGED = "damaged"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class FileStamp:
    device: int
    inode: int
    size: int
    modified_ns: int
    changed_ns: int

    @classmethod
    def of(cls, path: Path) -> FileStamp:
        status = os.stat(path)
        return cls(
            status.st_dev, status.st_ino, status.st_size, status.st_mtime_ns, status.st_ctime_ns
        )


@dataclass(frozen=True)
class Verdict:
    stamp: FileStamp
    intact: bool


class VerifiedBlobs:
    def __init__(self, store: FileStore) -> None:
        self._store = store
        self._verdicts: dict[str, Verdict] = {}
        self.hashed = 0

    def _remember(self, digest: str, verdict: Verdict) -> None:
        if len(self._verdicts) >= MAX_REMEMBERED:
            self._verdicts.clear()
        self._verdicts[digest] = verdict

    def trust(self, digest: str) -> None:
        """The store hashed these bytes itself while it received them."""
        self._remember(digest, Verdict(FileStamp.of(self._store.blob_path(digest)), True))

    def state(self, manifest: Manifest) -> BlobState:
        """Without hashing anything."""
        try:
            stamp = FileStamp.of(self._store.blob_path(manifest.digest))
        except OSError:
            return BlobState.DAMAGED
        if stamp.size != manifest.bytes:
            return BlobState.DAMAGED
        verdict = self._verdicts.get(manifest.digest)
        if verdict is None or verdict.stamp != stamp:
            return BlobState.UNKNOWN
        return BlobState.INTACT if verdict.intact else BlobState.DAMAGED

    def verify(self, manifests: list[Manifest]) -> None:
        """Hash what is unknown. Slow: never call it under a lock."""
        for manifest in manifests:
            if self.state(manifest) is not BlobState.UNKNOWN:
                continue
            path = self._store.blob_path(manifest.digest)
            try:
                before = FileStamp.of(path)
                intact = digest_of(path) == manifest.digest
                # A file that changed meanwhile stays unknown.
                if FileStamp.of(path) == before:
                    self._remember(manifest.digest, Verdict(before, intact))
            except OSError:
                continue
            self.hashed += 1

    def all_intact(self, manifests: list[Manifest]) -> bool:
        return all(self.state(m) is BlobState.INTACT for m in manifests)

    def any_damaged(self, manifests: list[Manifest]) -> bool:
        """Missing, truncated, or found to have other bytes."""
        return any(self.state(m) is BlobState.DAMAGED for m in manifests)


__all__ = ["BlobState", "VerifiedBlobs"]
