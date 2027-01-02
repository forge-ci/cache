"""Who is using a store directory, across processes on one host.

A server holds the lock shared for as long as it runs. Deleting from outside a
server needs it exclusively: only the server knows which chains are being
restored right now. The kernel drops the lock with the process, so a crash
leaves nothing to clean up.
"""

from __future__ import annotations

import fcntl
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

LOCK_NAME = ".in-use"


class StoreInUse(RuntimeError):
    """Another process holds the store in a way that excludes this use."""


@contextmanager
def hold_store(root: Path, *, exclusive: bool) -> Iterator[None]:
    root.mkdir(parents=True, exist_ok=True)
    with (root / LOCK_NAME).open("ab") as handle:
        mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        try:
            fcntl.flock(handle, mode | fcntl.LOCK_NB)
        except BlockingIOError:
            raise StoreInUse(f"the store {root} is in use by another process") from None
        yield


__all__ = ["LOCK_NAME", "StoreInUse", "hold_store"]
