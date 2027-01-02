"""Retention: bound the store without ever breaking a chain or a live entry.

Entries are immutable and append-only — that is what lets a merge-queue run
publish. The cost is that nothing removes them, so a store grows without bound
until something does. This module is the only thing allowed to delete, and it
deletes from a plan, never from a policy hidden inside a publish.

The unit of eviction is a **chain**, not an entry. A chain is one full base plus
the deltas stacked on it. That follows from the data model: a delta is useless
without its parent, so a middle entry can never be dropped — you can only drop a
whole chain. Counting entries would silently keep the entire history alive, since
the newest tip's ancestors reach back to the first base.

The invariants:

1. **A survivor is never orphaned.** Every kept chain is kept from its base.
2. **The newest chain per identity survives `keep` and the size cap**, so a key can restart
   cheaply; the newest full base is inside it by construction.
3. **A protected digest keeps its whole chain.** The run that just published
   passes its own writes, so a sweep can never evict the cache it just produced.
4. **A chain nobody uses goes, the newest too.** Past the idle limit, measured
   from its last restore or publish, a chain is removed whatever `keep` says. A
   chain counts as used when any of its layers is.
5. **Blobs are shared.** The blob store is content addressed and global, so a
   blob is deleted only when no surviving manifest anywhere still names it — one
   key's sweep must never break another key's entry.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, field
from typing import TypedDict

from .manifest import FULL, Key, Manifest, order

DEFAULT_MAX_IDLE_S = 7 * 24 * 3600


@dataclass(frozen=True)
class IdleLimit:
    """Chains unused for more than `max_idle` seconds go. `last_used` is by sequence.

    An entry without a last use counts as used now: unknown must not delete.
    """

    now: float
    max_idle: float
    last_used: Mapping[int, float]

    def __post_init__(self) -> None:
        if self.max_idle <= 0:
            raise ValueError("the idle limit must be positive")

    def expired(self, chain: Chain) -> bool:
        last = max(self.last_used.get(layer.seq, self.now) for layer in chain.layers)
        return self.now - last > self.max_idle


@dataclass(frozen=True)
class SweepGuard:
    """What a live server adds: its index lock, and the chains being restored now."""

    lock: AbstractContextManager[object] = field(default_factory=nullcontext)
    in_use: Callable[[], set[str]] = set


class KeptEntryWire(TypedDict):
    seq: int
    reason: str


class EvictedEntryWire(TypedDict):
    seq: int
    digest: str
    bytes: int


class SweepReportWire(TypedDict):
    key: str
    dry_run: bool
    kept: list[KeptEntryWire]
    evicted: list[EvictedEntryWire]
    blobs_deleted: list[str]
    bytes_freed: int


@dataclass(frozen=True)
class KeptEntry:
    seq: int
    reason: str

    def to_wire(self) -> KeptEntryWire:
        return {"seq": self.seq, "reason": self.reason}


@dataclass(frozen=True)
class EvictedEntry:
    seq: int
    digest: str
    bytes: int

    def to_wire(self) -> EvictedEntryWire:
        return {"seq": self.seq, "digest": self.digest, "bytes": self.bytes}


@dataclass(frozen=True)
class SweepReport:
    key: str
    dry_run: bool
    kept: tuple[KeptEntry, ...]
    evicted: tuple[EvictedEntry, ...]
    blobs_deleted: tuple[str, ...]
    bytes_freed: int

    def to_wire(self) -> SweepReportWire:
        return {
            "key": self.key,
            "dry_run": self.dry_run,
            "kept": [entry.to_wire() for entry in self.kept],
            "evicted": [entry.to_wire() for entry in self.evicted],
            "blobs_deleted": list(self.blobs_deleted),
            "bytes_freed": self.bytes_freed,
        }


@dataclass(frozen=True)
class Chain:
    """One full base and the deltas stacked on it."""

    layers: list[Manifest]

    @property
    def base(self) -> Manifest:
        return self.layers[0]

    @property
    def tip(self) -> Manifest:
        return self.layers[-1]

    @property
    def bytes(self) -> int:
        return sum(layer.bytes for layer in self.layers)

    @property
    def digests(self) -> set[str]:
        return {layer.digest for layer in self.layers}


def chains_of(entries: list[Manifest]) -> list[Chain]:
    """Split one identity's ordered entries into base-anchored chains, oldest first."""
    built: list[Chain] = []
    for manifest in order(entries):
        if manifest.kind is FULL or not built:
            built.append(Chain([manifest]))
        else:
            built[-1].layers.append(manifest)
    return built


@dataclass(frozen=True)
class SweepPlan:
    """What a sweep would delete, and why each survivor survived."""

    key: Key
    keep: list[Manifest] = field(default_factory=list)
    evict: list[Manifest] = field(default_factory=list)
    reasons: dict[int, str] = field(default_factory=dict)

    @property
    def empty(self) -> bool:
        return not self.evict

    def kept_bytes(self) -> int:
        return sum(manifest.bytes for manifest in self.keep)

    def evicted_bytes(self) -> int:
        return sum(manifest.bytes for manifest in self.evict)


def plan_sweep(
    entries: list[Manifest],
    key: Key,
    *,
    keep: int = 2,
    max_bytes: int | None = None,
    protect: set[str] | None = None,
    idle: IdleLimit | None = None,
) -> SweepPlan:
    """Decide which chains of KEY survive: IDLE, the newest KEEP per identity, then MAX_BYTES.

    `protect` holds digests that must survive regardless — the run that just
    published passes its own writes so a sweep can never evict the cache it just
    produced.
    """
    if keep < 1:
        raise ValueError("keep must be at least 1")
    protected = set(protect or ())
    ordered = order(entries)
    if not ordered:
        return SweepPlan(key)

    by_identity: dict[str, list[Chain]] = {}
    for manifest in ordered:
        by_identity.setdefault(manifest.identity, [])
    for identity in by_identity:
        by_identity[identity] = chains_of([m for m in ordered if m.identity == identity])

    reasons: dict[int, str] = {}
    survivors: dict[int, Manifest] = {}

    def survive(chain: Chain, reason: str) -> None:
        for layer in chain.layers:
            if layer.seq not in survivors:
                survivors[layer.seq] = layer
                reasons[layer.seq] = reason

    evicted: dict[int, Manifest] = {}
    # Chain indices that survive per identity, kept so the size cap can act on a
    # whole chain: evicting "the oldest entries" would strip a surviving delta of
    # its base and turn a hit into a silent miss.
    surviving: dict[str, list[int]] = {}
    pinned_chains: dict[str, set[int]] = {identity: set() for identity in by_identity}
    for identity, chains in by_identity.items():
        keep_these: list[int] = []
        # Position among the chains that are not expired: an expired one must
        # not use up a place of `keep`.
        index = -1
        for original in reversed(range(len(chains))):
            chain = chains[original]
            pinned = any(layer.digest in protected for layer in chain.layers)
            if idle is not None and not pinned and idle.expired(chain):
                for layer in chain.layers:
                    evicted[layer.seq] = layer
                continue
            index += 1
            if pinned:
                pinned_chains[identity].add(original)
            if index < keep or pinned:
                keep_these.append(original)
                reason = (
                    "protected: written by this run"
                    if pinned and index >= keep
                    else f"newest {min(keep, len(chains))} chain(s) of identity {identity}"
                )
                survive(chain, reason)
            else:
                for layer in chain.layers:
                    evicted[layer.seq] = layer
        surviving[identity] = sorted(keep_these, reverse=True)  # newest first

    # Optional size cap: drop the oldest whole chains until it fits. The newest
    # chain of an identity is never dropped, even if it alone exceeds the cap --
    # an oversized cache that works beats a store that cannot restore anything.
    # A protected chain is not dropped either: something is using it.
    if max_bytes is not None:
        total = sum(manifest.bytes for manifest in survivors.values())
        while total > max_bytes:
            candidates = [
                (identity, index)
                for identity, indices in surviving.items()
                for index in indices[1:]
                if index not in pinned_chains[identity]
            ]
            if not candidates:
                break
            # Oldest chain first: a sweep must be predictable, and freeing bytes
            # in FIFO order is easier to reason about than "biggest first".
            identity, drop = min(candidates, key=lambda item: item[1])
            chain = by_identity[identity][drop]
            surviving[identity].remove(drop)
            for layer in chain.layers:
                survivors.pop(layer.seq, None)
                reasons.pop(layer.seq, None)
                evicted[layer.seq] = layer
                total -= layer.bytes

    kept = [manifest for manifest in ordered if manifest.seq in survivors]
    return SweepPlan(
        key,
        kept,
        [manifest for manifest in ordered if manifest.seq in evicted],
        {m.seq: reasons[m.seq] for m in kept},
    )


def sweep_all(
    store,
    *,
    keep: int = 2,
    max_bytes: int | None = None,
    protect: set[str] | None = None,
    dry_run: bool = True,
    keys: list[Key] | None = None,
    max_idle: float | None = DEFAULT_MAX_IDLE_S,
    clock: Callable[[], float] = time.time,
    guard: SweepGuard | None = None,
) -> list[SweepReport]:
    """Sweep every key in the store and return one report per key.

    This is the scheduled entry point: a sweep is an administrative decision made
    on a timer, never something a publish waits for. `dry_run` defaults to True so
    an operator (or a new caller) has to ask for deletion explicitly.

    `guard` is for a store that is serving: the lock is taken for one key at a
    time, and what is in use is asked again under it.
    """
    guard = guard or SweepGuard()
    reports: list[SweepReport] = []
    for key in keys if keys is not None else store.keys():
        with guard.lock:
            entries = store.entries(key)
            if not entries:
                continue
            plan = plan_sweep(
                entries,
                key,
                keep=keep,
                max_bytes=max_bytes,
                protect=(protect or set()) | guard.in_use(),
                idle=idle_limit(store, entries, max_idle, clock()),
            )
            # Report every key that has entries, even when nothing is evicted: an
            # operator running a sweep wants the map of the store, not only the keys
            # that happened to change today.
            reports.append(apply_sweep(store, plan, dry_run=dry_run))
    return reports


def idle_limit(
    store, entries: list[Manifest], max_idle: float | None, now: float
) -> IdleLimit | None:
    if max_idle is None:
        return None
    last_used: dict[int, float] = {}
    for entry in entries:
        seconds = store.last_used(entry)
        if seconds is not None:
            last_used[entry.seq] = seconds
    return IdleLimit(now, max_idle, last_used)


class SweepScheduler:
    """Run `sweep_all` on an interval, inside the process that owns the store.

    A retention policy that needs a human to invoke it is not a policy. This is
    the timer: it lives next to the store (the server, or a precache host), never
    in a publish path, and it cannot take the process down -- a failed sweep is
    logged and the next tick tries again.

    `run_once` is the unit of behaviour and is what tests drive; `start`/`stop`
    only add the clock.
    """

    def __init__(
        self,
        store,
        *,
        interval_s: float,
        keep: int = 2,
        max_bytes: int | None = None,
        dry_run: bool = False,
        log=None,
        max_idle: float | None = DEFAULT_MAX_IDLE_S,
        clock: Callable[[], float] = time.time,
        guard: SweepGuard | None = None,
    ) -> None:
        if interval_s <= 0:
            raise ValueError("interval_s must be positive")
        if keep < 1:
            raise ValueError("keep must be at least 1")
        self.store = store
        self.interval_s = interval_s
        self.keep = keep
        self.max_bytes = max_bytes
        self.dry_run = dry_run
        self.max_idle = max_idle
        self.clock = clock
        self.guard = guard
        self.log = log or (lambda message: None)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.runs = 0
        self.failures = 0

    def run_once(self) -> list[SweepReport]:
        """Sweep every key once. Never raises: a broken sweep must not kill the timer."""
        try:
            reports = sweep_all(
                self.store,
                keep=self.keep,
                max_bytes=self.max_bytes,
                dry_run=self.dry_run,
                max_idle=self.max_idle,
                clock=self.clock,
                guard=self.guard,
            )
            self.runs += 1
            evicted = sum(len(report.evicted) for report in reports)
            freed = sum(report.bytes_freed for report in reports)
            self.log(
                f"sweep: {len(reports)} key(s), {evicted} entr(y/ies) evicted, "
                f"{freed} B freed (dry_run={self.dry_run})"
            )
            return reports
        except Exception as error:  # noqa: BLE001 - the timer outlives its failures
            self.failures += 1
            self.log(f"sweep failed: {type(error).__name__}: {error}")
            return []

    def start(self) -> SweepScheduler:
        if self._thread is not None:
            return self

        def loop() -> None:
            while not self._stop.wait(self.interval_s):
                self.run_once()

        self._thread = threading.Thread(target=loop, name="cache-sweep", daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=self.interval_s + 1)


def orphan_blobs(store, evicted: list[Manifest]) -> list[str]:
    """Digests referenced only by EVICTED entries, across every key in the store.

    A digest that another key still names is *not* an orphan: the blob store is
    global and content addressed, so deleting it would break an unrelated cache.
    """
    if not evicted:
        return []
    # The manifests being evicted are still on disk when this runs, so they must
    # be excluded explicitly: counting them as references would make every
    # eviction look "still in use" and leak every blob forever.
    going: set[tuple[str, int]] = {(m.key.prefix, m.seq) for m in evicted}
    still_referenced: set[str] = set()
    for key in store.keys():
        for manifest in store.entries(key):
            if (manifest.key.prefix, manifest.seq) in going:
                continue
            still_referenced.add(manifest.digest)
    return [manifest.digest for manifest in evicted if manifest.digest not in still_referenced]


def apply_sweep(store, plan: SweepPlan, *, dry_run: bool = False) -> SweepReport:
    """Delete the planned entries, then the blobs nobody references any more."""
    kept = tuple(
        KeptEntry(seq=manifest.seq, reason=plan.reasons.get(manifest.seq, ""))
        for manifest in plan.keep
    )
    evicted = tuple(
        EvictedEntry(seq=manifest.seq, digest=manifest.digest, bytes=manifest.bytes)
        for manifest in plan.evict
    )
    if dry_run or plan.empty:
        return SweepReport(
            key=plan.key.prefix,
            dry_run=dry_run,
            kept=kept,
            evicted=evicted,
            blobs_deleted=(),
            bytes_freed=0,
        )

    orphans = orphan_blobs(store, plan.evict)
    for manifest in plan.evict:
        path = store.root / manifest.key.prefix / f"{manifest.key.tag(manifest.seq)}.json"
        path.unlink(missing_ok=True)
    deleted: list[str] = []
    for digest in orphans:
        blob = store.root / "blobs" / digest.replace(":", "/", 1)
        if blob.exists():
            blob.unlink()
            deleted.append(digest)
    return SweepReport(
        key=plan.key.prefix,
        dry_run=dry_run,
        kept=kept,
        evicted=evicted,
        blobs_deleted=tuple(deleted),
        bytes_freed=plan.evicted_bytes(),
    )
