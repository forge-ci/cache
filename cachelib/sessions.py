"""Sessions: one build's cache lifecycle, logged append-only in sqlite.

The database is a *history*, not the cache. Store manifests stay authoritative;
drop the file and the log can be rebuilt by replaying sessions against the store.
That distinction is what keeps the interesting properties:

* **Append-only.** Every operation is one INSERT. A close, a failure, a re-close
  is another event. Nothing is ever UPDATEd, so a recorded session cannot be
  quietly rewritten and replay means what it says.
* **Single writer, WAL.** Concurrent readers never block on a publish.
* **Derived state.** `status` is computed from the events, not maintained in a
  column that could disagree with them.

Replay re-executes a session's recorded operations against a store and reports,
per step, whether the decision is still the one that was taken. A dry run only
computes; a live run also reads the blobs it would apply, which proves the bytes
are still there. Publishing is never re-executed: replaying a publish against a
live store would duplicate entries, so a live replay skips it and says so.
"""

from __future__ import annotations

import sqlite3
import tempfile
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import TypedDict

from .access import Access
from .chain import PushPlan, RestorePlan, plan_push, plan_restore
from .fingerprint import Fingerprint
from .manifest import Key, Manifest
from .store import FileStore


class SessionStatus(Enum):
    OPEN = "open"
    CLOSED = "closed"
    FAILED = "failed"

    @classmethod
    def parse(cls, value: SessionStatus | str) -> SessionStatus:
        if isinstance(value, cls):
            return value
        try:
            return cls(value)
        except ValueError as error:
            raise ValueError(f"unknown session status {value!r}") from error


class SessionOp(Enum):
    RESTORE = "restore"
    PUBLISH = "publish"
    PRESENT = "present"
    CLOSE = "close"
    FAIL = "fail"

    @classmethod
    def parse(cls, value: SessionOp | str) -> SessionOp | None:
        if isinstance(value, cls):
            return value
        try:
            return cls(value)
        except ValueError:
            return None


class EventOutcome(Enum):
    OK = "ok"
    MISS = "miss"
    CLOSED = "closed"
    FAILED = "failed"


OPEN = SessionStatus.OPEN
CLOSED = SessionStatus.CLOSED
FAILED = SessionStatus.FAILED

# Operations the logger understands. Anything else is stored and reported, but
# replay marks it as not replayable rather than guessing.
RESTORE = SessionOp.RESTORE
PUBLISH = SessionOp.PUBLISH
PRESENT = SessionOp.PRESENT
CLOSE = SessionOp.CLOSE
FAIL = SessionOp.FAIL


class SessionEventWire(TypedDict):
    ordinal: int
    op: str
    seq: int | None
    digest: str | None
    bytes: int | None
    outcome: str
    detail: str
    at: str


class ReplayStepWire(TypedDict):
    ordinal: int
    op: str
    recorded: str
    replayed: str
    matches: bool
    note: str


# In `PRAGMA user_version`. Raise it with every new table.
SCHEMA_VERSION = 1
SCHEMA = """
CREATE TABLE IF NOT EXISTS session (
    id          TEXT PRIMARY KEY,
    repo        TEXT NOT NULL,
    family      TEXT NOT NULL,
    platform    TEXT NOT NULL,
    identity    TEXT NOT NULL,
    ref         TEXT NOT NULL DEFAULT '',
    sha         TEXT NOT NULL DEFAULT '',
    run_id      TEXT NOT NULL DEFAULT '',
    job         TEXT NOT NULL DEFAULT '',
    started_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS session_access (
    session_id  TEXT PRIMARY KEY,
    access      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fingerprint (
    repo        TEXT NOT NULL,
    family      TEXT NOT NULL,
    platform    TEXT NOT NULL,
    identity    TEXT NOT NULL,
    chain       TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    PRIMARY KEY (repo, family, platform, identity, chain, fingerprint)
);
CREATE TABLE IF NOT EXISTS event (
    session_id  TEXT NOT NULL,
    ordinal     INTEGER NOT NULL,
    op          TEXT NOT NULL,
    seq         INTEGER,
    digest      TEXT,
    bytes       INTEGER,
    outcome     TEXT NOT NULL DEFAULT 'ok',
    detail      TEXT NOT NULL DEFAULT '',
    at          TEXT NOT NULL,
    PRIMARY KEY (session_id, ordinal)
);
CREATE INDEX IF NOT EXISTS event_session ON event (session_id, ordinal);
"""


def timestamp(seconds: float) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def restore_signature(plan: RestorePlan) -> str:
    """What a restore decided, in one comparable string."""
    if not plan.hit:
        return f"miss:{plan.reason}"
    return "|".join(f"s{layer.seq:06d}:{layer.digest}" for layer in plan.layers)


def publish_signature(plan: PushPlan) -> str:
    """What a publish decided, in one comparable string."""
    parent = plan.parent.digest if plan.parent else "-"
    return f"{plan.kind.value} s{plan.seq:06d} parent={parent}"


@dataclass(frozen=True)
class SessionEvent:
    ordinal: int
    op: SessionOp | str
    seq: int | None
    digest: str | None
    bytes: int | None
    outcome: str
    detail: str
    at: str

    def to_wire(self) -> SessionEventWire:
        return {
            "ordinal": self.ordinal,
            "op": self.op.value if isinstance(self.op, SessionOp) else self.op,
            "seq": self.seq,
            "digest": self.digest,
            "bytes": self.bytes,
            "outcome": self.outcome,
            "detail": self.detail,
            "at": self.at,
        }


@dataclass(frozen=True)
class Session:
    id: str
    key: Key
    identity: str
    ref: str
    sha: str
    run_id: str
    job: str
    started_at: str
    status: SessionStatus
    # What the token that opened it could do. It limits the session for good.
    access: Access

    @property
    def closed(self) -> bool:
        return self.status in (CLOSED, FAILED)


class SessionLog:
    """`sqlite.db`: sessions and their events, append-only."""

    def __init__(self, path: str | Path, clock: Callable[[], float] = time.time) -> None:
        self.path = Path(path)
        self._clock = clock
        if self.path.parent and str(self.path.parent) not in ("", "."):
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(
            self.path, timeout=5, isolation_level=None, check_same_thread=False
        )
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        # No disk sync per commit: on a busy disk one can take a second, and a
        # request makes several. A power loss can cost the last events, which a
        # history can bear. It cannot damage the file.
        self._db.execute("PRAGMA synchronous=NORMAL")
        if self._pragma("user_version") < SCHEMA_VERSION:
            self._db.executescript(
                f"BEGIN IMMEDIATE; {SCHEMA}; PRAGMA user_version={SCHEMA_VERSION}; COMMIT;"
            )

    def _pragma(self, name: str) -> int:
        row = self._db.execute(f"PRAGMA {name}").fetchone()
        return int(row[0])

    # -- lifecycle ---------------------------------------------------------
    def sync_level(self) -> int:
        return self._pragma("synchronous")

    def close_connection(self) -> None:
        self._db.close()

    def __enter__(self) -> SessionLog:
        return self

    def __exit__(self, *_: object) -> None:
        self.close_connection()

    # -- writes (INSERT only) ---------------------------------------------
    def open(
        self,
        key: Key,
        identity: str,
        ref: str = "",
        sha: str = "",
        run_id: str = "",
        job: str = "",
        access: Access = Access.READ,
    ) -> Session:
        session_id = uuid.uuid4().hex
        started = timestamp(self._clock())
        self._db.execute("BEGIN IMMEDIATE")
        self._db.execute(
            "INSERT INTO session (id, repo, family, platform, identity, ref, sha, "
            "run_id, job, started_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                session_id,
                key.repo,
                key.family,
                key.platform,
                identity,
                ref,
                sha,
                run_id,
                job,
                started,
            ),
        )
        self._db.execute(
            "INSERT INTO session_access (session_id, access) VALUES (?,?)",
            (session_id, access.to_wire()),
        )
        self._db.execute("COMMIT")
        return Session(session_id, key, identity, ref, sha, run_id, job, started, OPEN, access)

    def append(
        self,
        session_id: str,
        op: SessionOp | str,
        *,
        seq: int | None = None,
        digest: str | None = None,
        size: int | None = None,
        outcome: EventOutcome | str = EventOutcome.OK,
        detail: str = "",
    ) -> int:
        """Append one event; returns its ordinal. Never updates an earlier row."""
        ordinal = self._next_ordinal(session_id)
        op_wire = op.value if isinstance(op, SessionOp) else op
        outcome_wire = outcome.value if isinstance(outcome, EventOutcome) else outcome
        self._db.execute(
            "INSERT INTO event (session_id, ordinal, op, seq, digest, bytes, outcome, "
            "detail, at) VALUES (?,?,?,?,?,?,?,?,?)",
            (
                session_id,
                ordinal,
                op_wire,
                seq,
                digest,
                size,
                outcome_wire,
                detail,
                timestamp(self._clock()),
            ),
        )
        return ordinal

    def seal(self, session_id: str, outcome: SessionStatus = CLOSED, detail: str = "") -> int:
        """Close a session. Sealing twice appends a second event and changes nothing."""
        session = self.get(session_id)
        if session is None:
            raise KeyError(f"no session {session_id}")
        resolved = SessionStatus.parse(outcome)
        op = FAIL if resolved is FAILED else CLOSE
        return self.append(session_id, op, outcome=resolved.value, detail=detail)

    def record_fingerprint(
        self, key: Key, identity: str, chain: str, fingerprint: Fingerprint
    ) -> None:
        """CHAIN (a `restore_signature`) holds the dependencies of FINGERPRINT."""
        self._db.execute(
            "INSERT OR IGNORE INTO fingerprint "
            "(repo, family, platform, identity, chain, fingerprint) VALUES (?,?,?,?,?,?)",
            (key.repo, key.family, key.platform, identity, chain, fingerprint.digest),
        )

    # -- reads -------------------------------------------------------------
    def has_fingerprint(
        self, key: Key, identity: str, chain: str, fingerprint: Fingerprint
    ) -> bool:
        row = self._db.execute(
            "SELECT 1 FROM fingerprint WHERE repo = ? AND family = ? AND platform = ? "
            "AND identity = ? AND chain = ? AND fingerprint = ?",
            (key.repo, key.family, key.platform, identity, chain, fingerprint.digest),
        ).fetchone()
        return row is not None

    def restoring(self, since: float) -> set[str]:  # pyrighter: edge
        """Newest layer of each chain restored after SINCE by a session still open."""
        rows = self._db.execute(
            "SELECT DISTINCT digest FROM event AS e WHERE op = ? AND outcome = ? AND at >= ? "
            "AND digest IS NOT NULL AND NOT EXISTS (SELECT 1 FROM event AS seal "
            "WHERE seal.session_id = e.session_id AND seal.op IN (?, ?))",
            (
                RESTORE.value,
                EventOutcome.OK.value,
                timestamp(since),
                CLOSE.value,
                FAIL.value,
            ),
        )
        return {str(digest) for (digest,) in rows}

    def _next_ordinal(self, session_id: str) -> int:
        row = self._db.execute(
            "SELECT COALESCE(MAX(ordinal), 0) AS top FROM event WHERE session_id = ?",
            (session_id,),
        ).fetchone()
        return int(row["top"]) + 1

    def events(self, session_id: str) -> list[SessionEvent]:
        rows = self._db.execute(
            "SELECT ordinal, op, seq, digest, bytes, outcome, detail, at FROM event "
            "WHERE session_id = ? ORDER BY ordinal",
            (session_id,),
        ).fetchall()
        events: list[SessionEvent] = []
        for row in rows:
            raw_op = str(row["op"])
            parsed_op = SessionOp.parse(raw_op)
            events.append(
                SessionEvent(
                    ordinal=int(row["ordinal"]),
                    op=parsed_op if parsed_op is not None else raw_op,
                    seq=row["seq"],
                    digest=row["digest"],
                    bytes=row["bytes"],
                    outcome=str(row["outcome"]),
                    detail=str(row["detail"]),
                    at=str(row["at"]),
                )
            )
        return events

    def get(self, session_id: str) -> Session | None:
        row = self._db.execute("SELECT * FROM session WHERE id = ?", (session_id,)).fetchone()
        if row is None:
            return None
        return Session(
            row["id"],
            Key(row["repo"], row["family"], row["platform"]),
            row["identity"],
            row["ref"],
            row["sha"],
            row["run_id"],
            row["job"],
            row["started_at"],
            self._status(session_id),
            self._access(session_id),
        )

    def sessions(
        self,
        repo: str | None = None,
        limit: int = 100,
        visible: Callable[[Key], bool] = lambda _key: True,
    ) -> list[Session]:
        """The newest sessions, at most `limit` of those that `visible` accepts."""
        columns = "SELECT id, repo, family, platform FROM session"
        newest_first = "ORDER BY started_at DESC"
        if repo is None:
            rows = self._db.execute(f"{columns} {newest_first}")
        else:
            rows = self._db.execute(f"{columns} WHERE repo = ? {newest_first}", (repo,))
        found: list[Session] = []
        for session_id, owner_and_name, family, platform in rows:
            if len(found) == limit:
                break
            if not visible(Key(owner_and_name, family, platform)):
                continue
            session = self.get(session_id)
            if session is not None:
                found.append(session)
        return found

    def _access(self, session_id: str) -> Access:
        row = self._db.execute(
            "SELECT access FROM session_access WHERE session_id = ?", (session_id,)
        ).fetchone()
        # Sessions from before access levels were opened by the single token,
        # which could do everything, so only such a token may continue them.
        return Access.ADMIN if row is None else Access.parse(row[0])

    def _status(self, session_id: str) -> SessionStatus:
        row = self._db.execute(
            "SELECT op FROM event WHERE session_id = ? AND op IN (?, ?) "
            "ORDER BY ordinal DESC LIMIT 1",
            (session_id, CLOSE.value, FAIL.value),
        ).fetchone()
        if row is None:
            return OPEN
        return CLOSED if row["op"] == CLOSE.value else FAILED


# -- replay ----------------------------------------------------------------


@dataclass(frozen=True)
class ReplayStep:
    ordinal: int
    op: SessionOp | str
    recorded: str
    replayed: str
    matches: bool
    note: str

    def to_wire(self) -> ReplayStepWire:
        return {
            "ordinal": self.ordinal,
            "op": self.op.value if isinstance(self.op, SessionOp) else self.op,
            "recorded": self.recorded,
            "replayed": self.replayed,
            "matches": self.matches,
            "note": self.note,
        }


@dataclass(frozen=True)
class ReplayReport:
    session_id: str
    dry_run: bool
    steps: list[ReplayStep]

    @property
    def identical(self) -> bool:
        return all(step.matches for step in self.steps)

    @property
    def divergent(self) -> list[ReplayStep]:
        return [step for step in self.steps if not step.matches]


def replay(
    log: SessionLog, store: FileStore, session_id: str, dry_run: bool = True
) -> ReplayReport:
    """Re-derive a recorded session's decisions against the store as it is now.

    Every restore/publish event carries the decision it took (`detail`). Replay
    recomputes that decision from current store state and compares. A live run
    (dry_run=False) additionally fetches the layers a restore would apply, which
    is the only way to know the bytes still exist; publishes are never
    re-executed, because that would duplicate live entries.
    """
    session = log.get(session_id)
    if session is None:
        raise KeyError(f"no session {session_id}")
    entries = store.entries(session.key)
    by_seq = {m.seq: m for m in entries}
    # The store as the session saw it: entries published before the session's
    # own first publish, plus whatever the session published as we walk. Without
    # this, replaying a session that started empty and then published would
    # "diverge" on its own opening miss.
    session_events = log.events(session_id)
    recorded_publishes = [
        event.seq for event in session_events if event.op is PUBLISH and event.seq is not None
    ]
    first = min(recorded_publishes) if recorded_publishes else None
    view = [m for m in entries if first is None or m.seq < first]
    steps: list[ReplayStep] = []
    for event in session_events:
        op = event.op
        recorded = event.detail
        if op is RESTORE:
            plan = plan_restore(view, session.identity)
            replayed = restore_signature(plan)
            note = "recomputed"
            if not dry_run and plan.hit:
                with tempfile.TemporaryDirectory() as tmp:
                    for index, layer in enumerate(plan.layers):
                        store.get_blob(layer, Path(tmp) / f"layer-{index}")
                note = f"recomputed and read {len(plan.layers)} layer(s)"
        elif op is PUBLISH:
            plan = plan_push(view, session.key, session.identity, digest=event.digest)
            replayed = publish_signature(plan)
            note = "recomputed" if dry_run else "recomputed (publish not re-executed)"
            published = by_seq.get(event.seq or -1)
            if published is not None:
                view.append(published)
            else:
                note += "; the entry this session published is no longer in the store"
        else:
            steps.append(
                ReplayStep(event.ordinal, op, recorded, "", True, "not replayable by design")
            )
            continue
        steps.append(ReplayStep(event.ordinal, op, recorded, replayed, recorded == replayed, note))
    return ReplayReport(session_id, dry_run, steps)


def record_restore(log: SessionLog, session_id: str, plan: RestorePlan) -> int:
    """Log what a restore decided, so replay has something to re-derive."""
    if not plan.hit:
        return log.append(
            session_id, RESTORE, outcome=EventOutcome.MISS, detail=restore_signature(plan)
        )
    tip = plan.tip
    return log.append(
        session_id,
        RESTORE,
        seq=tip.seq if tip else None,
        digest=tip.digest if tip else None,
        detail=restore_signature(plan),
    )


def record_publish(
    log: SessionLog, session_id: str, plan: PushPlan, manifest: Manifest | None = None
) -> int:
    return log.append(
        session_id,
        PUBLISH,
        seq=plan.seq,
        digest=manifest.digest if manifest else None,
        size=manifest.bytes if manifest else None,
        detail=publish_signature(plan),
    )


__all__ = [
    "CLOSE",
    "CLOSED",
    "FAIL",
    "FAILED",
    "OPEN",
    "PRESENT",
    "PUBLISH",
    "RESTORE",
    "EventOutcome",
    "ReplayReport",
    "ReplayStep",
    "ReplayStepWire",
    "Session",
    "SessionEvent",
    "SessionEventWire",
    "SessionLog",
    "SessionOp",
    "SessionStatus",
    "publish_signature",
    "record_publish",
    "record_restore",
    "replay",
    "restore_signature",
    "timestamp",
]
