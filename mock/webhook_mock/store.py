"""SQLite storage of the mock: events, the local action, counters and scripted responses.

One short-lived connection per operation, WAL journal and ``synchronous=FULL`` so that a
2xx is only returned after the event is durable. Every write runs in ``BEGIN IMMEDIATE``:
concurrent deliveries of the same event serialize on the database lock, the unique
``receipts.event_id`` decides which of them applies the local action (spec §7.1, WH-07).
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Final

from webhook_mock.receiver import Delivery, Reason

MAX_SCRIPTED_DELAY_SECONDS: Final = 60.0
BUSY_TIMEOUT_SECONDS: Final = 5.0

_SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    payment_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    status TEXT NOT NULL,
    body_sha256 TEXT NOT NULL,
    calls INTEGER NOT NULL CHECK (calls >= 1),
    duplicate_calls INTEGER NOT NULL DEFAULT 0 CHECK (duplicate_calls >= 0),
    first_received_at TEXT NOT NULL,
    last_received_at TEXT NOT NULL,
    last_attempt INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS receipts (
    event_id TEXT PRIMARY KEY REFERENCES events (event_id),
    recorded_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS actions (
    id INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL REFERENCES events (event_id),
    payment_id TEXT NOT NULL,
    status TEXT NOT NULL,
    applied_at TEXT NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS actions_event_id ON actions (event_id);

CREATE TABLE IF NOT EXISTS rejections (
    reason TEXT PRIMARY KEY,
    count INTEGER NOT NULL CHECK (count >= 1)
) STRICT;

CREATE TABLE IF NOT EXISTS scripted_responses (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mode TEXT NOT NULL CHECK (mode IN ('respond', 'drop', 'accept_then_fail')),
    status INTEGER CHECK (status IS NULL OR status BETWEEN 200 AND 599),
    delay_seconds REAL NOT NULL CHECK (delay_seconds BETWEEN 0 AND 60)
) STRICT;
"""


class Mode(StrEnum):
    """How a scripted response is played.

    * ``respond`` — reply with the status; a 2xx still records the event, others do not;
    * ``drop`` — count the call, record nothing and close the connection without a reply;
    * ``accept_then_fail`` — record the event, then reply with an error status (the lost
      response of FLT-06: the sender retries, the effect stays single).
    """

    RESPOND = "respond"
    DROP = "drop"
    ACCEPT_THEN_FAIL = "accept_then_fail"


@dataclass(frozen=True, slots=True)
class Scripted:
    mode: Mode
    status: int | None = None
    delay_seconds: float = 0.0

    def __post_init__(self) -> None:
        if not 0 <= self.delay_seconds <= MAX_SCRIPTED_DELAY_SECONDS:
            raise ValueError("delay must be within 0..60 seconds")
        if self.mode is Mode.DROP:
            if self.status is not None:
                raise ValueError("drop has no status")
        elif self.status is None or not 200 <= self.status <= 599:
            raise ValueError("status must be within 200..599")
        elif self.mode is Mode.ACCEPT_THEN_FAIL and self.status < 300:
            raise ValueError("accept_then_fail needs a non-2xx status")

    @property
    def applies_effect(self) -> bool:
        if self.mode is Mode.ACCEPT_THEN_FAIL:
            return True
        return self.mode is Mode.RESPOND and self.status is not None and self.status < 300


@dataclass(frozen=True, slots=True)
class Outcome:
    """What a delivery did. ``conflict``: same ID, different signed body — nothing stored."""

    recorded: bool = False
    duplicate: bool = False
    conflict: bool = False
    scripted: Scripted | None = None


@dataclass(frozen=True, slots=True)
class EventView:
    event_id: str
    payment_id: str
    event_type: str
    status: str
    calls: int
    duplicate_calls: int
    effects: int
    first_received_at: str
    last_received_at: str
    last_attempt: int
    recorded_at: str | None


@dataclass(frozen=True, slots=True)
class Stats:
    events: int
    recorded: int
    calls: int
    duplicate_calls: int
    effects: int
    rejected: dict[str, int]
    scripted_pending: int

    @property
    def rejected_total(self) -> int:
        return sum(self.rejected.values())


class Store:
    def __init__(self, path: Path) -> None:
        self.path = path

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, autocommit=True, timeout=BUSY_TIMEOUT_SECONDS)
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA synchronous = FULL")
        return conn

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")

    def initialize(self) -> None:
        """Create the schema and switch the file to WAL (persistent for the database)."""
        with closing(self._connect()) as conn:
            mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
            if mode != "wal":
                raise RuntimeError("SQLite WAL mode is not available")
            conn.executescript(_SCHEMA)

    def ping(self) -> None:
        with closing(self._connect()) as conn:
            conn.execute("SELECT count(*) FROM scripted_responses").fetchone()

    # --- deliveries -----------------------------------------------------------------------

    def record_delivery(self, delivery: Delivery, *, received_at: str) -> Outcome:
        """Count the call, play the next scripted response and apply the action at most once.

        The unique ``event_id`` and the local action are written in the same transaction.
        """
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT body_sha256 FROM events WHERE event_id = ?", (delivery.event_id,)
            ).fetchone()
            if row is not None and row[0] != delivery.body_sha256:
                _count_rejection(conn, Reason.EVENT_CONFLICT)
                return Outcome(conflict=True)
            scripted = _pop_scripted(conn)
            _count_call(conn, delivery, received_at, new=row is None)
            if scripted is not None and not scripted.applies_effect:
                return Outcome(scripted=scripted)
            inserted = conn.execute(
                "INSERT INTO receipts (event_id, recorded_at) VALUES (?, ?)"
                " ON CONFLICT (event_id) DO NOTHING",
                (delivery.event_id, received_at),
            ).rowcount
            if inserted == 1:
                conn.execute(
                    "INSERT INTO actions (event_id, payment_id, status, applied_at)"
                    " VALUES (?, ?, ?, ?)",
                    (delivery.event_id, delivery.payment_id, delivery.status, received_at),
                )
                return Outcome(recorded=True, scripted=scripted)
            conn.execute(
                "UPDATE events SET duplicate_calls = duplicate_calls + 1 WHERE event_id = ?",
                (delivery.event_id,),
            )
            return Outcome(duplicate=True, scripted=scripted)

    def count_rejection(self, reason: Reason) -> None:
        with self._transaction() as conn:
            _count_rejection(conn, reason)

    # --- scripted responses (CLI and test fixtures only, never HTTP) ----------------------

    def push_scripted(self, scripted: Scripted, *, times: int = 1) -> None:
        if times < 1:
            raise ValueError("times must be positive")
        with self._transaction() as conn:
            conn.executemany(
                "INSERT INTO scripted_responses (mode, status, delay_seconds) VALUES (?, ?, ?)",
                [(scripted.mode.value, scripted.status, scripted.delay_seconds)] * times,
            )

    def pending_scripted(self) -> list[Scripted]:
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT mode, status, delay_seconds FROM scripted_responses ORDER BY id"
            ).fetchall()
        return [Scripted(Mode(mode), status, delay) for mode, status, delay in rows]

    def clear_scripted(self) -> int:
        with self._transaction() as conn:
            return conn.execute("DELETE FROM scripted_responses").rowcount

    # --- read side ------------------------------------------------------------------------

    def event(self, event_id: str) -> EventView | None:
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT e.event_id, e.payment_id, e.event_type, e.status, e.calls,"
                " e.duplicate_calls,"
                " (SELECT count(*) FROM actions a WHERE a.event_id = e.event_id),"
                " e.first_received_at, e.last_received_at, e.last_attempt, r.recorded_at"
                " FROM events e LEFT JOIN receipts r ON r.event_id = e.event_id"
                " WHERE e.event_id = ?",
                (event_id,),
            ).fetchone()
        return None if row is None else EventView(*row)

    def stats(self) -> Stats:
        with closing(self._connect()) as conn:
            conn.execute("BEGIN")
            events, calls, duplicates = conn.execute(
                "SELECT count(*), coalesce(sum(calls), 0), coalesce(sum(duplicate_calls), 0)"
                " FROM events"
            ).fetchone()
            recorded = conn.execute("SELECT count(*) FROM receipts").fetchone()[0]
            effects = conn.execute("SELECT count(*) FROM actions").fetchone()[0]
            pending = conn.execute("SELECT count(*) FROM scripted_responses").fetchone()[0]
            rejected = dict(
                conn.execute("SELECT reason, count FROM rejections ORDER BY reason").fetchall()
            )
            conn.execute("COMMIT")
        return Stats(
            events=events,
            recorded=recorded,
            calls=calls,
            duplicate_calls=duplicates,
            effects=effects,
            rejected=rejected,
            scripted_pending=pending,
        )


def _count_rejection(conn: sqlite3.Connection, reason: Reason) -> None:
    conn.execute(
        "INSERT INTO rejections (reason, count) VALUES (?, 1)"
        " ON CONFLICT (reason) DO UPDATE SET count = count + 1",
        (reason.value,),
    )


def _pop_scripted(conn: sqlite3.Connection) -> Scripted | None:
    row = conn.execute(
        "SELECT id, mode, status, delay_seconds FROM scripted_responses ORDER BY id LIMIT 1"
    ).fetchone()
    if row is None:
        return None
    conn.execute("DELETE FROM scripted_responses WHERE id = ?", (row[0],))
    return Scripted(Mode(row[1]), row[2], row[3])


def _count_call(
    conn: sqlite3.Connection, delivery: Delivery, received_at: str, *, new: bool
) -> None:
    if new:
        conn.execute(
            "INSERT INTO events (event_id, payment_id, event_type, status, body_sha256, calls,"
            " first_received_at, last_received_at, last_attempt)"
            " VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?)",
            (
                delivery.event_id,
                delivery.payment_id,
                delivery.event_type,
                delivery.status,
                delivery.body_sha256,
                received_at,
                received_at,
                delivery.attempt,
            ),
        )
        return
    conn.execute(
        "UPDATE events SET calls = calls + 1, last_received_at = ?, last_attempt = ?"
        " WHERE event_id = ?",
        (received_at, delivery.attempt, delivery.event_id),
    )
