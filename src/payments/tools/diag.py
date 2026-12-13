"""Read-only diagnostics of a running stack (spec §6.4, §7.3; implementation plan 6.5).

Runs inside the consumer container::

    python -m payments.tools.diag                       # summary as a table
    python -m payments.tools.diag --json                # the same as one JSON document
    python -m payments.tools.diag --log                 # the same as JSON log records (§7.3)
    python -m payments.tools.diag --payment <uuid>      # a payment and its outbox chain

The summary shows what §7.3 asks to observe: payments by status, failure code and delivery
status; outbox rows by kind with retries and dead rows; the publication backlog and the age of
the oldest overdue row; stuck rows (published more than 10 minutes ago, not handled);
unpublishable rows (see below); orphaned payments; outbox rows older than 30 days (§4.4);
delivery time p50/p95 over a recent window; the Publisher's ``LISTEN`` connection; depths of
``payments.new`` and ``payments.dlq``.
``--payment`` accepts a ``payment_id``, a ``message_id`` (outbox ``id``, also the DLQ message
ID), an ``event_id`` or a ``request_id``, which is how the IDs of §6.4 are correlated; an ID
that matches several payments lists each of them, at most ten, and says so when there were
more. The first three are looked up by index; ``request_id`` has none, so the outbox is
scanned for it only when no other ID matched.

Thresholds checked (the exit code reflects them):

* ``stuck_rows`` — no stuck rows; dead rows are never handled (§4.2) and are not stuck;
* ``unpublishable_rows`` — no row the Publisher refused as stored (its last publish error is
  ``invalid_task`` or ``unroutable_kind``, it is neither published nor handled). Such a row is
  stuck before publication: it is claimed again after every backoff, about once a minute, and
  fails the same way until an operator repairs it or the code is fixed. The spec has no
  terminal state for it, so it is told apart by these columns only. It is not counted in
  ``stuck_rows``, which keeps the meaning of §7.3;
* ``publish_lag_seconds`` — the oldest due, unpublished row waits at most 60 s (§5.3);
* ``orphaned_payments`` — no payment waits for work that has no open task: ``pending`` without
  an unhandled ``payment.process`` row, or delivery ``scheduled``/``retry`` without an
  unhandled ``webhook.send`` row, unchanged for more than 5 minutes (§4.3 writes both in one
  transaction, so this is a broken invariant, not a race);
* ``dlq_depth`` — ``payments.dlq`` is empty (test plan OPS-12);
* ``consumers`` — ``payments.new`` has a subscriber.

Exit codes: 0 — every check passed; 1 — a check failed (for ``--payment``: a row of the chain
is stuck, unpublishable or overdue, or the payment is orphaned); 2 — bad usage; 3 — a source
could not be read (the database, the broker or the configuration) and nothing failed among the
rest; 4 — no such payment.

Safety: the database is read in one ``REPEATABLE READ READ ONLY`` transaction with a statement
timeout, as the read-only role ``payments_diag`` by default (``DIAG_DB_USER``, see
:class:`~payments.settings.DiagSettings`). The broker is asked with passive declarations only,
which never create anything. Output contains IDs, statuses, counters, safe error codes and
times: never amounts, descriptions, metadata, webhook URLs, idempotency keys, payloads,
secrets or exception messages. ``--no-broker`` skips the broker (the API container has no
AMQP credentials).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Final, Literal, Protocol, TextIO
from uuid import UUID

import asyncpg
from pydantic import SecretStr, ValidationError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from payments.adapters.rabbit import QUEUE_DLQ, QUEUE_WORK
from payments.db.listen import APPLICATION_NAME as LISTEN_APPLICATION_NAME
from payments.db.outbox import PublishFailure
from payments.domain.constants import (
    PUBLISH_DELAY_WARNING_SECONDS,
    FailureCode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.timefmt import format_optional, format_timestamp
from payments.observability import Logger, configure_logging, get_logger
from payments.settings import ConfigError, DiagSettings

APPLICATION_NAME: Final = "payments-diag"
STUCK_AFTER_SECONDS: Final = 600  # §7.3: published more than 10 minutes ago, not handled
OLD_ROWS_AFTER_DAYS: Final = 30  # §4.4, §7.3
PUBLISH_LAG_LIMIT_SECONDS: Final = PUBLISH_DELAY_WARNING_SECONDS  # §5.3: warn after a minute
ORPHANED_AFTER_SECONDS: Final = 300
DLQ_DEPTH_LIMIT: Final = 0
MIN_CONSUMERS: Final = 1

QUEUES: Final = (QUEUE_WORK, QUEUE_DLQ)  # §5.1

WORK_KINDS: Final = (TaskKind.PAYMENT_PROCESS.value, TaskKind.WEBHOOK_SEND.value)
DEAD_KINDS: Final = (TaskKind.PAYMENT_DEAD.value, TaskKind.WEBHOOK_DEAD.value)
# Publication failures that repeat on every claim: the stored row is at fault, not the broker.
UNPUBLISHABLE_ERRORS: Final = (
    PublishFailure.INVALID_TASK.value,
    PublishFailure.UNROUTABLE_KIND.value,
)

DEFAULT_LIMIT: Final = 20
MAX_LIMIT: Final = 1000
MAX_MATCHES: Final = 10  # payments shown for one ID passed to --payment
DEFAULT_WINDOW_MINUTES: Final = 60
MAX_WINDOW_MINUTES: Final = 7 * 24 * 60
CONNECT_TIMEOUT_SECONDS: Final = 5.0
STATEMENT_TIMEOUT: Final = "5s"
RUN_TIMEOUT_SECONDS: Final = 30.0

EXIT_OK: Final = 0
EXIT_ATTENTION: Final = 1
EXIT_USAGE: Final = 2
EXIT_UNAVAILABLE: Final = 3
EXIT_NOT_FOUND: Final = 4

INVALID: Final = "[invalid]"
_TOKEN = re.compile(r"[A-Za-z0-9_.:-]{1,64}")
_SQLSTATE = re.compile(r"[0-9A-Z]{5}")


class SourceUnavailable(Exception):
    """A source could not be read.

    Only safe parts are kept: the source, an error class name and an SQLSTATE, or the message
    of a :class:`~payments.settings.ConfigError`, which never contains secret values.
    """

    def __init__(self, source: str, error: str, detail: str = "") -> None:
        super().__init__(source, error, detail)
        self.source = source
        self.error = error
        self.detail = detail

    def __str__(self) -> str:
        return f"{self.source}: {self.detail or self.error}"


def safe_token(value: object) -> str:
    """A short enumerable code as is, anything else as ``[invalid]``."""
    if isinstance(value, str) and _TOKEN.fullmatch(value):
        return value
    return INVALID


def _optional_token(value: object) -> str | None:
    return None if value is None else safe_token(value)


def optional_uuid(value: str | None) -> UUID | None:
    """A UUID read from JSON text; anything else is dropped rather than shown."""
    if value is None:
        return None
    try:
        return UUID(value)
    except ValueError:
        return None


def age_seconds(now: datetime, since: datetime | None) -> float | None:
    """Seconds from ``since`` to ``now`` on the database clock; never negative."""
    if since is None:
        return None
    return max(0.0, (now - since).total_seconds())


# --- what is collected ---------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PaymentCounts:
    total: int
    by_status: dict[str, int]
    by_failure_code: dict[str, int]
    by_webhook_status: dict[str, int]


def _zeroes(values: Iterable[StrEnum]) -> dict[str, int]:
    return {value.value: 0 for value in values}


def count_payments(rows: Iterable[tuple[str, str | None, str, int]]) -> PaymentCounts:
    """Fold ``(status, failure_code, webhook_status, count)`` groups; every known value shown."""
    by_status = _zeroes(PaymentStatus)
    by_failure = _zeroes(FailureCode)
    by_webhook = _zeroes(WebhookStatus)
    total = 0
    for status, failure_code, webhook_status, count in rows:
        total += count
        key = safe_token(status)
        by_status[key] = by_status.get(key, 0) + count
        if failure_code is not None:
            key = safe_token(failure_code)
            by_failure[key] = by_failure.get(key, 0) + count
        key = safe_token(webhook_status)
        by_webhook[key] = by_webhook.get(key, 0) + count
    return PaymentCounts(total, by_status, by_failure, by_webhook)


@dataclass(frozen=True, slots=True)
class OutboxCounts:
    total: int
    by_kind: dict[str, int]
    retries: dict[str, int]  # rows with attempt 2 or 3 of a work kind: one per scheduled retry

    @property
    def dead_rows(self) -> int:
        return sum(self.by_kind.get(kind, 0) for kind in DEAD_KINDS)


def count_outbox(rows: Iterable[tuple[str, int, int]]) -> OutboxCounts:
    """Fold ``(kind, attempt, count)`` groups of the whole outbox."""
    by_kind = _zeroes(TaskKind)
    retries = dict.fromkeys(WORK_KINDS, 0)
    total = 0
    for kind, attempt, count in rows:
        total += count
        key = safe_token(kind)
        by_kind[key] = by_kind.get(key, 0) + count
        if key in retries and attempt > 1:
            retries[key] += count
    return OutboxCounts(total, by_kind, retries)


@dataclass(frozen=True, slots=True)
class Backlog:
    """Rows neither published nor handled (the partial index of §4.2)."""

    depth: int
    due: int  # available_at has come
    backing_off: int  # due, but waiting for publish_after after a transport error
    leased: int
    oldest_due_at: datetime | None


@dataclass(frozen=True, slots=True)
class StuckRow:
    message_id: UUID
    payment_id: UUID
    kind: str
    attempt: int
    request_id: UUID
    published_at: datetime


@dataclass(frozen=True, slots=True)
class UnpublishableRow:
    message_id: UUID
    payment_id: UUID
    kind: str
    attempt: int
    request_id: UUID
    error: str  # last_publish_error, one of UNPUBLISHABLE_ERRORS
    publish_attempts: int
    available_at: datetime


@dataclass(frozen=True, slots=True)
class Delivery:
    """Time from ``created_at`` to ``delivered_at`` of payments delivered within the window."""

    window_seconds: int
    count: int
    p50_seconds: float | None
    p95_seconds: float | None


@dataclass(frozen=True, slots=True)
class Connections:
    """Other client sessions of this database, and the Publisher's ``LISTEN`` connections.

    The ``LISTEN`` connection is recognised by its ``application_name`` and the worker's role
    (``usename``): its last statement is the periodic ``SELECT 1`` probe, and the statement of
    another role's session is hidden without ``pg_read_all_stats``, while ``application_name``
    and ``usename`` are visible to every role. The application name alone could be set by any
    client of the database. Both numbers are shown only, no check depends on them.

    ``total`` is approximate when the diagnostic role is not the session's own: the backend
    type of another role's session is hidden as well, so a background process working in this
    database (an autovacuum worker, a parallel worker) counts as a client.
    """

    total: int
    listening: int


@dataclass(frozen=True, slots=True)
class DbSummary:
    now: datetime
    payments: PaymentCounts
    outbox: OutboxCounts
    backlog: Backlog
    stuck_count: int
    oldest_stuck_at: datetime | None
    stuck_rows: tuple[StuckRow, ...]
    old_rows: int
    delivery: Delivery
    connections: Connections
    # payments waiting for a task that has no open row, by the kind of the missing task
    orphaned: dict[str, int] = field(default_factory=lambda: dict.fromkeys(WORK_KINDS, 0))
    unpublishable_count: int = 0
    unpublishable_rows: tuple[UnpublishableRow, ...] = ()

    @property
    def lag_seconds(self) -> float:
        return age_seconds(self.now, self.backlog.oldest_due_at) or 0.0

    @property
    def orphaned_count(self) -> int:
        return sum(self.orphaned.values())


@dataclass(frozen=True, slots=True)
class QueueStats:
    messages: int
    consumers: int


BrokerState = Literal["ok", "unavailable", "skipped"]


@dataclass(frozen=True, slots=True)
class BrokerReport:
    state: BrokerState
    queues: dict[str, QueueStats | None] = field(default_factory=dict)  # None: not declared
    error: str | None = None


@dataclass(frozen=True, slots=True)
class PaymentInfo:
    payment_id: UUID
    status: str
    failure_code: str | None
    process_attempts: int
    created_at: datetime
    updated_at: datetime
    processed_at: datetime | None
    event_id: UUID | None
    webhook_status: str
    webhook_attempts: int
    next_attempt_at: datetime | None
    delivered_at: datetime | None
    last_webhook_error: str | None


@dataclass(frozen=True, slots=True)
class OutboxRow:
    message_id: UUID
    kind: str
    attempt: int
    request_id: UUID
    created_at: datetime
    available_at: datetime
    publish_after: datetime
    publish_attempts: int
    last_publish_error: str | None
    published_at: datetime | None
    handled_at: datetime | None
    lease_until: datetime | None
    reason: str | None  # dead rows only (§5.2)
    source_message_id: UUID | None  # dead rows only


@dataclass(frozen=True, slots=True)
class PaymentReport:
    now: datetime
    payment: PaymentInfo
    rows: tuple[OutboxRow, ...]


class RowState(StrEnum):
    HANDLED = "handled"
    DEAD_LETTERED = "dead_lettered"  # a dead row confirmed into payments.dlq
    STUCK = "stuck"
    PUBLISHED = "published"
    UNPUBLISHABLE = "unpublishable"  # refused as stored, see UNPUBLISHABLE_ERRORS
    SCHEDULED = "scheduled"  # available_at is in the future
    OVERDUE = "overdue"  # due for longer than the publish lag limit
    LEASED = "leased"
    BACKOFF = "backoff"
    DUE = "due"


ATTENTION_STATES: Final = frozenset({RowState.STUCK, RowState.UNPUBLISHABLE, RowState.OVERDUE})
_WEBHOOK_WAITING: Final = frozenset({WebhookStatus.SCHEDULED.value, WebhookStatus.RETRY.value})


def missing_tasks(report: PaymentReport) -> tuple[str, ...]:
    """Kinds of task the payment waits for without an open (unhandled) row (§4.3).

    The same rule as the ``orphaned_payments`` check: only a payment unchanged for more than
    :data:`ORPHANED_AFTER_SECONDS` counts.
    """
    info = report.payment
    if (age_seconds(report.now, info.updated_at) or 0.0) <= ORPHANED_AFTER_SECONDS:
        return ()
    open_kinds = {row.kind for row in report.rows if row.handled_at is None}
    waiting = []
    if info.status == PaymentStatus.PENDING.value:
        waiting.append(TaskKind.PAYMENT_PROCESS.value)
    if info.webhook_status in _WEBHOOK_WAITING:
        waiting.append(TaskKind.WEBHOOK_SEND.value)
    return tuple(kind for kind in waiting if kind not in open_kinds)


def row_state(row: OutboxRow, now: datetime) -> RowState:
    """Where one outbox row is; the same rules as the summary checks."""
    if row.handled_at is not None:
        return RowState.HANDLED
    if row.published_at is not None:
        if row.kind in DEAD_KINDS:
            return RowState.DEAD_LETTERED
        published = age_seconds(now, row.published_at) or 0.0
        return RowState.STUCK if published > STUCK_AFTER_SECONDS else RowState.PUBLISHED
    if row.last_publish_error in UNPUBLISHABLE_ERRORS:
        return RowState.UNPUBLISHABLE
    if row.available_at > now:
        return RowState.SCHEDULED
    if (age_seconds(now, row.available_at) or 0.0) > PUBLISH_LAG_LIMIT_SECONDS:
        return RowState.OVERDUE
    if row.lease_until is not None and row.lease_until > now:
        return RowState.LEASED
    if row.publish_after > now:
        return RowState.BACKOFF
    return RowState.DUE


# --- checks --------------------------------------------------------------------------------


class Verdict(StrEnum):
    OK = "ok"
    FAIL = "fail"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class Check:
    name: str
    value: float | None
    limit: float
    bound: Literal["max", "min"]
    verdict: Verdict


def _check(name: str, value: float | None, limit: float, bound: Literal["max", "min"]) -> Check:
    if value is None:
        return Check(name, None, limit, bound, Verdict.UNKNOWN)
    ok = value <= limit if bound == "max" else value >= limit
    return Check(name, value, limit, bound, Verdict.OK if ok else Verdict.FAIL)


def _broker_checks(broker: BrokerReport) -> list[Check]:
    """DLQ depth and the subscriber of the work queue; unknown while the broker is unreachable.

    A queue that is not declared fails its check: the topology is broken (§5.1).
    """
    dlq, work = (broker.queues.get(name) for name in (QUEUE_DLQ, QUEUE_WORK))
    known = broker.state == "ok"
    return [
        Check("dlq_depth", None, DLQ_DEPTH_LIMIT, "max", Verdict.FAIL)
        if known and dlq is None
        else _check("dlq_depth", None if dlq is None else dlq.messages, DLQ_DEPTH_LIMIT, "max"),
        Check("consumers", None, MIN_CONSUMERS, "min", Verdict.FAIL)
        if known and work is None
        else _check("consumers", None if work is None else work.consumers, MIN_CONSUMERS, "min"),
    ]


def evaluate(summary: DbSummary, broker: BrokerReport) -> tuple[Check, ...]:
    """The thresholds of §5.3 and §7.3; broker checks are left out with ``--no-broker``."""
    checks = [
        _check("stuck_rows", summary.stuck_count, 0, "max"),
        _check("unpublishable_rows", summary.unpublishable_count, 0, "max"),
        _check("publish_lag_seconds", summary.lag_seconds, PUBLISH_LAG_LIMIT_SECONDS, "max"),
        _check("orphaned_payments", summary.orphaned_count, 0, "max"),
    ]
    if broker.state != "skipped":
        checks += _broker_checks(broker)
    return tuple(checks)


def exit_code(checks: Iterable[Check]) -> int:
    """1 when a check failed, else 3 when one could not be made, else 0."""
    verdicts = {check.verdict for check in checks}
    if Verdict.FAIL in verdicts:
        return EXIT_ATTENTION
    if Verdict.UNKNOWN in verdicts:
        return EXIT_UNAVAILABLE
    return EXIT_OK


def payment_exit_code(report: PaymentReport) -> int:
    states = {row_state(row, report.now) for row in report.rows}
    attention = bool(states & ATTENTION_STATES) or bool(missing_tasks(report))
    return EXIT_ATTENTION if attention else EXIT_OK


def payments_exit_code(reports: Sequence[PaymentReport]) -> int:
    """For one ID: 4 when nothing matched, else 1 when any matched payment needs attention."""
    if not reports:
        return EXIT_NOT_FOUND
    return max(payment_exit_code(report) for report in reports)


# --- sources -------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Matches:
    """Payments found for one ID, in ``payment_id`` order; may be empty."""

    reports: tuple[PaymentReport, ...] = ()
    # More than MAX_MATCHES payments matched: only the first MAX_MATCHES are in ``reports``.
    truncated: bool = False


class Database(Protocol):
    async def summary(self, *, stuck_limit: int, window_seconds: int) -> DbSummary: ...

    async def payments(self, ident: UUID) -> Matches:
        """Payments matched by any of their IDs, at most :data:`MAX_MATCHES` of them."""
        ...


class BrokerProbe(Protocol):
    async def queues(self, names: Sequence[str]) -> dict[str, QueueStats | None]:
        """Depth and consumers of each queue; ``None`` for a queue that is not declared."""
        ...


_NOW = text("SELECT now()")
_PAYMENT_COUNTS = text(
    "SELECT status, failure_code, webhook_status, count(*) FROM payments GROUP BY 1, 2, 3"
)
_OUTBOX_COUNTS = text("SELECT kind, attempt, count(*) FROM outbox GROUP BY 1, 2")
_BACKLOG = text(
    """
    SELECT count(*),
           count(*) FILTER (WHERE available_at <= now()),
           count(*) FILTER (WHERE available_at <= now() AND publish_after > now()),
           count(*) FILTER (WHERE lease_until > now()),
           min(available_at) FILTER (WHERE available_at <= now())
      FROM outbox
     WHERE published_at IS NULL AND handled_at IS NULL
    """
)
# The window count is taken before LIMIT: every row carries the total number of stuck rows.
# Dead rows are never handled (§4.2), so only work kinds can be stuck.
_STUCK = text(
    """
    SELECT id, payment_id, kind, attempt, request_id, published_at, count(*) OVER ()
      FROM outbox
     WHERE handled_at IS NULL
       AND kind IN ('payment.process', 'webhook.send')
       AND published_at < now() - make_interval(secs => :stuck_seconds)
     ORDER BY published_at, id
     LIMIT :limit
    """
)
# Rows the Publisher refused as stored; every kind, a dead row is published the same way.
_UNPUBLISHABLE = text(
    """
    SELECT id, payment_id, kind, attempt, request_id, last_publish_error, publish_attempts,
           available_at, count(*) OVER ()
      FROM outbox
     WHERE published_at IS NULL AND handled_at IS NULL
       AND last_publish_error = ANY(:errors)
     ORDER BY available_at, id
     LIMIT :limit
    """
)
_OLD_ROWS = text(
    """
    SELECT count(*) FROM outbox
     WHERE handled_at < now() - make_interval(days => :days)
        OR published_at < now() - make_interval(days => :days)
    """
)
_DELIVERY = text(
    """
    SELECT count(*),
           percentile_cont(0.5) WITHIN GROUP (ORDER BY seconds),
           percentile_cont(0.95) WITHIN GROUP (ORDER BY seconds)
      FROM (SELECT EXTRACT(EPOCH FROM delivered_at - created_at)::float8 AS seconds
              FROM payments
             WHERE delivered_at >= now() - make_interval(secs => :window_seconds)) AS delivered
    """
)
_CONNECTIONS = text(
    """
    SELECT count(*),
           count(*) FILTER (WHERE application_name = :listen_name AND usename = :listen_role)
      FROM pg_stat_activity
     WHERE datname = current_database()
       AND coalesce(backend_type, 'client backend') = 'client backend'
       AND pid <> pg_backend_pid()
    """
)
# A payment written in one transaction with its next task (§4.3) always has an open row of
# that task while it waits; the age filter keeps a just-repaired state out of the count.
_ORPHANED = text(
    """
    SELECT count(*) FILTER (
               WHERE p.status = 'pending'
                 AND NOT EXISTS (SELECT 1 FROM outbox o
                                  WHERE o.payment_id = p.id AND o.kind = 'payment.process'
                                    AND o.handled_at IS NULL)),
           count(*) FILTER (
               WHERE p.webhook_status IN ('scheduled', 'retry')
                 AND NOT EXISTS (SELECT 1 FROM outbox o
                                  WHERE o.payment_id = p.id AND o.kind = 'webhook.send'
                                    AND o.handled_at IS NULL))
      FROM payments p
     WHERE (p.status = 'pending' OR p.webhook_status IN ('scheduled', 'retry'))
       AND p.updated_at < now() - make_interval(secs => :orphaned_seconds)
    """
)
# Lookups by an ID: first the indexed ones (payments.id, payments.event_id, outbox.id), so a
# payment_id, event_id or message_id never scans a table. request_id has no index: only when
# nothing matched is the outbox scanned for it, bounded by the statement timeout. Each query
# takes one row more than is shown, to tell a full list from a cut one.
_FIND_PAYMENTS = text(
    """
    SELECT payment_id FROM (
        SELECT id AS payment_id FROM payments WHERE id = :ident OR event_id = :ident
        UNION
        SELECT payment_id FROM outbox WHERE id = :ident
    ) AS found
    ORDER BY payment_id
    LIMIT :limit
    """
)
_FIND_BY_REQUEST = text(
    """
    SELECT DISTINCT payment_id FROM outbox WHERE request_id = :ident
    ORDER BY payment_id
    LIMIT :limit
    """
)
_PAYMENT = text(
    """
    SELECT id, status, failure_code, process_attempts, created_at, updated_at, processed_at,
           event_id, webhook_status, webhook_attempts, next_attempt_at, delivered_at,
           last_webhook_error
      FROM payments WHERE id = :payment_id
    """
)
_CHAIN = text(
    """
    SELECT id, kind, attempt, request_id, created_at, available_at, publish_after,
           publish_attempts, last_publish_error, published_at, handled_at, lease_until,
           payload->>'reason', payload->>'source_message_id'
      FROM outbox WHERE payment_id = :payment_id
     ORDER BY created_at, id
    """
)


def diag_engine(settings: DiagSettings, password: SecretStr) -> AsyncEngine:
    """Engine for one diagnostic run: no pool, no echo, no SQL parameters in errors.

    The session defaults are read-only and bounded in time; :func:`read_only` additionally
    opens every transaction as ``REPEATABLE READ READ ONLY``.
    """
    return create_async_engine(
        settings.database_url(settings.diag_db_user, password),
        poolclass=NullPool,
        echo=False,
        hide_parameters=True,
        connect_args={
            "timeout": CONNECT_TIMEOUT_SECONDS,
            "server_settings": {
                "application_name": APPLICATION_NAME,
                "default_transaction_read_only": "on",
                "statement_timeout": STATEMENT_TIMEOUT,
                "lock_timeout": STATEMENT_TIMEOUT,
                "idle_in_transaction_session_timeout": "30s",
                "timezone": "UTC",
            },
        },
    )


@asynccontextmanager
async def read_only(engine: AsyncEngine) -> AsyncIterator[AsyncConnection]:
    """One read-only transaction with a single snapshot for every query of a report."""
    async with engine.connect() as connection:
        snapshot = await connection.execution_options(
            isolation_level="REPEATABLE READ", postgresql_readonly=True
        )
        async with snapshot.begin():
            yield snapshot


class PostgresDatabase:
    def __init__(self, engine: AsyncEngine, *, worker_role: str = "payments_worker") -> None:
        """``worker_role``: the role of the Publisher's ``LISTEN`` session (see Connections)."""
        self.engine = engine
        self.worker_role = worker_role

    async def summary(self, *, stuck_limit: int, window_seconds: int) -> DbSummary:
        stuck = {"stuck_seconds": float(STUCK_AFTER_SECONDS), "limit": stuck_limit}
        async with read_only(self.engine) as db:
            now = (await db.execute(_NOW)).scalar_one()
            payments = count_payments(
                (row[0], row[1], row[2], row[3]) for row in await db.execute(_PAYMENT_COUNTS)
            )
            outbox = count_outbox(
                (row[0], row[1], row[2]) for row in await db.execute(_OUTBOX_COUNTS)
            )
            depth, due, backing_off, leased, oldest_due = (await db.execute(_BACKLOG)).one()
            found = (await db.execute(_STUCK, stuck)).all()
            stuck_rows = tuple(
                StuckRow(row[0], row[1], safe_token(row[2]), row[3], row[4], row[5])
                for row in found
            )
            refused = (
                await db.execute(
                    _UNPUBLISHABLE, {"errors": list(UNPUBLISHABLE_ERRORS), "limit": stuck_limit}
                )
            ).all()
            old_rows = (await db.execute(_OLD_ROWS, {"days": OLD_ROWS_AFTER_DAYS})).scalar_one()
            delivered, p50, p95 = (
                await db.execute(_DELIVERY, {"window_seconds": float(window_seconds)})
            ).one()
            listen = {"listen_name": LISTEN_APPLICATION_NAME, "listen_role": self.worker_role}
            total, listening = (await db.execute(_CONNECTIONS, listen)).one()
            process, send = (
                await db.execute(_ORPHANED, {"orphaned_seconds": float(ORPHANED_AFTER_SECONDS)})
            ).one()
        return DbSummary(
            now=now,
            payments=payments,
            outbox=outbox,
            backlog=Backlog(depth, due, backing_off, leased, oldest_due),
            stuck_count=found[0][6] if found else 0,
            oldest_stuck_at=found[0][5] if found else None,
            stuck_rows=stuck_rows,
            old_rows=old_rows,
            delivery=Delivery(window_seconds, delivered, p50, p95),
            connections=Connections(total, listening),
            orphaned={TaskKind.PAYMENT_PROCESS.value: process, TaskKind.WEBHOOK_SEND.value: send},
            unpublishable_count=refused[0][8] if refused else 0,
            unpublishable_rows=tuple(
                UnpublishableRow(
                    message_id=row[0],
                    payment_id=row[1],
                    kind=safe_token(row[2]),
                    attempt=row[3],
                    request_id=row[4],
                    error=safe_token(row[5]),
                    publish_attempts=row[6],
                    available_at=row[7],
                )
                for row in refused
            ),
        )

    async def payments(self, ident: UUID) -> Matches:
        params = {"ident": ident, "limit": MAX_MATCHES + 1}
        async with read_only(self.engine) as db:
            now = (await db.execute(_NOW)).scalar_one()
            found = (await db.execute(_FIND_PAYMENTS, params)).scalars().all()
            if not found:
                found = (await db.execute(_FIND_BY_REQUEST, params)).scalars().all()
            reports = []
            for payment_id in found[:MAX_MATCHES]:
                info = (await db.execute(_PAYMENT, {"payment_id": payment_id})).one()
                chain = (await db.execute(_CHAIN, {"payment_id": payment_id})).all()
                reports.append(_report(now, info, chain))
        return Matches(tuple(reports), truncated=len(found) > MAX_MATCHES)


def _report(now: datetime, info: Any, chain: Sequence[Any]) -> PaymentReport:
    """Rows of ``_PAYMENT`` and ``_CHAIN`` as a report; free text is reduced to safe codes."""
    return PaymentReport(
        now=now,
        payment=PaymentInfo(
            payment_id=info[0],
            status=safe_token(info[1]),
            failure_code=_optional_token(info[2]),
            process_attempts=info[3],
            created_at=info[4],
            updated_at=info[5],
            processed_at=info[6],
            event_id=info[7],
            webhook_status=safe_token(info[8]),
            webhook_attempts=info[9],
            next_attempt_at=info[10],
            delivered_at=info[11],
            last_webhook_error=_optional_token(info[12]),
        ),
        rows=tuple(
            OutboxRow(
                message_id=row[0],
                kind=safe_token(row[1]),
                attempt=row[2],
                request_id=row[3],
                created_at=row[4],
                available_at=row[5],
                publish_after=row[6],
                publish_attempts=row[7],
                last_publish_error=_optional_token(row[8]),
                published_at=row[9],
                handled_at=row[10],
                lease_until=row[11],
                reason=_optional_token(row[12]),
                source_message_id=optional_uuid(row[13]),
            )
            for row in chain
        ),
    )


class AmqpProbe:
    """Queue depths through passive declarations: nothing is created or changed."""

    def __init__(
        self,
        settings: DiagSettings,
        password: SecretStr,
        *,
        timeout: float = CONNECT_TIMEOUT_SECONDS,
    ) -> None:
        self.settings = settings
        self.password = password
        self.timeout = timeout

    async def queues(self, names: Sequence[str]) -> dict[str, QueueStats | None]:
        import aio_pika
        from aio_pika.exceptions import ChannelNotFoundEntity

        # Keyword arguments, not a URL: aio-pika ignores login/password given next to a URL.
        connection = await aio_pika.connect(
            host=self.settings.amqp_host,
            port=self.settings.amqp_port,
            login=self.settings.amqp_user,
            password=self.password.get_secret_value(),
            virtualhost=self.settings.amqp_vhost,
            timeout=self.timeout,
            client_properties={"connection_name": APPLICATION_NAME},
        )
        result: dict[str, QueueStats | None] = {}
        try:
            for name in names:
                # A failed passive declaration closes its channel: one channel per queue.
                channel = await connection.channel(publisher_confirms=False)
                try:
                    queue = await channel.declare_queue(name, passive=True, timeout=self.timeout)
                except ChannelNotFoundEntity:
                    result[name] = None  # the broker has closed this channel
                    continue
                declared = queue.declaration_result
                result[name] = QueueStats(
                    int(declared.message_count or 0), int(declared.consumer_count or 0)
                )
                await channel.close()
        finally:  # also closes a channel left open by an error
            await connection.close()
        return result


def db_error(exc: BaseException) -> SourceUnavailable:
    """Class name and SQLSTATE only: messages of driver errors may carry SQL or parameters."""
    origin = exc.orig if isinstance(exc, DBAPIError) and exc.orig is not None else exc
    error = type(origin).__name__
    code = getattr(origin, "sqlstate", None) or getattr(origin, "pgcode", None)
    detail = ""
    if isinstance(code, str) and _SQLSTATE.fullmatch(code):
        detail = f"{error} (SQLSTATE {code})"
    return SourceUnavailable("database", error, detail)


async def _guard_db[T](call: Awaitable[T]) -> T:
    # Errors raised while connecting (authentication, unknown database) come from asyncpg
    # unwrapped; errors of statements come wrapped by SQLAlchemy.
    try:
        return await call
    except (SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
        raise db_error(exc) from None


async def probe_broker(probe: BrokerProbe | None) -> BrokerReport:
    """Queue depths, or ``unavailable`` with the error class name for any failure.

    The database summary is already in hand at this point: whatever the broker client raises
    (aio-pika and aiormq raise more than ``AMQPError``), the report is still printed, and
    neither a traceback nor an exception message (host, user, vhost) reaches the output.
    """
    if probe is None:
        return BrokerReport("skipped")
    try:
        async with asyncio.timeout(RUN_TIMEOUT_SECONDS):
            queues = await probe.queues(QUEUES)
    except Exception as exc:  # noqa: BLE001 - reported by class name, see the docstring
        return BrokerReport("unavailable", error=type(exc).__name__)
    return BrokerReport("ok", queues=queues)


# --- rendering -----------------------------------------------------------------------------


def _number(value: float | None, digits: int = 1) -> str:
    if value is None:
        return "-"
    if isinstance(value, int) or float(value).is_integer():
        return str(int(value))
    return f"{value:.{digits}f}"


def _ms(seconds: float | None) -> float | None:
    return None if seconds is None else round(seconds * 1000, 1)


def _seconds(value: float | None) -> float | None:
    return None if value is None else round(value, 3)


def _counts(values: Mapping[str, int]) -> str:
    return " · ".join(f"{key} {count}" for key, count in values.items())


def _broker_json(broker: BrokerReport) -> dict[str, Any]:
    queues = {
        name: None if stats is None else {"messages": stats.messages, "consumers": stats.consumers}
        for name, stats in broker.queues.items()
    }
    return {"state": broker.state, "error": broker.error, "queues": queues}


def _checks_json(checks: Iterable[Check]) -> list[dict[str, Any]]:
    return [
        {
            "name": check.name,
            "value": check.value,
            "limit": check.limit,
            "bound": check.bound,
            "verdict": check.verdict.value,
        }
        for check in checks
    ]


def summary_json(summary: DbSummary, broker: BrokerReport, checks: Sequence[Check]) -> str:
    dlq = broker.queues.get(QUEUE_DLQ)
    document: dict[str, Any] = {
        "generated_at": format_timestamp(summary.now),
        "exit_code": exit_code(checks),
        "payments": {
            "total": summary.payments.total,
            "by_status": summary.payments.by_status,
            "by_failure_code": summary.payments.by_failure_code,
            "by_webhook_status": summary.payments.by_webhook_status,
        },
        "outbox": {
            "total": summary.outbox.total,
            "by_kind": summary.outbox.by_kind,
            "retries": summary.outbox.retries,
            "dead_rows": summary.outbox.dead_rows,
            "backlog": {
                "depth": summary.backlog.depth,
                "due": summary.backlog.due,
                "backing_off": summary.backlog.backing_off,
                "leased": summary.backlog.leased,
                "oldest_due_at": format_optional(summary.backlog.oldest_due_at),
                "lag_seconds": _seconds(summary.lag_seconds),
            },
            "stuck": summary.stuck_count,
            "oldest_stuck_age_seconds": _seconds(age_seconds(summary.now, summary.oldest_stuck_at)),
            "unpublishable": summary.unpublishable_count,
            "old_rows": summary.old_rows,
        },
        "orphaned": summary.orphaned,
        "delivery": {
            "window_seconds": summary.delivery.window_seconds,
            "count": summary.delivery.count,
            "p50_ms": _ms(summary.delivery.p50_seconds),
            "p95_ms": _ms(summary.delivery.p95_seconds),
        },
        "connections": {
            "total": summary.connections.total,
            "listening": summary.connections.listening,
        },
        "broker": _broker_json(broker),
        "dlq_depth": None if dlq is None else dlq.messages,
        "checks": _checks_json(checks),
        "stuck_rows": [
            {
                "message_id": str(row.message_id),
                "payment_id": str(row.payment_id),
                "kind": row.kind,
                "attempt": row.attempt,
                "request_id": str(row.request_id),
                "published_at": format_timestamp(row.published_at),
                "age_seconds": _seconds(age_seconds(summary.now, row.published_at)),
            }
            for row in summary.stuck_rows
        ],
        "unpublishable_rows": [
            {
                "message_id": str(row.message_id),
                "payment_id": str(row.payment_id),
                "kind": row.kind,
                "attempt": row.attempt,
                "request_id": str(row.request_id),
                "last_publish_error": row.error,
                "publish_attempts": row.publish_attempts,
                "available_at": format_timestamp(row.available_at),
            }
            for row in summary.unpublishable_rows
        ],
    }
    return json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False)


def _broker_lines(broker: BrokerReport) -> list[str]:
    if broker.state == "skipped":
        return ["broker              skipped (--no-broker)"]
    if broker.state == "unavailable":
        return [f"broker              unavailable ({broker.error})"]
    parts = []
    for name, stats in broker.queues.items():
        if stats is None:
            parts.append(f"{name} not declared")
        else:
            parts.append(f"{name} {stats.messages} msg / {stats.consumers} consumers")
    return ["broker              " + " · ".join(parts)]


def _check_line(check: Check) -> str:
    verdict = {Verdict.OK: "ok", Verdict.FAIL: "FAIL", Verdict.UNKNOWN: "??"}[check.verdict]
    limit = ("<= " if check.bound == "max" else ">= ") + _number(check.limit)
    return f"  {verdict:<4}  {check.name:<20} {_number(check.value):>10}  {limit}"


def summary_table(summary: DbSummary, broker: BrokerReport, checks: Sequence[Check]) -> str:
    payments, outbox, backlog, delivery = (
        summary.payments,
        summary.outbox,
        summary.backlog,
        summary.delivery,
    )
    window = f"{delivery.window_seconds // 60} min"
    lines = [
        f"diag summary at {format_timestamp(summary.now)}",
        "",
        f"payments            total {payments.total}",
        f"  status            {_counts(payments.by_status)}",
        f"  failure_code      {_counts(payments.by_failure_code)}",
        f"  webhook           {_counts(payments.by_webhook_status)}",
        f"outbox              rows {outbox.total}",
        f"  by kind           {_counts(outbox.by_kind)}",
        f"  retries           {_counts(outbox.retries)}",
        f"  backlog           unpublished {backlog.depth} · due {backlog.due} · "
        f"backing off {backlog.backing_off} · leased {backlog.leased} · "
        f"lag {_number(summary.lag_seconds)} s",
        f"  stuck > 10 min    {summary.stuck_count}"
        + (
            f" · oldest {_number(age_seconds(summary.now, summary.oldest_stuck_at))} s"
            if summary.oldest_stuck_at is not None
            else ""
        ),
        f"  unpublishable     {summary.unpublishable_count}",
        f"  older than 30 d   {summary.old_rows}",
        f"orphaned payments   {summary.orphaned_count} · "
        f"no open task of {_counts(summary.orphaned)}",
        f"delivery ({window})  count {delivery.count} · "
        f"p50 {_number(_ms(delivery.p50_seconds), 0)} ms · "
        f"p95 {_number(_ms(delivery.p95_seconds), 0)} ms",
        f"connections         visible {summary.connections.total} · "
        f"listening {summary.connections.listening}",
        *_broker_lines(broker),
        "",
        "checks",
        *(_check_line(check) for check in checks),
    ]
    if summary.stuck_rows:
        lines += ["", f"stuck rows (oldest first, {len(summary.stuck_rows)} shown)"]
        lines += [
            f"  {row.message_id}  payment {row.payment_id}  {row.kind} #{row.attempt}  "
            f"published {format_timestamp(row.published_at)}  "
            f"age {_number(age_seconds(summary.now, row.published_at))} s"
            for row in summary.stuck_rows
        ]
    if summary.unpublishable_rows:
        shown = len(summary.unpublishable_rows)
        lines += ["", f"unpublishable rows (oldest first, {shown} shown)"]
        lines += [
            f"  {row.message_id}  payment {row.payment_id}  {row.kind} #{row.attempt}  "
            f"last error {row.error}  publish attempts {row.publish_attempts}"
            for row in summary.unpublishable_rows
        ]
    return "\n".join(lines)


def _row_json(row: OutboxRow, now: datetime) -> dict[str, Any]:
    return {
        "message_id": str(row.message_id),
        "kind": row.kind,
        "attempt": row.attempt,
        "state": row_state(row, now).value,
        "request_id": str(row.request_id),
        "created_at": format_timestamp(row.created_at),
        "available_at": format_timestamp(row.available_at),
        "publish_after": format_timestamp(row.publish_after),
        "publish_attempts": row.publish_attempts,
        "last_publish_error": row.last_publish_error,
        "published_at": format_optional(row.published_at),
        "handled_at": format_optional(row.handled_at),
        "lease_until": format_optional(row.lease_until),
        "reason": row.reason,
        "source_message_id": None if row.source_message_id is None else str(row.source_message_id),
    }


def _payment_json(info: PaymentInfo) -> dict[str, Any]:
    return {
        "payment_id": str(info.payment_id),
        "status": info.status,
        "failure_code": info.failure_code,
        "process_attempts": info.process_attempts,
        "created_at": format_timestamp(info.created_at),
        "updated_at": format_timestamp(info.updated_at),
        "processed_at": format_optional(info.processed_at),
        "event_id": None if info.event_id is None else str(info.event_id),
        "webhook": {
            "status": info.webhook_status,
            "attempts": info.webhook_attempts,
            "next_attempt_at": format_optional(info.next_attempt_at),
            "delivered_at": format_optional(info.delivered_at),
            "last_error": info.last_webhook_error,
        },
    }


def payments_json(reports: Sequence[PaymentReport], *, truncated: bool = False) -> str:
    """Every payment matched by one ID, usually exactly one; ``truncated``: more matched."""
    document = {
        "generated_at": format_timestamp(reports[0].now),
        "exit_code": payments_exit_code(reports),
        "matches": len(reports),
        "truncated": truncated,
        "payments": [
            {
                "payment": _payment_json(report.payment),
                "missing_tasks": list(missing_tasks(report)),
                "outbox": [_row_json(row, report.now) for row in report.rows],
            }
            for report in reports
        ],
    }
    return json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False)


def _when(value: datetime | None) -> str:
    return "-" if value is None else format_timestamp(value)


def payment_table(report: PaymentReport) -> str:
    info = report.payment
    lines = [
        f"payment {info.payment_id} at {format_timestamp(report.now)}",
        f"  status            {info.status}"
        + (f" ({info.failure_code})" if info.failure_code else "")
        + f" · process attempts {info.process_attempts}",
        f"  created           {_when(info.created_at)} · updated {_when(info.updated_at)}",
        f"  processed         {_when(info.processed_at)} · event {info.event_id or '-'}",
        f"  webhook           {info.webhook_status} · attempts {info.webhook_attempts} · "
        f"next {_when(info.next_attempt_at)} · delivered {_when(info.delivered_at)}"
        + (f" · last error {info.last_webhook_error}" if info.last_webhook_error else ""),
    ]
    missing = missing_tasks(report)
    if missing:
        lines.append(f"  ORPHANED          no open {', '.join(missing)} row")
    lines += ["", f"outbox chain ({len(report.rows)} rows)"]
    for row in report.rows:
        lines.append(
            f"  {row.message_id}  {row.kind} #{row.attempt}  {row_state(row, report.now).value}"
        )
        details = [
            f"request {row.request_id}",
            f"available {_when(row.available_at)}",
            f"publish attempts {row.publish_attempts}",
        ]
        if row.last_publish_error:
            details.append(f"last error {row.last_publish_error}")
        if row.published_at is not None:
            details.append(f"published {_when(row.published_at)}")
        if row.handled_at is not None:
            details.append(f"handled {_when(row.handled_at)}")
        if row.reason is not None:
            details.append(f"reason {row.reason}")
        if row.source_message_id is not None:
            details.append(f"source {row.source_message_id}")
        lines.append("      " + " · ".join(details))
    return "\n".join(lines)


def payments_table(reports: Sequence[PaymentReport], *, truncated: bool = False) -> str:
    tables = [payment_table(report) for report in reports]
    shown = len(reports)
    if truncated:
        tables.insert(0, f"the ID matches more than {shown} payments: only the first {shown} shown")
    elif len(reports) > 1:
        tables.insert(0, f"the ID matches {len(reports)} payments")
    return "\n\n".join(tables)


type _Emit = Callable[..., None]


def _emit(method: _Emit, action: str, **fields: Any) -> None:
    """Log with the fields that have a value: an absent value is left out, not ``[invalid]``."""
    method(action, **{key: value for key, value in fields.items() if value is not None})


def log_summary(
    log: Logger, summary: DbSummary, broker: BrokerReport, checks: Sequence[Check]
) -> None:
    """The periodic summary of §7.3 as JSON log records with allowlisted fields only."""
    payments, outbox = summary.payments, summary.outbox
    log.info("diag.payments", count=payments.total, by_status=payments.by_status)
    log.info(
        "diag.payments.failure_code",
        count=sum(payments.by_failure_code.values()),
        by_status=payments.by_failure_code,
    )
    log.info("diag.payments.webhook", count=payments.total, by_status=payments.by_webhook_status)
    log.info("diag.outbox.kind", count=outbox.total, by_kind=outbox.by_kind)
    log.info("diag.outbox.retries", count=sum(outbox.retries.values()), by_kind=outbox.retries)
    _emit(
        log.info,
        "diag.outbox",
        depth=summary.backlog.depth,
        lag_seconds=_seconds(summary.lag_seconds),
        stuck=summary.stuck_count,
        old_rows=summary.old_rows,
        oldest_age_seconds=_seconds(age_seconds(summary.now, summary.oldest_stuck_at)),
    )
    for row in summary.stuck_rows:
        log.warning(
            "diag.outbox.stuck",
            message_id=row.message_id,
            payment_id=row.payment_id,
            kind=row.kind,
            attempt=row.attempt,
            request_id=row.request_id,
            oldest_age_seconds=_seconds(age_seconds(summary.now, row.published_at)),
        )
    for refused in summary.unpublishable_rows:
        log.warning(
            "diag.outbox.unpublishable",
            message_id=refused.message_id,
            payment_id=refused.payment_id,
            kind=refused.kind,
            attempt=refused.attempt,
            request_id=refused.request_id,
            error_code=refused.error,
            publish_attempts=refused.publish_attempts,
        )
    _emit(
        log.info,
        "diag.delivery",
        count=summary.delivery.count,
        p50_ms=_ms(summary.delivery.p50_seconds),
        p95_ms=_ms(summary.delivery.p95_seconds),
    )
    (log.warning if summary.orphaned_count else log.info)(
        "diag.payments.orphaned", count=summary.orphaned_count, by_kind=summary.orphaned
    )
    log.info("diag.connections", count=summary.connections.total)
    log.info(
        "diag.connections.listen",
        count=summary.connections.listening,
        state="listening" if summary.connections.listening else "no_listener",
    )
    for name, stats in broker.queues.items():
        if stats is None:
            log.warning("diag.broker.queue", component=name, state="missing")
        else:
            log.info(
                "diag.broker.queue",
                component=name,
                state="ok",
                depth=stats.messages,
                count=stats.consumers,
            )
    if broker.state != "ok":
        _emit(log.info, "diag.broker", state=broker.state, error_code=broker.error)
    for check in checks:
        if check.verdict is not Verdict.OK:
            log.warning("diag.check", reason=check.name, state=check.verdict.value)
    dlq = broker.queues.get(QUEUE_DLQ)
    code = exit_code(checks)
    _emit(
        log.info if code == EXIT_OK else log.warning,
        "diag.summary",
        state={EXIT_OK: "ok", EXIT_ATTENTION: "attention"}.get(code, "incomplete"),
        exit_code=code,
        stuck=summary.stuck_count,
        lag_seconds=_seconds(summary.lag_seconds),
        old_rows=summary.old_rows,
        dlq_depth=None if dlq is None else dlq.messages,
    )


def log_payments(log: Logger, reports: Sequence[PaymentReport], *, truncated: bool = False) -> None:
    for report in reports:
        log_payment(log, report)
    if truncated:
        log.warning("diag.payments.truncated", count=len(reports), state="truncated")
    code = payments_exit_code(reports)
    (log.info if code == EXIT_OK else log.warning)(
        "diag.summary", count=len(reports), exit_code=code
    )


def log_payment(log: Logger, report: PaymentReport) -> None:
    info = report.payment
    for kind in missing_tasks(report):
        log.warning("diag.payment.orphaned", payment_id=info.payment_id, kind=kind)
    _emit(
        log.info,
        "diag.payment",
        payment_id=info.payment_id,
        event_id=info.event_id,
        status=info.status,
        reason=info.failure_code,
        webhook_status=info.webhook_status,
        attempt=info.process_attempts,
    )
    for row in report.rows:
        state = row_state(row, report.now)
        _emit(
            log.warning if state in ATTENTION_STATES else log.info,
            "diag.outbox.row",
            payment_id=info.payment_id,
            message_id=row.message_id,
            request_id=row.request_id,
            kind=row.kind,
            attempt=row.attempt,
            state=state.value,
            publish_attempts=row.publish_attempts,
            error_code=row.last_publish_error,
            reason=row.reason,
        )


# --- CLI -----------------------------------------------------------------------------------

type Output = Literal["table", "json", "log"]


@dataclass(frozen=True, slots=True)
class Options:
    output: Output
    payment: UUID | None
    broker: bool
    limit: int
    window_minutes: int


def _bounded(maximum: int) -> Any:
    def parse(value: str) -> int:
        try:
            number = int(value)
        except ValueError:
            raise argparse.ArgumentTypeError(f"not an integer: {value!r}") from None
        if not 1 <= number <= maximum:
            raise argparse.ArgumentTypeError(f"must be in [1, {maximum}], got {value!r}")
        return number

    return parse


def _uuid(value: str) -> UUID:
    try:
        return UUID(value)
    except ValueError:
        raise argparse.ArgumentTypeError("not a UUID") from None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m payments.tools.diag",
        description="Read-only diagnostics: payments by status, outbox backlog, stuck rows, "
        "old rows, delivery time, LISTEN connections, queue depths; or one payment with its "
        "outbox chain. Exit codes: 0 ok, 1 attention, 2 usage, 3 source unavailable, "
        "4 payment not found.",
    )
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--json", action="store_true", help="print one JSON document")
    output.add_argument("--log", action="store_true", help="emit JSON log records (§7.3)")
    parser.add_argument(
        "--payment",
        type=_uuid,
        metavar="ID",
        help="show the payment and its outbox chain; accepts a payment_id, message_id, "
        f"event_id or request_id (at most {MAX_MATCHES} payments for one ID)",
    )
    parser.add_argument(
        "--no-broker",
        action="store_true",
        help="do not connect to RabbitMQ (no queue depths, no broker checks)",
    )
    parser.add_argument(
        "--limit",
        type=_bounded(MAX_LIMIT),
        default=DEFAULT_LIMIT,
        help=f"stuck rows to list (default {DEFAULT_LIMIT}, at most {MAX_LIMIT})",
    )
    parser.add_argument(
        "--window-minutes",
        type=_bounded(MAX_WINDOW_MINUTES),
        default=DEFAULT_WINDOW_MINUTES,
        help=f"delivery time window in minutes (default {DEFAULT_WINDOW_MINUTES})",
    )
    return parser


def parse_options(argv: Sequence[str] | None) -> Options:
    args = _parser().parse_args(argv)
    output: Output = "json" if args.json else "log" if args.log else "table"
    return Options(
        output=output,
        payment=args.payment,
        broker=not args.no_broker and args.payment is None,
        limit=args.limit,
        window_minutes=args.window_minutes,
    )


def settings_error(exc: ConfigError | ValidationError) -> SourceUnavailable:
    """The message of a ``ConfigError`` (secret-free by contract) or the invalid field names."""
    if isinstance(exc, ConfigError):
        return SourceUnavailable("configuration", "ConfigError", str(exc))
    # Input values are hidden in the settings model; the field names are enough.
    fields = sorted({".".join(str(part) for part in error["loc"]) for error in exc.errors()})
    return SourceUnavailable("configuration", "ValidationError", f"invalid {', '.join(fields)}")


@dataclass(slots=True)
class _Sources:
    database: Database
    broker: BrokerProbe | None
    engine: AsyncEngine | None = None


def _sources(options: Options, database: Database | None, broker: BrokerProbe | None) -> _Sources:
    """Real sources from :class:`DiagSettings` unless injected; secrets are read only if used."""
    settings: DiagSettings | None = None

    def loaded() -> DiagSettings:
        nonlocal settings
        if settings is None:
            settings = DiagSettings()
        return settings

    try:
        engine = None
        if database is None:
            engine = diag_engine(loaded(), loaded().load_db_password())
            database = PostgresDatabase(engine, worker_role=loaded().worker_db_user)
        probe: BrokerProbe | None = None
        if options.broker:
            probe = (
                broker if broker is not None else AmqpProbe(loaded(), loaded().load_amqp_password())
            )
    except (ConfigError, ValidationError) as exc:
        raise settings_error(exc) from None
    return _Sources(database, probe, engine)


async def _run(options: Options, sources: _Sources, out: TextIO) -> int:
    log = get_logger("payments.diag")
    if options.payment is not None:
        async with asyncio.timeout(RUN_TIMEOUT_SECONDS):
            matches = await _guard_db(sources.database.payments(options.payment))
        reports, truncated = matches.reports, matches.truncated
        if not reports:
            print(
                f"diag: no payment, outbox row, event or request with ID {options.payment}",
                file=out,
            )
        elif options.output == "log":
            log_payments(log, reports, truncated=truncated)
        elif options.output == "json":
            print(payments_json(reports, truncated=truncated), file=out)
        else:
            print(payments_table(reports, truncated=truncated), file=out)
        return payments_exit_code(reports)

    async with asyncio.timeout(RUN_TIMEOUT_SECONDS):
        summary = await _guard_db(
            sources.database.summary(
                stuck_limit=options.limit, window_seconds=options.window_minutes * 60
            )
        )
    broker = await probe_broker(sources.broker)
    checks = evaluate(summary, broker)
    if options.output == "log":
        log_summary(log, summary, broker, checks)
    elif options.output == "json":
        print(summary_json(summary, broker, checks), file=out)
    else:
        print(summary_table(summary, broker, checks), file=out)
    return exit_code(checks)


async def _main(options: Options, sources: _Sources, out: TextIO) -> int:
    try:
        return await _run(options, sources, out)
    finally:
        if sources.engine is not None:
            await sources.engine.dispose()


def main(
    argv: Sequence[str] | None = None,
    *,
    database: Database | None = None,
    broker: BrokerProbe | None = None,
    out: TextIO | None = None,
    err: TextIO | None = None,
) -> int:
    """CLI entry point; see the module docstring for the exit codes.

    ``database`` and ``broker`` replace the real sources in tests and have no CLI options.
    """
    options = parse_options(argv)
    out = out if out is not None else sys.stdout
    err = err if err is not None else sys.stderr
    if options.output == "log":
        configure_logging("diag")
    try:
        sources = _sources(options, database, broker)
        return asyncio.run(_main(options, sources, out))
    except SourceUnavailable as exc:
        failure = exc
    except TimeoutError:
        failure = SourceUnavailable(
            "database", "TimeoutError", f"no answer within {RUN_TIMEOUT_SECONDS:g} s"
        )
    print(f"diag: cannot read {failure}", file=err)
    if options.output == "log":
        get_logger("payments.diag").error(
            "diag.unavailable",
            component=failure.source,
            error_code=failure.error,
            exit_code=EXIT_UNAVAILABLE,
        )
    return EXIT_UNAVAILABLE


if __name__ == "__main__":
    raise SystemExit(main())
