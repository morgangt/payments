"""Outbox leases of the Publisher (spec §4.2, §5.3 steps 1–5, §6.4).

Every operation is one short transaction on its own pooled connection; nothing here waits for
the broker while a transaction is open. The Publisher touches only ``outbox``, never
``payments`` (lock order of §6.1).

* :meth:`OutboxStore.claim_next` — the oldest due row (``publish_after, available_at, id``)
  that is neither published nor handled and whose lease is free or expired, taken with
  ``FOR UPDATE SKIP LOCKED``: a new UUIDv7 lease token, ``lease_until = now() + lease`` and
  ``publish_attempts + 1`` in the same statement. Concurrent Publishers never wait for each
  other and never hold the same row.
* :meth:`OutboxStore.mark_published`, :meth:`OutboxStore.record_failure`,
  :meth:`OutboxStore.release`, :meth:`OutboxStore.extend_lease` — every closing UPDATE matches
  ``id`` *and* ``lease_token``. A holder whose lease expired and was taken over changes
  nothing: 0 rows is not an error, only a log entry.

Transport failures are retried without a limit (§5.3 step 6); they move ``publish_after`` by
``min(60, 2^min(n−1, 6))`` s plus 0–250 ms of jitter and never touch the business ``attempt``.
All timestamps come from PostgreSQL ``now()``. Lock and statement timeouts are set on the
worker role (§2.2), not here. A database failure surfaces as :class:`OutboxStorageError`
carrying only a safe code: no SQL, parameters or server message.
"""

from __future__ import annotations

import secrets
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final
from uuid import UUID

import asyncpg
import sqlalchemy as sa
from pydantic import ValidationError
from sqlalchemy import exc as sa_exc
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from payments.application.ports import StorageUnavailable
from payments.db.repo import SERVER_FAULTS, transient_state
from payments.domain.constants import (
    PUBLISH_BACKOFF_JITTER_MS,
    PUBLISH_DELAY_WARNING_SECONDS,
    TaskKind,
)
from payments.domain.messages import AnyEnvelope, build_envelope
from payments.domain.retry import publish_backoff_seconds
from payments.observability import Logger, get_logger

type JitterMs = Callable[[], int]

log = get_logger("payments.db.outbox")

OUTBOX: Final = sa.table(
    "outbox",
    sa.column("id", postgresql.UUID(as_uuid=True)),
    sa.column("payment_id", postgresql.UUID(as_uuid=True)),
    sa.column("kind", sa.Text()),
    sa.column("attempt", sa.SmallInteger()),
    sa.column("payload", postgresql.JSONB()),
    sa.column("request_id", postgresql.UUID(as_uuid=True)),
    sa.column("available_at", sa.TIMESTAMP(timezone=True)),
    sa.column("lease_token", postgresql.UUID(as_uuid=True)),
    sa.column("lease_until", sa.TIMESTAMP(timezone=True)),
    sa.column("publish_attempts", sa.Integer()),
    sa.column("publish_after", sa.TIMESTAMP(timezone=True)),
    sa.column("last_publish_error", sa.String(64)),
    sa.column("published_at", sa.TIMESTAMP(timezone=True)),
    sa.column("handled_at", sa.TIMESTAMP(timezone=True)),
)
_C = OUTBOX.c
_NOW: Final = sa.func.now()


class StorageErrorCode(StrEnum):
    """Safe classification of a database failure; the only thing an error carries.

    A log category only: the Publisher backs off on every one of them alike, and logs
    :attr:`SERVER_FAULT` at ERROR, the others at WARNING. Which SQLSTATEs are transient comes
    from the shared list of :func:`payments.db.repo.transient_state`.
    """

    CONNECTION = "db_connection"
    POOL_TIMEOUT = "db_pool_timeout"
    LOCK_TIMEOUT = "db_lock_timeout"
    STATEMENT_TIMEOUT = "db_statement_timeout"
    RESOURCES = "db_resources"
    AUTH = "db_auth"
    # 58000, 58030: a fault of the server itself (payments.db.repo.SERVER_FAULTS).
    SERVER_FAULT = "db_server_fault"
    # 40003: the server cannot tell whether the statement (a COMMIT) took effect.
    COMPLETION_UNKNOWN = "db_completion_unknown"
    TRANSIENT = "db_transient"  # any other transient SQLSTATE: rollback, deadlock, failover...
    INTEGRITY = "db_integrity"
    ERROR = "db_error"


class OutboxStorageError(StorageUnavailable):
    """The outbox operation did not complete; nothing about it is known beyond ``code``."""

    def __init__(self, code: StorageErrorCode) -> None:
        super().__init__(code.value)
        self.code = code


class PublishFailure(StrEnum):
    """Safe ``last_publish_error`` codes (``varchar(64)``) of a failed publication."""

    NACK = "publish_nack"
    RETURNED = "publish_returned"
    NO_EXCHANGE = "publish_no_exchange"
    ACCESS_REFUSED = "publish_access_refused"
    TIMEOUT = "publish_timeout"
    UNCONFIRMED = "publish_unconfirmed"
    BROKER_UNAVAILABLE = "broker_unavailable"
    UNROUTABLE_KIND = "unroutable_kind"
    INVALID_TASK = "invalid_task"


class InvalidTask(Exception):
    """A stored row whose payload does not match its columns or the envelope schema."""


class CorruptTask(Exception):
    """A claimed row could not be published as stored; it was released with a backoff."""

    def __init__(self, outbox_id: UUID) -> None:
        super().__init__("outbox row does not match its envelope")
        self.outbox_id = outbox_id


@dataclass(frozen=True, slots=True)
class Lease:
    """Proof of ownership for the closing UPDATEs: ``id`` and the token must both match."""

    outbox_id: UUID
    token: UUID
    publish_attempts: int


@dataclass(frozen=True, slots=True)
class ClaimedTask:
    """A leased row, verified against its envelope and ready to be published as is."""

    lease: Lease
    payment_id: UUID
    kind: TaskKind
    attempt: int
    request_id: UUID
    envelope: AnyEnvelope
    overdue_seconds: float

    @property
    def outbox_id(self) -> UUID:
        return self.lease.outbox_id

    @property
    def body(self) -> bytes:
        """Canonical JSON of the stored envelope: the same bytes on every retry."""
        return self.envelope.to_bytes()

    @property
    def delayed(self) -> bool:
        """Due for more than a minute: the Publisher warns about it (§5.3 step 6)."""
        return self.overdue_seconds > PUBLISH_DELAY_WARNING_SECONDS


@dataclass(frozen=True, slots=True)
class Backlog:
    """Due, unpublished and unhandled rows: count and age of the oldest one (§7.3)."""

    count: int
    oldest_age_seconds: float


def default_jitter_ms() -> int:
    return secrets.randbelow(PUBLISH_BACKOFF_JITTER_MS + 1)


def _same_json(left: object, right: object) -> bool:
    """Equality that also compares types: ``True``, ``1`` and ``1.0`` are different here."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_same_json(v, right[k]) for k, v in left.items())
    return left == right


def verify_task(
    *, outbox_id: UUID, payment_id: UUID, kind: str, attempt: int, payload: object
) -> AnyEnvelope:
    """Rebuild the envelope from ``payload`` and check it against the row (spec §4.2).

    The payload must be exactly the validated envelope (no extra keys, JSON types as stored),
    with the same ids, kind and attempt as the columns; the schema itself bounds the size well
    under 4 KiB. Raises :class:`InvalidTask`.
    """
    if not isinstance(payload, Mapping):
        raise InvalidTask("payload is not an object")
    try:
        task_kind = TaskKind(kind)
        envelope = build_envelope(
            kind=task_kind,
            message_id=payload.get("message_id", ""),
            payment_id=payload.get("payment_id", ""),
            attempt=payload.get("attempt", 0),
            event_id=payload.get("event_id"),
            reason=payload.get("reason"),
            source_message_id=payload.get("source_message_id"),
        )
    except ValueError, ValidationError:
        raise InvalidTask("payload does not match the envelope schema") from None
    if not _same_json(envelope.model_dump(mode="json"), dict(payload)):
        raise InvalidTask("payload has unexpected fields or types")
    if (envelope.message_id, envelope.payment_id) != (str(outbox_id), str(payment_id)):
        raise InvalidTask("payload ids differ from the row")
    if envelope.attempt != attempt:
        raise InvalidTask("payload attempt differs from the row")
    return envelope


_INTEGRITY_CLASS: Final = "23"
# Names of the shared transient list (payments.db.repo.transient_state) that have a category
# of their own: an operator looks at different things for each. Any other transient name is
# TRANSIENT. 57P0x shutdown and 25P03 idle timeout end the session like a lost link; the
# server faults an operator must see while they last (ERROR, as in the API) have their own, and
# so does an unknown outcome (40003): a mark that may have taken effect, unlike a rollback.
_CATEGORIES: Final[Mapping[str, StorageErrorCode]] = MappingProxyType(
    {
        **dict.fromkeys(SERVER_FAULTS, StorageErrorCode.SERVER_FAULT),
        "lock_timeout": StorageErrorCode.LOCK_TIMEOUT,
        "statement_timeout": StorageErrorCode.STATEMENT_TIMEOUT,
        "connection_failed": StorageErrorCode.CONNECTION,
        "server_shutdown": StorageErrorCode.CONNECTION,
        "idle_in_transaction_timeout": StorageErrorCode.CONNECTION,
        "insufficient_resources": StorageErrorCode.RESOURCES,
        "auth_failed": StorageErrorCode.AUTH,
        "completion_unknown": StorageErrorCode.COMPLETION_UNKNOWN,
    }
)


def _sqlstate(exc: BaseException) -> str | None:
    # SQLAlchemy wraps the adapter error (``orig``, which copies ``sqlstate``) and the adapter
    # error chains the asyncpg exception; look at each level, never at the message.
    orig = getattr(exc, "orig", None)
    for candidate in (exc, orig, getattr(orig, "__cause__", None), exc.__cause__):
        state = getattr(candidate, "sqlstate", None)
        if isinstance(state, str):
            return state
    return None


def classify_db_error(exc: BaseException) -> StorageErrorCode:
    """Map a driver or SQLAlchemy exception to a safe code without reading its message."""
    if isinstance(exc, sa_exc.TimeoutError):
        return StorageErrorCode.POOL_TIMEOUT
    state = _sqlstate(exc)
    transient = None if state is None else transient_state(state)
    if transient is not None:
        return _CATEGORIES.get(transient, StorageErrorCode.TRANSIENT)
    if state is not None and state.startswith(_INTEGRITY_CLASS):
        return StorageErrorCode.INTEGRITY
    if isinstance(exc, sa_exc.DBAPIError) and exc.connection_invalidated:
        return StorageErrorCode.CONNECTION
    if isinstance(exc, OSError | asyncpg.InterfaceError | sa_exc.InterfaceError):
        return StorageErrorCode.CONNECTION
    if isinstance(exc, sa_exc.DBAPIError) and isinstance(exc.orig, asyncpg.InterfaceError):
        return StorageErrorCode.CONNECTION
    return StorageErrorCode.ERROR


_DB_ERRORS: Final = (sa_exc.SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError)


def _seconds(column: sa.ColumnElement[Any]) -> sa.ColumnElement[float]:
    return sa.cast(sa.extract("epoch", _NOW - column), sa.Float)


def _interval(seconds: float) -> sa.ColumnElement[Any]:
    return sa.func.make_interval(0, 0, 0, 0, 0, 0, sa.cast(seconds, sa.Float))


class OutboxStore:
    """Lease operations of one Publisher over a pooled async engine of the worker role."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        lease_seconds: int,
        jitter_ms: JitterMs = default_jitter_ms,
        logger: Logger = log,
    ) -> None:
        if lease_seconds < 1:
            raise ValueError("lease_seconds must be positive")
        self._engine = engine
        self._lease_seconds = lease_seconds
        self._jitter_ms = jitter_ms
        self._log = logger

    @property
    def lease_seconds(self) -> int:
        """``OUTBOX_LEASE_SECONDS``: how long a claimed row stays ours."""
        return self._lease_seconds

    async def _transaction[T](self, work: Callable[[AsyncConnection], Awaitable[T]]) -> T:
        try:
            async with self._engine.begin() as connection:
                return await work(connection)
        except _DB_ERRORS as exc:
            code = classify_db_error(exc)
        # Raised outside ``except``: neither ``__cause__`` nor ``__context__`` keeps the
        # SQLAlchemy error, whose message carries the statement and the server text.
        raise OutboxStorageError(code)

    async def claim_next(self) -> ClaimedTask | None:
        """Lease the next due row, or ``None`` when there is nothing to publish now.

        Raises :class:`CorruptTask` (after releasing the row with a backoff and storing
        ``invalid_task``) if the stored payload does not match its row; the caller logs it and
        moves on.
        """
        token = uuid.uuid7()
        due = (
            sa.select(_C.id)
            .where(
                _C.published_at.is_(None),
                _C.handled_at.is_(None),
                _C.available_at <= _NOW,
                _C.publish_after <= _NOW,
                sa.or_(_C.lease_until.is_(None), _C.lease_until <= _NOW),
            )
            .order_by(_C.publish_after, _C.available_at, _C.id)
            .limit(1)
            .with_for_update(skip_locked=True)
            .cte("due")
        )
        statement = (
            sa.update(OUTBOX)
            .where(_C.id == due.c.id)
            .values(
                lease_token=token,
                lease_until=_NOW + _interval(self._lease_seconds),
                publish_attempts=_C.publish_attempts + 1,
            )
            .returning(
                _C.id,
                _C.payment_id,
                _C.kind,
                _C.attempt,
                _C.payload,
                _C.request_id,
                _C.publish_attempts,
                _C.last_publish_error,  # the claim leaves it as it was: the previous failure
                _seconds(_C.available_at).label("overdue_seconds"),
            )
        )

        async def work(connection: AsyncConnection) -> sa.RowMapping | None:
            return (await connection.execute(statement)).mappings().first()

        row = await self._transaction(work)
        if row is None:
            return None
        lease = Lease(row["id"], token, row["publish_attempts"])
        try:
            envelope = verify_task(
                outbox_id=row["id"],
                payment_id=row["payment_id"],
                kind=row["kind"],
                attempt=row["attempt"],
                payload=row["payload"],
            )
        except InvalidTask:
            # The row comes round again after each backoff, about once a minute (§5.3 steps
            # 5, 6) until an operator repairs it; diag lists it as unpublishable. ERROR when it
            # is found, WARNING on every later claim, so the alarm is not repeated forever.
            found_before = row["last_publish_error"] == PublishFailure.INVALID_TASK.value
            (self._log.warning if found_before else self._log.error)(
                "outbox.invalid_task",
                outbox_id=lease.outbox_id,
                payment_id=row["payment_id"],
                publish_attempts=lease.publish_attempts,
            )
            await self.record_failure(lease, PublishFailure.INVALID_TASK)
            raise CorruptTask(lease.outbox_id) from None
        return ClaimedTask(
            lease=lease,
            payment_id=row["payment_id"],
            kind=TaskKind(row["kind"]),
            attempt=row["attempt"],
            request_id=row["request_id"],
            envelope=envelope,
            overdue_seconds=max(0.0, float(row["overdue_seconds"])),
        )

    def _owned(self, lease: Lease) -> sa.Update:
        return sa.update(OUTBOX).where(_C.id == lease.outbox_id, _C.lease_token == lease.token)

    async def _close(self, lease: Lease, statement: sa.Update, action: str) -> bool:
        async def work(connection: AsyncConnection) -> int:
            return (await connection.execute(statement)).rowcount

        if await self._transaction(work) == 1:
            return True
        self._log.info(
            "outbox.lease_lost",
            outbox_id=lease.outbox_id,
            publish_attempts=lease.publish_attempts,
            reason=action,
        )
        return False

    async def mark_published(self, lease: Lease) -> bool:
        """Positive confirm without return: ``published_at``, lease and error cleared.

        ``handled_at`` is not checked: the consumer may legitimately finish first (§4.2).
        """
        statement = self._owned(lease).values(
            published_at=_NOW, lease_token=None, lease_until=None, last_publish_error=None
        )
        return await self._close(lease, statement, "mark_published")

    async def record_failure(self, lease: Lease, failure: PublishFailure) -> float | None:
        """Nack, return, timeout or unknown outcome: drop the lease, store the code and push
        ``publish_after`` by the transport backoff. Returns the delay, ``None`` if the lease
        was lost."""
        delay = publish_backoff_seconds(lease.publish_attempts, self._jitter_ms())
        statement = self._owned(lease).values(
            lease_token=None,
            lease_until=None,
            last_publish_error=failure.value,
            publish_after=sa.func.greatest(_C.available_at, _NOW + _interval(delay)),
        )
        if not await self._close(lease, statement, "record_failure"):
            return None
        return delay

    async def release(self, lease: Lease) -> bool:
        """Give the row back untouched (shutdown before publishing); it is due again now."""
        statement = self._owned(lease).values(lease_token=None, lease_until=None)
        return await self._close(lease, statement, "release")

    async def extend_lease(self, lease: Lease) -> bool:
        """Renew ``lease_until`` from ``now()`` while the token is still ours."""
        statement = self._owned(lease).values(lease_until=_NOW + _interval(self._lease_seconds))
        return await self._close(lease, statement, "extend_lease")

    async def backlog(self) -> Backlog:
        """Due rows still waiting for publication and the age of the oldest (§7.3)."""
        statement = sa.select(
            sa.func.count().label("count"),
            sa.func.coalesce(_seconds(sa.func.min(_C.available_at)), 0.0).label("oldest"),
        ).where(_C.published_at.is_(None), _C.handled_at.is_(None), _C.available_at <= _NOW)

        async def work(connection: AsyncConnection) -> sa.RowMapping:
            return (await connection.execute(statement)).mappings().one()

        row = await self._transaction(work)
        return Backlog(count=row["count"], oldest_age_seconds=max(0.0, float(row["oldest"])))
