"""PostgreSQL implementation of :class:`~payments.application.ports.PaymentRepository`.

T1 (spec §2.2, §3.3, §4.3): the payment and its first ``payment.process`` task are inserted
in one READ COMMITTED transaction. Uniqueness of the idempotency key is enforced by
PostgreSQL with ``INSERT ... ON CONFLICT (idempotency_key) DO NOTHING``: a transaction that
loses the race waits for the winner (bounded by the role's ``lock_timeout``), then reads the
winner's row with a fresh snapshot in the same transaction. If the winner rolls back, the
waiting INSERT goes through and that transaction becomes the owner of the key.

``NOTIFY outbox_ready`` is sent after COMMIT (§5.3). A failed NOTIFY does not undo a durable
payment: the Publisher's poll picks the row up anyway.

Database failures are split in two (spec §3.5). A transient one (no connection, pool
exhausted, lock, statement, idle or transaction timeout, server shutting down, a transaction
the server rolled back for contention or with an unknown outcome, operator intervention, a
system or I/O error of the server) becomes :class:`StorageUnavailable`: a 503 with
``Retry-After``, the client repeats with the same key. Anything a retry cannot fix (a
constraint violation after validation, a missing privilege, a schema that does not match the
code, an internal error) becomes :class:`StorageError`: a 500, logged at ERROR. Neither
exception carries text: SQL, parameters and the DSN never leave this module, and the log gets
only a safe error code. The transient SQLSTATEs are one list, :func:`transient_state`, shared
with the worker (:mod:`payments.db.worker_storage`), where they mean RETRY (§6.1 step 6), and
with the Publisher's log codes (:func:`payments.db.outbox.classify_db_error`).

A transient failure is logged at WARNING, except a system or I/O error of the server
(:data:`SERVER_FAULTS`): the request may get through on the next attempt, so it is still a 503,
but while the fault lasts an operator has to see it, so it is an ERROR.

Some of them leave the outcome of T1 unknown: a connection lost during COMMIT (08), a server
shut down or a backend terminated while committing (57), ``statement_completion_unknown``
(40003, logged as ``completion_unknown``). The payment may be durable then. The 503 is still
right: the client repeats the request with the same ``Idempotency-Key`` (§3.3 items 6 and 7)
and gets the stored payment back as a replay, or creates it if it never was committed (§6.4).

A missing table or column (42P01, 42703) on a request path is such a 500, not the 503 that
§3.5 gives to "migration state does not fit": it means the code runs against a schema it was
not written for. That state is reported by :meth:`PgPaymentRepository.ready`, which checks
``alembic_version`` and answers 503, so ``/health/ready`` takes the API out of traffic until
the schema and the code agree again.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Final
from uuid import UUID

import asyncpg
import sqlalchemy as sa
from sqlalchemy import exc as sa_exc
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from payments.application.ports import (
    KeyMatch,
    NewPayment,
    PaymentRecord,
    StorageError,
    StorageUnavailable,
)
from payments.db.models import SCHEMA_REVISION, alembic_version, outbox, payments
from payments.domain.constants import FailureCode, PaymentStatus, TaskKind, WebhookStatus
from payments.observability import get_logger

log = get_logger("payments.db.repo")

OUTBOX_CHANNEL: Final = "outbox_ready"
READY_TIMEOUT_SECONDS: Final = 1.0
FIRST_ATTEMPT: Final = 1

# Transient SQLSTATE codes and classes (PostgreSQL appendix A): waiting and retrying helps.
# The one list for the API (503, §3.5), the worker (RETRY, §6.1 step 6) and the Publisher's
# log codes; codes are looked up before classes. Not here, because they repeat on every
# attempt: internal errors (XX), missing files (58P01, 58P02) and 40002
# transaction_integrity_constraint_violation, an integrity failure like class 23.
_TRANSIENT_CODES: Final = {
    "55P03": "lock_timeout",
    "57014": "statement_timeout",
    "40000": "transaction_rollback",
    "40001": "serialization_failure",
    # statement_completion_unknown: unlike a rollback, the outcome is unknown (COMMIT may
    # have taken effect), so an operator can tell the two apart in the log.
    "40003": "completion_unknown",
    "40P01": "deadlock",
    "3D000": "database_missing",  # a deployment outage, also seen by /health/ready
    "55006": "object_in_use",
    "25006": "read_only_transaction",  # a standby after failover
    "25P03": "idle_in_transaction_timeout",
    "25P04": "transaction_timeout",
    "58000": "system_error",
    "58030": "io_error",
}
_TRANSIENT_PREFIXES: Final = (
    ("08", "connection_failed"),
    ("53", "insufficient_resources"),
    ("57P0", "server_shutdown"),
    ("57", "operator_intervention"),
    ("28", "auth_failed"),  # a deployment outage, also seen by /health/ready
)
# Transient for the request (503, RETRY: the next attempt may get through), but a fault of the
# server itself that an operator must see while it lasts: logged at ERROR, not WARNING.
SERVER_FAULTS: Final = frozenset({"system_error", "io_error"})

_DB_ERRORS: Final = (
    sa_exc.SQLAlchemyError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    asyncpg.exceptions.InternalClientError,
    OSError,
    TimeoutError,
)

_NOTIFY: Final = sa.text(f"NOTIFY {OUTBOX_CHANNEL}")

_KEY_COLUMNS: Final = (
    payments.c.id,
    payments.c.request_hash,
    payments.c.status,
    payments.c.created_at,
)

_RECORD_COLUMNS: Final = (
    payments.c.id,
    payments.c.amount,
    payments.c.currency,
    payments.c.description,
    payments.c.metadata,
    payments.c.webhook_url,
    payments.c.status,
    payments.c.failure_code,
    payments.c.created_at,
    payments.c.processed_at,
    payments.c.event_id,
    payments.c.webhook_status,
    payments.c.webhook_attempts,
    payments.c.next_attempt_at,
    payments.c.delivered_at,
)


def _sqlstate(error: BaseException) -> str | None:
    """SQLSTATE of a driver error, whether wrapped by SQLAlchemy or raised by asyncpg."""
    for candidate in (error, getattr(error, "orig", None)):
        code = getattr(candidate, "sqlstate", None)
        if isinstance(code, str):
            return code
    return None


def _stale_statement(error: BaseException) -> bool:
    """A prepared statement that DDL of another process (a migration) made invalid (0A000).

    Told apart from other 0A000 errors by the driver's exception type. SQLAlchemy clears its
    statement caches on this error, so the next attempt prepares the statement again.
    """
    orig = getattr(error, "orig", None)
    links = (error, orig, getattr(orig, "__cause__", None), error.__cause__)
    return any(isinstance(link, asyncpg.InvalidCachedStatementError) for link in links)


def transient_state(code: str) -> str | None:
    """Safe name of a transient SQLSTATE, ``None`` when a retry would fail the same way."""
    if code in _TRANSIENT_CODES:
        return _TRANSIENT_CODES[code]
    for prefix, name in _TRANSIENT_PREFIXES:
        if code.startswith(prefix):
            return name
    return None


def _transient(error: BaseException) -> str | None:
    if isinstance(error, sa_exc.TimeoutError):
        return "pool_timeout"
    if isinstance(error, TimeoutError):
        return "client_timeout"
    if _stale_statement(error):
        return "stale_statement"
    code = _sqlstate(error)
    name = None if code is None else transient_state(code)
    if name is not None:
        return name
    if isinstance(error, OSError | asyncpg.InterfaceError) or getattr(
        error, "connection_invalidated", False
    ):
        return "connection_failed"
    return None


def classify(error: BaseException) -> tuple[bool, str]:
    """``(transient, code)`` of a database failure; the code is safe for the log (§7.3).

    A non-transient code is the exception class and, if any, its SQLSTATE, for example
    ``IntegrityError:23514`` or ``ProgrammingError:42501``.
    """
    transient = _transient(error)
    if transient is not None:
        return True, transient
    name = type(error).__name__
    code = _sqlstate(error)
    return False, name if code is None else f"{name}:{code}"


def _failure(operation: str, error: BaseException, *, probe: bool) -> Exception:
    """Log a database failure and return the exception to raise; called inside ``except``.

    Transient: :class:`StorageUnavailable`, a WARNING (an ERROR for :data:`SERVER_FAULTS`).
    Anything else: :class:`StorageError`, an ERROR with the type and frames (never the message)
    on a request path, a WARNING without frames for the readiness probe.
    """
    transient, code = classify(error)
    if transient:
        (log.error if code in SERVER_FAULTS else log.warning)(
            "db.unavailable", component=operation, error_code=code
        )
        return StorageUnavailable()
    if probe:
        # Readiness is polled every few seconds and answers 503 anyway; before the first
        # migration this is the expected state. One line per probe, no frames.
        log.warning("db.failed", component=operation, error_code=code)
        return StorageError()
    # Type and frames only (never the message): enough to find the bug.
    log.error("db.failed", exc=True, component=operation, error_code=code)
    return StorageError()


def _key_match(row: sa.Row[Any]) -> KeyMatch:
    return KeyMatch(
        payment_id=row.id,
        request_hash=bytes(row.request_hash),
        status=PaymentStatus(row.status),
        created_at=row.created_at,
    )


def _record(row: sa.Row[Any]) -> PaymentRecord:
    metadata: Mapping[str, Any] = row.metadata
    return PaymentRecord(
        payment_id=row.id,
        amount=row.amount,
        currency=row.currency,
        description=row.description,
        metadata=dict(metadata),
        webhook_url=row.webhook_url,
        status=PaymentStatus(row.status),
        failure_code=None if row.failure_code is None else FailureCode(row.failure_code),
        created_at=row.created_at,
        processed_at=row.processed_at,
        event_id=row.event_id,
        webhook_status=WebhookStatus(row.webhook_status),
        webhook_attempts=row.webhook_attempts,
        next_attempt_at=row.next_attempt_at,
        delivered_at=row.delivered_at,
    )


class PgPaymentRepository:
    """The API's view of the database: T1, lookups by key and id, readiness."""

    def __init__(
        self, engine: AsyncEngine, *, ready_timeout: float = READY_TIMEOUT_SECONDS
    ) -> None:
        self._engine = engine
        self._ready_timeout = ready_timeout

    @staticmethod
    async def _guarded[T](
        operation: str, work: Callable[[], Awaitable[T]], *, probe: bool = False
    ) -> T:
        """Run ``work``; a database failure becomes an exception without any text.

        The new exception is raised after the ``except`` block, from a plain coroutine rather
        than a context manager (whose exit runs while the error is still being handled): so
        neither ``__cause__`` nor ``__context__`` keeps the driver error, whose message may
        quote SQL or a key value.
        """
        try:
            return await work()
        except _DB_ERRORS as error:
            failure = _failure(operation, error, probe=probe)
        raise failure

    async def find_by_key(self, idempotency_key: str) -> KeyMatch | None:
        async def read() -> sa.Row[Any] | None:
            async with self._engine.connect() as conn:
                return (await conn.execute(self._by_key(idempotency_key))).one_or_none()

        row = await self._guarded("find_by_key", read)
        return None if row is None else _key_match(row)

    async def create(self, payment: NewPayment) -> tuple[bool, KeyMatch]:
        async def insert() -> tuple[bool, KeyMatch]:
            async with self._engine.connect() as conn:
                async with conn.begin():
                    created, match = await self._insert(conn, payment)
                if created:
                    await self._notify(conn)
            return created, match

        return await self._guarded("create", insert)

    async def get(self, payment_id: UUID) -> PaymentRecord | None:
        query = sa.select(*_RECORD_COLUMNS).where(payments.c.id == payment_id)

        async def read() -> sa.Row[Any] | None:
            async with self._engine.connect() as conn:
                return (await conn.execute(query)).one_or_none()

        row = await self._guarded("get", read)
        return None if row is None else _record(row)

    async def ready(self) -> bool:
        """Database answers within the bound and ``alembic_version`` holds our revision."""

        async def read() -> list[str]:
            async with asyncio.timeout(self._ready_timeout), self._engine.connect() as conn:
                result = await conn.execute(sa.select(alembic_version.c.version_num))
                return list(result.scalars())

        try:
            revisions = await self._guarded("ready", read, probe=True)
        except StorageError:
            # No readable alembic_version: the migration state does not fit (→ 503, §3.5).
            return False
        if revisions == [SCHEMA_REVISION]:
            return True
        fields: dict[str, Any] = {"count": len(revisions)}
        if len(revisions) == 1:
            fields["revision"] = revisions[0]
        log.warning("health.schema_mismatch", **fields)
        return False

    @staticmethod
    def _by_key(idempotency_key: str) -> sa.Select[Any]:
        return sa.select(*_KEY_COLUMNS).where(payments.c.idempotency_key == idempotency_key)

    async def _insert(self, conn: AsyncConnection, payment: NewPayment) -> tuple[bool, KeyMatch]:
        now = sa.func.now()  # one transaction, one clock (spec §2.2)
        insert_payment = (
            pg_insert(payments)
            .values(
                id=payment.payment_id,
                idempotency_key=payment.idempotency_key,
                request_hash=payment.request_hash,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                metadata=payment.metadata,
                webhook_url=payment.webhook_url,
                status=PaymentStatus.PENDING.value,
                simulate_decline=payment.simulate_decline,
                process_attempts=0,
                created_at=now,
                updated_at=now,
                webhook_status=WebhookStatus.NOT_READY.value,
                webhook_attempts=0,
            )
            .on_conflict_do_nothing(index_elements=[payments.c.idempotency_key])
            .returning(*_KEY_COLUMNS)
        )
        row = (await conn.execute(insert_payment)).one_or_none()
        if row is None:
            # The key was committed by a concurrent T1 after our lookup. Under READ COMMITTED
            # this new statement gets a new snapshot and sees it; rows are never deleted, so
            # ``one()`` holds (NoResultFound would be a 500: a bug, not an outage).
            winner = (await conn.execute(self._by_key(payment.idempotency_key))).one()
            return False, _key_match(winner)
        await conn.execute(
            outbox.insert().values(
                id=payment.task_id,
                payment_id=payment.payment_id,
                kind=TaskKind.PAYMENT_PROCESS.value,
                attempt=FIRST_ATTEMPT,
                payload=payment.task_payload,
                request_id=payment.request_id,
                created_at=now,
                available_at=now,
                publish_attempts=0,
                publish_after=now,
            )
        )
        return True, _key_match(row)

    @staticmethod
    async def _notify(conn: AsyncConnection) -> None:
        """Wake the Publisher; the payment is already durable, so failure is only logged."""
        try:
            async with conn.begin():
                await conn.execute(_NOTIFY)
        except _DB_ERRORS as error:
            log.warning("outbox.notify_failed", error_code=classify(error)[1])
