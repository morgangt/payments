"""PostgreSQL implementation of :class:`~payments.application.ports.PaymentRepository`.

T1 (spec §2.2, §3.3, §4.3): the payment and its first ``payment.process`` task are inserted
in one READ COMMITTED transaction. Uniqueness of the idempotency key is enforced by
PostgreSQL with ``INSERT ... ON CONFLICT (idempotency_key) DO NOTHING``: a transaction that
loses the race waits for the winner (bounded by the role's ``lock_timeout``), then reads the
winner's row with a fresh snapshot in the same transaction. If the winner rolls back, the
waiting INSERT goes through and that transaction becomes the owner of the key.

``NOTIFY outbox_ready`` is sent after COMMIT (§5.3). A failed NOTIFY does not undo a durable
payment: the Publisher's poll picks the row up anyway.

Every database failure (no connection, pool exhausted, lock or statement timeout, a
constraint violation) becomes :class:`StorageUnavailable`, i.e. a 503 with ``Retry-After``.
The exception carries no text: SQL, parameters and the DSN never leave this module, and the
log gets only a safe error code.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any, Final
from uuid import UUID

import asyncpg  # type: ignore[import-untyped]
import sqlalchemy as sa
from sqlalchemy import exc as sa_exc
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from payments.application.ports import KeyMatch, NewPayment, PaymentRecord, StorageUnavailable
from payments.db.models import SCHEMA_REVISION, alembic_version, outbox, payments
from payments.domain.constants import FailureCode, PaymentStatus, TaskKind, WebhookStatus
from payments.observability import get_logger

log = get_logger("payments.db.repo")

OUTBOX_CHANNEL: Final = "outbox_ready"
READY_TIMEOUT_SECONDS: Final = 1.0
FIRST_ATTEMPT: Final = 1

# SQLSTATE codes (PostgreSQL appendix A).
LOCK_NOT_AVAILABLE: Final = "55P03"
QUERY_CANCELED: Final = "57014"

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


def classify(error: BaseException) -> str:
    """Safe, enumerable code of a database failure for the log (spec §7.3)."""
    if isinstance(error, sa_exc.TimeoutError):
        return "pool_timeout"
    if isinstance(error, TimeoutError):
        return "client_timeout"
    code = _sqlstate(error)
    if code == LOCK_NOT_AVAILABLE:
        return "lock_timeout"
    if code == QUERY_CANCELED:
        return "statement_timeout"
    if isinstance(error, sa_exc.IntegrityError) or (code or "").startswith("23"):
        return "integrity_violation"
    if (
        (code or "").startswith("08")
        or isinstance(
            error,
            sa_exc.OperationalError | sa_exc.InterfaceError | asyncpg.InterfaceError | OSError,
        )
        or getattr(error, "connection_invalidated", False)
    ):
        return "connection_failed"
    return "db_error"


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
    @asynccontextmanager
    async def _guard(operation: str) -> AsyncIterator[None]:
        try:
            yield
        except _DB_ERRORS as error:
            code = classify(error)
            # A constraint violation after validation is a bug, not an outage: log it loudly.
            report = log.error if code == "integrity_violation" else log.warning
            report("db.unavailable", component=operation, error_code=code)
            # No chained text: the driver message may quote SQL or a key value.
            raise StorageUnavailable from None

    async def find_by_key(self, idempotency_key: str) -> KeyMatch | None:
        async with self._guard("find_by_key"), self._engine.connect() as conn:
            row = (await conn.execute(self._by_key(idempotency_key))).one_or_none()
        return None if row is None else _key_match(row)

    async def create(self, payment: NewPayment) -> tuple[bool, KeyMatch]:
        async with self._guard("create"), self._engine.connect() as conn:
            async with conn.begin():
                created, match = await self._insert(conn, payment)
            if created:
                await self._notify(conn)
        return created, match

    async def get(self, payment_id: UUID) -> PaymentRecord | None:
        query = sa.select(*_RECORD_COLUMNS).where(payments.c.id == payment_id)
        async with self._guard("get"), self._engine.connect() as conn:
            row = (await conn.execute(query)).one_or_none()
        return None if row is None else _record(row)

    async def ready(self) -> bool:
        """Database answers within the bound and ``alembic_version`` holds our revision."""
        async with (
            self._guard("ready"),
            asyncio.timeout(self._ready_timeout),
            self._engine.connect() as conn,
        ):
            revisions = list(
                (await conn.execute(sa.select(alembic_version.c.version_num))).scalars()
            )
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
            # ``one()`` holds (and would surface as a 503 if it ever did not).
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
            log.warning("outbox.notify_failed", error_code=classify(error))
