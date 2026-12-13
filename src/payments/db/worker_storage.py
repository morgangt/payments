"""Worker storage on PostgreSQL: the handler's read and its T2/T3 (spec §2.2, §4.3, §6.1).

* :meth:`PgWorkerStorage.load_task` — step 2 of §6.1: the task and its payment in one
  statement (one snapshot), without locks; ``available_in_future`` is computed by the database.
* :meth:`PgWorkerStorage.transaction` — one short READ COMMITTED transaction. Inside it
  :meth:`PgWorkerTransaction.lock_task` locks ``payments`` and then ``outbox`` with
  ``FOR UPDATE`` (the consumer's half of the global lock order; the Publisher locks only
  ``outbox``), and the ``record_*`` methods apply a decision with conditional UPDATEs, mark the
  task handled and insert the next rows. Every timestamp is ``now()`` of the transaction, so
  ``processed_at``, ``handled_at``, ``available_at`` and ``next_attempt_at`` of one decision are
  the same instant. ``NOTIFY outbox_ready`` is issued inside the transaction, which PostgreSQL
  delivers on COMMIT and drops on rollback.

Errors decide RETRY versus HANDLER_ERROR upstream, so they are mapped here, by SQLSTATE and
exception type, never by message text, on top of :func:`payments.db.repo.classify`:

* :class:`~payments.application.ports.StorageUnavailable` — connection loss, pool timeout,
  lock/statement/idle timeouts, deadlock (40P01), serialization failure (40001), shutdown,
  resource exhaustion, authentication, a prepared statement made stale by a migration, and
  *any* failure of COMMIT (its outcome is unknown);
* :class:`~payments.application.ports.StorageConflict` — a conditional UPDATE matched no row,
  a constraint or data error (a query argument the driver cannot encode included), or a write
  the adapter refused before sending it (a bug, never a race under the row locks);
* :class:`~payments.application.ports.StorageError` — anything that would fail again the same
  way: a missing privilege, a client-side misuse of the driver, an internal error (a code or
  deployment bug, left to the poison rule of §6.1).

Each carries only a safe code and is raised outside the ``except`` block, so neither the
message nor the exception chain holds SQL, parameters, server text or the DSN. The worker role
has no DELETE privilege and nothing here deletes. Lock, statement and idle timeouts are role
settings (§2.2); the engine is the shared one of :mod:`payments.db.session`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from contextlib import suppress
from typing import Any, Final
from uuid import UUID

import asyncpg
import sqlalchemy as sa
from pydantic import SecretStr
from sqlalchemy import exc as sa_exc
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from payments.application.ports import (
    NewOutboxRow,
    StorageConflict,
    StorageError,
    StorageUnavailable,
    StoredPayment,
    StoredTask,
    TaskSnapshot,
)
from payments.db.listen import CHANNEL
from payments.db.models import outbox, payments
from payments.db.outbox import InvalidTask, verify_task
from payments.db.repo import classify
from payments.db.session import WORKER_COMMAND_TIMEOUT_SECONDS, database_engine
from payments.domain.constants import (
    FailureCode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import InvalidTransition
from payments.domain.transitions import (
    DeliveryDecision,
    NewTask,
    PaymentState,
    ProcessDecision,
    validate_state,
)
from payments.observability import get_logger
from payments.settings import WorkerSettings

log = get_logger("payments.db.worker_storage")

APPLICATION_NAME: Final = "payments-worker"
ISOLATION_LEVEL: Final = "READ COMMITTED"
# The subscriber probes before it resumes consuming; a probe must answer fast either way.
PROBE_TIMEOUT_SECONDS: Final = 2.0
_PROBE: Final = sa.text("SELECT 1")

_P = payments.c
_O = outbox.c
_NOW: Final = sa.func.now()

_ACTIVE_DELIVERY: Final = frozenset({WebhookStatus.SCHEDULED, WebhookStatus.RETRY})
_EVENT_KINDS: Final = frozenset({TaskKind.WEBHOOK_SEND, TaskKind.WEBHOOK_DEAD})
_DEAD_KINDS: Final = frozenset({TaskKind.PAYMENT_DEAD, TaskKind.WEBHOOK_DEAD})

_TASK_COLUMNS: Final = (
    _O.id.label("message_id"),
    _O.payment_id.label("task_payment_id"),
    _O.kind,
    _O.attempt,
    _O.payload,
    _O.request_id,
    _O.handled_at.is_not(None).label("handled"),
    (_O.available_at > _NOW).label("available_in_future"),
)
# Description and metadata are never read by the worker.
_PAYMENT_COLUMNS: Final = (
    _P.id.label("payment_id"),
    _P.amount,
    _P.currency,
    _P.webhook_url,
    _P.simulate_decline,
    _P.status,
    _P.failure_code,
    _P.process_attempts,
    _P.processed_at,
    _P.event_id,
    _P.webhook_status,
    _P.webhook_attempts,
    _P.next_attempt_at,
    _P.delivered_at,
)


# --- error mapping ------------------------------------------------------------------------

# RETRY is for what waiting fixes (§6.1 step 6): a lost or refused link, an exhausted pool, a
# timeout, a transaction PostgreSQL aborted to resolve contention, a server shutting down. A
# failure that repeats on every delivery (a code or deployment bug) must not be retried: the
# subscriber would pause, probe, resume and fetch the same message forever, and the poison rule
# would never quarantine it. Everything else is a StorageConflict or a StorageError.
#
# With a SQLSTATE, the transient set of :func:`payments.db.repo.classify` (connection, pool,
# lock and statement timeouts, deadlock, serialization failure, shutdown, resources,
# authentication, an object in use, a read-only transaction after failover, an I/O error, a
# prepared statement made stale by DDL) is extended by every other transaction rollback (40:
# 40002, 40003 completion unknown), operator intervention (57), the idle and transaction
# timeouts and a system error. Internal errors (XX) and missing files (58P01, 58P02) are not
# here: they repeat.
#
# One internal error is known to pass: after a migration changed a type, a pooled connection
# may fail once with XX000 "cache lookup failed for type" (SQLAlchemy then clears its caches,
# as it does for the stale statement above). Telling it apart from a real internal error would
# mean reading the server message, so it stays a StorageError: one HANDLER_ERROR for each
# message in flight at the moment of the migration, far below the poison threshold of §6.1.
_TRANSIENT_PREFIXES: Final = (
    ("40", "transaction_rollback"),
    ("57", "operator_intervention"),
)
_TRANSIENT_CODES: Final = {
    "25P03": "idle_in_transaction_timeout",
    "25P04": "transaction_timeout",
    "58000": "system_error",
}
# 23 integrity constraint violation (CHECK, UNIQUE, FK, NOT NULL), 22 data exception.
_CONFLICT_CLASSES: Final = ("23", "22")

_DB_ERRORS: Final = (
    sa_exc.SQLAlchemyError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    asyncpg.exceptions.InternalClientError,
    OSError,
    TimeoutError,
)
# Without a SQLSTATE only these prove the link itself failed; any other client-side error
# (asyncpg's InterfaceError family included) is a misuse of the driver and repeats. A query
# argument the driver cannot encode is asyncpg's DataError (22000): a conflict, see below.
_LINK_ERRORS: Final = (sa_exc.DisconnectionError, sa_exc.PendingRollbackError)
_LINK_CAUSES: Final = (
    OSError,
    asyncpg.ConnectionDoesNotExistError,
    asyncpg.ConnectionFailureError,
)

type StorageFailure = StorageUnavailable | StorageConflict | StorageError


def _chain(exc: BaseException) -> tuple[BaseException, ...]:
    # SQLAlchemy wraps the adapter error (``orig``, which copies ``sqlstate``); the adapter
    # error chains the driver exception. Look at each level, never at the message.
    orig = getattr(exc, "orig", None)
    links = (exc, orig, getattr(orig, "__cause__", None), exc.__cause__)
    return tuple(link for link in links if isinstance(link, BaseException))


def _sqlstate(exc: BaseException) -> str | None:
    for link in _chain(exc):
        state = getattr(link, "sqlstate", None)
        if isinstance(state, str) and state:
            return state
    return None


def _link_failure(exc: BaseException, chain: tuple[BaseException, ...]) -> str | None:
    if getattr(exc, "connection_invalidated", False):
        return "connection_failed"
    if isinstance(exc, sa_exc.TimeoutError):
        return "pool_timeout"
    # Before OSError: TimeoutError is one. Raised by the client bound on a round trip.
    if any(isinstance(link, TimeoutError) for link in chain):
        return "client_timeout"
    if isinstance(exc, _LINK_ERRORS) or any(isinstance(link, _LINK_CAUSES) for link in chain):
        return "connection_failed"
    return None


def _transient(exc: BaseException) -> str | None:
    state = _sqlstate(exc)
    if state is None:
        return _link_failure(exc, _chain(exc))
    transient, code = classify(exc)
    if transient:
        return code
    if state in _TRANSIENT_CODES:
        return _TRANSIENT_CODES[state]
    for prefix, name in _TRANSIENT_PREFIXES:
        if state.startswith(prefix):
            return name
    return None


def _permanent_code(exc: BaseException) -> str:
    name = type(exc).__name__
    state = _sqlstate(exc)
    return name if state is None else f"{name}:{state}"


def translate_error(exc: BaseException) -> StorageFailure:
    """Map a driver, pool or SQLAlchemy exception to the port's vocabulary (see module doc).

    Codes read like those of :func:`payments.db.repo.classify` (a transient name, or the
    exception class and SQLSTATE), so API and worker logs line up.
    """
    transient = _transient(exc)
    if transient is not None:
        return StorageUnavailable(transient)
    code = _permanent_code(exc)
    state = _sqlstate(exc)
    if state is not None and state.startswith(_CONFLICT_CLASSES):
        return StorageConflict(code)
    return StorageError(code)


def _report(error: StorageFailure) -> None:
    code = str(error)
    if isinstance(error, StorageUnavailable):
        log.warning("storage.unavailable", error_code=code)
    elif isinstance(error, StorageConflict):
        log.error("storage.conflict", error_code=code)
    else:
        log.error("storage.error", error_code=code)


def _refuse(reason: str) -> StorageConflict:
    """A write refused before it reached the database."""
    error = StorageConflict(reason)
    _report(error)
    return error


async def _execute(connection: AsyncConnection, statement: sa.Executable) -> sa.Result[Any]:
    try:
        return await connection.execute(statement)
    except _DB_ERRORS as exc:
        error = translate_error(exc)
    # Raised outside ``except``: no chained exception carries the statement or server text.
    _report(error)
    raise error


async def _discard(connection: AsyncConnection) -> None:
    """Drop a connection whose state is unknown; the server rolls its transaction back.

    ``close`` runs even when ``invalidate`` is cancelled: the connection goes back to the
    pool, which resets or drops it, instead of waiting for the garbage collector.
    """
    try:
        with suppress(*_DB_ERRORS):
            await connection.invalidate()
    finally:
        with suppress(*_DB_ERRORS):
            await connection.close()


async def _release(connection: AsyncConnection) -> None:
    with suppress(*_DB_ERRORS):
        await connection.close()


async def _rollback(connection: AsyncConnection) -> None:
    try:
        await connection.rollback()
    except _DB_ERRORS:
        await _discard(connection)
    except BaseException:
        # Cancelled mid-rollback: the link's state is unknown.
        await _discard(connection)
        raise
    else:
        await _release(connection)


# --- rows ---------------------------------------------------------------------------------


def _task_of(row: sa.RowMapping) -> StoredTask:
    return StoredTask(
        message_id=row["message_id"],
        payment_id=row["task_payment_id"],
        kind=TaskKind(row["kind"]),
        attempt=row["attempt"],
        payload=dict(row["payload"]),
        request_id=row["request_id"],
        handled=row["handled"],
        available_in_future=row["available_in_future"],
    )


def _payment_of(row: sa.RowMapping) -> StoredPayment:
    failure = row["failure_code"]
    return StoredPayment(
        payment_id=row["payment_id"],
        amount=row["amount"],
        currency=row["currency"],
        webhook_url=row["webhook_url"],
        simulate_decline=row["simulate_decline"],
        status=PaymentStatus(row["status"]),
        failure_code=None if failure is None else FailureCode(failure),
        process_attempts=row["process_attempts"],
        processed_at=row["processed_at"],
        event_id=row["event_id"],
        webhook_status=WebhookStatus(row["webhook_status"]),
        webhook_attempts=row["webhook_attempts"],
        next_attempt_at=row["next_attempt_at"],
        delivered_at=row["delivered_at"],
    )


def _due(delay_seconds: int) -> sa.ColumnElement[Any]:
    """``now() + delay``: computed by PostgreSQL, the same instant for the whole transaction."""
    return _NOW + sa.func.make_interval(0, 0, 0, 0, 0, 0, sa.cast(delay_seconds, sa.Float))


def check_rows(
    source: StoredTask,
    tasks: Sequence[NewTask],
    rows: Sequence[NewOutboxRow],
    *,
    event_id: UUID | None,
) -> None:
    """Refuse rows that are not exactly ``tasks`` of the decision, caused by ``source``.

    Mirrors what the schema enforces (``ck_payload_ids``, attempt and kind checks) and adds
    what it cannot see: the full envelope schema, the request id copied from the source, the
    event of delivery rows and the ``source_message_id`` of dead rows. Raises
    :class:`StorageConflict` before anything is sent.
    """
    expected = [(t.kind, t.attempt, t.delay_seconds) for t in tasks]
    if [(r.kind, r.attempt, r.delay_seconds) for r in rows] != expected:
        raise _refuse("rows_differ_from_decision")
    ids = {r.message_id for r in rows} | {source.message_id}
    if len(ids) != len(rows) + 1:
        raise _refuse("duplicate_row_id")
    for row in rows:
        if (row.payment_id, row.request_id) != (source.payment_id, source.request_id):
            raise _refuse("row_of_another_source")
        try:
            verify_task(
                outbox_id=row.message_id,
                payment_id=row.payment_id,
                kind=row.kind.value,
                attempt=row.attempt,
                payload=row.payload,
            )
        except InvalidTask:
            raise _refuse("invalid_payload") from None
        if row.kind in _EVENT_KINDS and row.payload.get("event_id") != str(event_id):
            raise _refuse("foreign_event")
        if row.kind in _DEAD_KINDS and row.payload.get("source_message_id") != str(
            source.message_id
        ):
            raise _refuse("foreign_source")


def _check_state(state: PaymentState) -> None:
    try:
        validate_state(state)
    except InvalidTransition:
        raise _refuse("invalid_target_state") from None


def _scheduled_send(
    rows: Sequence[NewOutboxRow], webhook_status: WebhookStatus
) -> NewOutboxRow | None:
    """The ``webhook.send`` row behind ``next_attempt_at``: present exactly when scheduled."""
    sends = [r for r in rows if r.kind is TaskKind.WEBHOOK_SEND]
    if len(sends) != int(webhook_status in _ACTIVE_DELIVERY):
        raise _refuse("schedule_without_row")
    return sends[0] if sends else None


# --- transaction --------------------------------------------------------------------------


class PgWorkerTransaction:
    """T2 or T3 on one pooled connection: see ``WorkerTransaction`` in the ports."""

    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection
        self._locked: dict[UUID, TaskSnapshot] = {}
        self._notified = False
        self.closed = False

    @property
    def connection(self) -> AsyncConnection:
        return self._connection

    async def _run(self, statement: sa.Executable) -> sa.Result[Any]:
        if self.closed:
            raise _refuse("transaction_finished")
        return await _execute(self._connection, statement)

    async def lock_task(self, message_id: UUID) -> TaskSnapshot | None:
        owner = sa.select(_O.payment_id).where(_O.id == message_id).scalar_subquery()
        # FOR UPDATE locks only the rows of the outer FROM: the payment, not the task.
        payment = (
            (await self._run(sa.select(*_PAYMENT_COLUMNS).where(_P.id == owner).with_for_update()))
            .mappings()
            .first()
        )
        if payment is None:
            return None
        task = (
            (
                await self._run(
                    sa.select(*_TASK_COLUMNS).where(_O.id == message_id).with_for_update()
                )
            )
            .mappings()
            .first()
        )
        if task is None:
            return None
        snapshot = TaskSnapshot(_task_of(task), _payment_of(payment))
        self._locked[message_id] = snapshot
        return snapshot

    def _held(self, task: StoredTask, kind: TaskKind, attempt: int) -> TaskSnapshot:
        if self.closed:
            raise _refuse("transaction_finished")
        snapshot = self._locked.get(task.message_id)
        if snapshot is None:
            raise _refuse("write_without_lock")
        locked = snapshot.task
        if locked.kind is not kind or locked.attempt != attempt or locked.handled:
            raise _refuse("task_mismatch")
        return snapshot

    async def _finish(
        self, source: StoredTask, update: sa.Update, rows: Sequence[NewOutboxRow]
    ) -> None:
        """Conditional UPDATE of the payment, handled mark, new rows and NOTIFY."""
        if (await self._run(update.returning(_P.id))).first() is None:
            raise _refuse("payment_state_changed")
        handled = (
            sa.update(outbox)
            .where(
                _O.id == source.message_id,
                _O.payment_id == source.payment_id,
                _O.kind == source.kind.value,
                _O.attempt == source.attempt,
                _O.handled_at.is_(None),
            )
            .values(handled_at=_NOW)
            .returning(_O.id)
        )
        if (await self._run(handled)).first() is None:
            raise _refuse("task_already_handled")
        for row in rows:
            due = _due(row.delay_seconds)
            await self._run(
                sa.insert(outbox).values(
                    id=row.message_id,
                    payment_id=row.payment_id,
                    kind=row.kind.value,
                    attempt=row.attempt,
                    payload=dict(row.payload),
                    request_id=row.request_id,
                    created_at=_NOW,
                    available_at=due,
                    publish_attempts=0,
                    publish_after=due,
                )
            )
        if not self._notified and any(row.delay_seconds == 0 for row in rows):
            # Queued by PostgreSQL and delivered only if this transaction commits.
            await self._run(sa.select(sa.func.pg_notify(CHANNEL, "")))
            self._notified = True

    async def record_process(
        self,
        task: StoredTask,
        decision: ProcessDecision,
        *,
        event_id: UUID | None,
        rows: Sequence[NewOutboxRow],
    ) -> None:
        snapshot = self._held(task, TaskKind.PAYMENT_PROCESS, decision.process_attempts)
        source = snapshot.task
        if decision.creates_event != (event_id is not None):
            raise _refuse("event_mismatch")
        _check_state(
            PaymentState(
                status=decision.status,
                failure_code=decision.failure_code,
                process_attempts=decision.process_attempts,
                webhook_status=decision.webhook_status,
                webhook_attempts=0,
                has_event=decision.creates_event,
                has_schedule=decision.webhook_status in _ACTIVE_DELIVERY,
            )
        )
        check_rows(source, decision.tasks, rows, event_id=event_id)
        send = _scheduled_send(rows, decision.webhook_status)
        values: dict[str, Any] = {
            "status": decision.status.value,
            "failure_code": None if decision.failure_code is None else decision.failure_code.value,
            "process_attempts": decision.process_attempts,
            "webhook_status": decision.webhook_status.value,
            "next_attempt_at": None if send is None else _due(send.delay_seconds),
            "updated_at": _NOW,
        }
        if decision.creates_event:
            values |= {"event_id": event_id, "processed_at": _NOW}
        update = (
            sa.update(payments)
            .where(
                _P.id == source.payment_id,
                _P.status == PaymentStatus.PENDING.value,
                _P.process_attempts == source.attempt - 1,
                # Write-once outcome fields: never overwritten once set.
                _P.event_id.is_(None),
                _P.processed_at.is_(None),
            )
            .values(**values)
        )
        await self._finish(source, update, rows)

    async def record_delivery(
        self, task: StoredTask, decision: DeliveryDecision, *, rows: Sequence[NewOutboxRow]
    ) -> None:
        snapshot = self._held(task, TaskKind.WEBHOOK_SEND, decision.webhook_attempts)
        source, payment = snapshot.task, snapshot.payment
        delivered = decision.webhook_status is WebhookStatus.DELIVERED
        if decision.delivered != delivered or (decision.last_error is None) != delivered:
            raise _refuse("delivery_mismatch")
        if payment.event_id is None:
            raise _refuse("delivery_without_event")
        _check_state(
            PaymentState(
                status=payment.status,
                failure_code=payment.failure_code,
                process_attempts=payment.process_attempts,
                webhook_status=decision.webhook_status,
                webhook_attempts=decision.webhook_attempts,
                has_event=True,
                has_schedule=decision.webhook_status in _ACTIVE_DELIVERY,
                is_delivered=delivered,
            )
        )
        check_rows(source, decision.tasks, rows, event_id=payment.event_id)
        send = _scheduled_send(rows, decision.webhook_status)
        values: dict[str, Any] = {
            "webhook_status": decision.webhook_status.value,
            "webhook_attempts": decision.webhook_attempts,
            "last_webhook_error": None
            if decision.last_error is None
            else decision.last_error.value,
            "next_attempt_at": None if send is None else _due(send.delay_seconds),
            "updated_at": _NOW,
        }
        if delivered:
            values["delivered_at"] = _NOW
        # The outcome columns (status, failure code, event, processed_at) are not touched.
        update = (
            sa.update(payments)
            .where(
                _P.id == source.payment_id,
                _P.status != PaymentStatus.PENDING.value,
                _P.event_id == payment.event_id,
                _P.webhook_status.in_([s.value for s in _ACTIVE_DELIVERY]),
                _P.webhook_attempts == source.attempt - 1,
            )
            .values(**values)
        )
        await self._finish(source, update, rows)


class _TransactionScope:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine
        self._tx: PgWorkerTransaction | None = None

    async def __aenter__(self) -> PgWorkerTransaction:
        connection = await _connect(self._engine)
        try:
            await connection.begin()
        except _DB_ERRORS as exc:
            error = translate_error(exc)
        except BaseException:
            await _discard(connection)
            raise
        else:
            self._tx = PgWorkerTransaction(connection)
            return self._tx
        await _discard(connection)
        _report(error)
        raise error

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, _tb: object
    ) -> None:
        tx = self._tx
        if tx is None:
            raise RuntimeError("transaction scope was not entered")
        tx.closed = True
        connection = tx.connection
        if exc is not None:
            if isinstance(exc, StorageUnavailable) or not isinstance(exc, Exception):
                # The link is gone or the task was cancelled mid-statement: do not talk to it.
                await _discard(connection)
            else:
                await _rollback(connection)
            return
        try:
            await connection.commit()
        except Exception as commit_error:  # noqa: BLE001
            # Whatever failed, the outcome of COMMIT is unknown: never acknowledge on it.
            state = str(translate_error(commit_error))
        except BaseException:
            await _discard(connection)
            raise
        else:
            await _release(connection)
            return
        await _discard(connection)
        error = StorageUnavailable(f"commit:{state}")
        _report(error)
        raise error


async def _connect(engine: AsyncEngine) -> AsyncConnection:
    """A pooled connection pinned to READ COMMITTED, whatever the engine or server default.

    The conditional UPDATEs re-read a row a concurrent COMMIT changed (§3.3); under
    REPEATABLE READ they would fail with 40001 instead.
    """
    try:
        connection = await engine.connect()
    except _DB_ERRORS as exc:
        error = translate_error(exc)
    else:
        try:
            return await connection.execution_options(isolation_level=ISOLATION_LEVEL)
        except _DB_ERRORS as exc:
            error = translate_error(exc)
        except BaseException:
            # Cancelled while pinning the level: hand the connection back, do not leak it.
            await _discard(connection)
            raise
        await _discard(connection)
    _report(error)
    raise error


class PgWorkerStorage:
    """:class:`~payments.application.ports.WorkerStorage` on a pooled engine of the worker role."""

    def __init__(
        self, engine: AsyncEngine, *, probe_timeout: float = PROBE_TIMEOUT_SECONDS
    ) -> None:
        self._engine = engine
        self._probe_timeout = probe_timeout

    async def probe(self) -> bool:
        """``SELECT 1`` through the pool within ``probe_timeout``: may consumption resume?

        Never raises (cancellation aside) and logs only a safe code: the subscriber calls it
        while paused after a RETRY and resumes on ``True``.
        """
        try:
            async with asyncio.timeout(self._probe_timeout):
                connection = await self._engine.connect()
                try:
                    await connection.execute(_PROBE)
                except BaseException:
                    await _discard(connection)
                    raise
                await _release(connection)
        except _DB_ERRORS as exc:
            code = str(translate_error(exc))
        except Exception as exc:  # noqa: BLE001 - a probe answers, it does not fail
            code = type(exc).__name__
        else:
            return True
        log.warning("storage.probe_failed", error_code=code)
        return False

    async def load_task(self, message_id: UUID) -> TaskSnapshot | None:
        statement = (
            sa.select(*_TASK_COLUMNS, *_PAYMENT_COLUMNS)
            .select_from(outbox.join(payments, _P.id == _O.payment_id))
            .where(_O.id == message_id)
        )
        connection = await _connect(self._engine)
        try:
            row = (await _execute(connection, statement)).mappings().first()
        except StorageUnavailable:
            await _discard(connection)
            raise
        except Exception:
            await _rollback(connection)
            raise
        except BaseException:
            # Cancelled mid-statement: the link's state is unknown, do not talk to it.
            await _discard(connection)
            raise
        await _release(connection)
        return None if row is None else TaskSnapshot(_task_of(row), _payment_of(row))

    def transaction(self) -> _TransactionScope:
        return _TransactionScope(self._engine)


def worker_engine(
    settings: WorkerSettings,
    password: SecretStr,
    *,
    application_name: str = APPLICATION_NAME,
    command_timeout: float = WORKER_COMMAND_TIMEOUT_SECONDS,
) -> AsyncEngine:
    """The worker's pooled engine (§2.2, §8.2): :func:`payments.db.session.database_engine`
    with the worker's application name and client-side bound. Does not connect."""
    return database_engine(
        settings, password, application_name=application_name, command_timeout=command_timeout
    )
