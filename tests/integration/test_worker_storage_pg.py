"""The PostgreSQL worker storage beyond the shared scenarios (spec §2.2, §4.3, §6.1, App. D).

Locks, timeouts, deadlocks, serialization failures, broken COMMITs, NOTIFY timing, refused
writes and the error vocabulary that decides RETRY versus HANDLER_ERROR upstream.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import traceback
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterator
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
from pydantic import SecretStr
from sqlalchemy import event, text
from sqlalchemy.engine import Connection
from sqlalchemy.util import await_only

from payments.application.ports import (
    GatewayRequest,
    NewOutboxRow,
    StorageConflict,
    StorageUnavailable,
    TaskSnapshot,
    WorkerStorage,
)
from payments.application.tasks import Disposition, TaskOutcome, new_row
from payments.db import worker_storage
from payments.db.worker_storage import APPLICATION_NAME, PgWorkerStorage, worker_engine
from payments.domain.constants import (
    DeliveryError,
    FailureCode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import GatewayUnavailableBeforeExecution
from payments.domain.transitions import (
    DeliveryDecision,
    PaymentState,
    ProcessDecision,
    ProcessOutcome,
    TaskVerdict,
    decide_delivery,
    decide_process,
)
from payments.observability import JsonFormatter
from tests.fakes import OutboxRecord
from tests.integration import pg as pg_support
from tests.integration.outbox_pg import (
    WORKER_ROLE_SETTINGS,
    OutboxDatabase,
    table_privileges,
)
from tests.integration.worker_pg import (
    PgHarness,
    last_row,
    make_worker,
    pg_harness,
    pg_settings,
    worker_database,
)

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]

PENDING = PaymentState(PaymentStatus.PENDING, None, 0, WebhookStatus.NOT_READY, 0, False)
FINAL_SCHEDULED = PaymentState(
    PaymentStatus.SUCCEEDED, None, 1, WebhookStatus.SCHEDULED, 0, True, has_schedule=True
)


@pytest.fixture(scope="module")
async def worker_db(pg_server: pg_support.PgServer) -> AsyncIterator[OutboxDatabase]:
    async with worker_database(pg_server) as db:
        yield db


@pytest.fixture
async def pg(worker_db: OutboxDatabase) -> AsyncIterator[PgHarness]:
    async with pg_harness(worker_db) as harness:
        yield harness


async def locked(pg: PgHarness, row: OutboxRecord) -> TaskSnapshot:
    async with pg.storage.transaction() as tx:
        snapshot = await tx.lock_task(row.message_id)
    assert snapshot is not None
    return snapshot


def success_rows(snapshot: TaskSnapshot, event_id: UUID) -> tuple[ProcessDecision, list[Any]]:
    decision = decide_process(PENDING, 1, ProcessOutcome.SUCCEEDED)
    rows = [
        new_row(task, source=snapshot.task, event_id=event_id, row_id=uuid.uuid7())
        for task in decision.tasks
    ]
    return decision, rows


type Step = Callable[[], Awaitable[object]]


async def record_success(
    storage: WorkerStorage,
    row: OutboxRecord,
    event_id: UUID,
    *,
    before_write: Step | None = None,
    after_write: Step | None = None,
) -> None:
    """T2 of a successful attempt 1, with optional interference around the write."""
    async with storage.transaction() as tx:
        snapshot = await tx.lock_task(row.message_id)
        assert snapshot is not None
        if before_write is not None:
            await before_write()
        decision, rows = success_rows(snapshot, event_id)
        await tx.record_process(snapshot.task, decision, event_id=event_id, rows=rows)
        if after_write is not None:
            await after_write()


async def unchanged(pg: PgHarness, row: OutboxRecord) -> None:
    payment = await pg.payment(row.payment_id)
    assert (payment.status, payment.process_attempts) == (PaymentStatus.PENDING, 0)
    assert (payment.event_id, payment.processed_at, payment.next_attempt_at) == (None, None, None)
    assert await pg.rows(row.payment_id) == [row]


# --- the role and the engine ------------------------------------------------------------


@pytest.mark.case("DB-07")
async def test_engine_runs_as_the_worker_role_with_its_timeouts(
    worker_db: OutboxDatabase, pg: PgHarness
) -> None:
    assert await table_privileges(pg.admin, worker_db.worker) == {
        "payments": {"SELECT", "INSERT", "UPDATE"},
        "outbox": {"SELECT", "INSERT", "UPDATE"},
        "alembic_version": {"SELECT"},
    }
    async with pg.engine.connect() as connection:
        for name, value in WORKER_ROLE_SETTINGS.items():
            assert (await connection.execute(text(f"SHOW {name}"))).scalar_one() == value
        assert (await connection.execute(text("SHOW transaction_isolation"))).scalar_one() == (
            "read committed"
        )
        assert (await connection.execute(text("SELECT current_user"))).scalar_one() == (
            worker_db.worker
        )
        for statement in ("DELETE FROM outbox", "TRUNCATE outbox", "DROP TABLE outbox"):
            with pytest.raises(Exception, match=r"permission denied|must be owner"):
                await connection.execute(text(statement))
            await connection.rollback()


async def test_default_application_name_and_pool_come_from_the_settings(
    worker_db: OutboxDatabase,
) -> None:
    settings = pg_settings(
        worker_db, worker_db.server.port, db_pool_size=2, db_pool_timeout_seconds=1.5
    )
    engine = worker_engine(settings, worker_db.worker_password)
    try:
        async with engine.connect() as connection:
            name = (await connection.execute(text("SHOW application_name"))).scalar_one()
        assert name == APPLICATION_NAME
        assert engine.pool.size() == 2  # type: ignore[attr-defined]
        assert engine.pool.timeout() == 1.5  # type: ignore[attr-defined]
    finally:
        await engine.dispose()


async def test_unknown_task_reads_and_locks_as_none(pg: PgHarness) -> None:
    await pg.add_payment()
    assert await pg.storage.load_task(uuid.uuid7()) is None
    async with pg.storage.transaction() as tx:
        assert await tx.lock_task(uuid.uuid7()) is None


async def test_load_task_reads_one_consistent_snapshot(pg: PgHarness) -> None:
    row = await pg.add_payment(simulate_decline=True)
    snapshot = await pg.storage.load_task(row.message_id)
    assert snapshot is not None
    assert snapshot.task.message_id == row.message_id
    assert snapshot.task.payload == row.payload
    assert (snapshot.task.handled, snapshot.task.available_in_future) == (False, False)
    assert snapshot.payment.simulate_decline is True
    assert snapshot.payment.state.process_attempts == 0
    await pg.postpone(row.message_id, 60)
    later = await pg.storage.load_task(row.message_id)
    assert later is not None
    assert later.task.available_in_future is True
    # Reads take no locks and leave no transaction open.
    assert await pg.sessions("idle in transaction") == []


# --- locks ------------------------------------------------------------------------------


async def test_lock_order_is_payment_then_task(pg: PgHarness) -> None:
    row = await pg.add_payment()
    blocker = await pg.database.admin()
    probe = await pg.database.admin()
    try:
        tx_blocker = blocker.transaction()
        await tx_blocker.start()
        await blocker.execute("SELECT 1 FROM payments WHERE id = $1 FOR UPDATE", row.payment_id)
        async with pg.storage.transaction() as tx:
            waiting = asyncio.create_task(tx.lock_task(row.message_id))
            await pg.wait_for_lock_wait()
            async with probe.transaction():
                await probe.execute(
                    "SELECT 1 FROM outbox WHERE id = $1 FOR UPDATE NOWAIT", row.message_id
                )
            await tx_blocker.commit()
            assert await waiting is not None
            # Now both rows are held by the handler.
            for table, key in (("payments", row.payment_id), ("outbox", row.message_id)):
                with pytest.raises(asyncpg.LockNotAvailableError):
                    async with probe.transaction():
                        await probe.execute(
                            f"SELECT 1 FROM {table} WHERE id = $1 FOR UPDATE NOWAIT",  # noqa: S608
                            key,
                        )
    finally:
        await probe.close()
        await blocker.close()


@pytest.mark.concurrency
@pytest.mark.case("ST-05")
async def test_two_handlers_race_for_one_task_and_only_one_applies(
    worker_db: OutboxDatabase,
) -> None:
    async with pg_harness(worker_db) as first, pg_harness(worker_db) as second:
        row = await first.add_payment()
        workers = [make_worker(first), make_worker(second)]
        both_charged = asyncio.Barrier(2)
        first_holds_locks = asyncio.Event()

        async def first_charge(_: GatewayRequest) -> None:
            await both_charged.wait()

        async def second_charge(_: GatewayRequest) -> None:
            # Both have read the task as due; the second commits only behind the first.
            await both_charged.wait()
            await first_holds_locks.wait()

        workers[0].gateway.before_charge = first_charge
        workers[1].gateway.before_charge = second_charge

        @event.listens_for(first.engine.sync_engine, "commit")
        def hold_commit(_: Connection) -> None:
            # T2 of the first handler is written and still open: let the second one queue on
            # its locks, and commit only once PostgreSQL shows it waiting.
            if not first_holds_locks.is_set():
                first_holds_locks.set()
                await_only(second.wait_for_lock_wait())

        outcomes = await asyncio.gather(*(w.run(row) for w in workers))
        assert sorted(o.reason for o in outcomes) == sorted(
            ["processed", TaskVerdict.ALREADY_HANDLED.value]
        )
        assert outcomes[0] == TaskOutcome.ack("processed", row.message_id)
        assert [len(w.gateway.requests) for w in workers] == [1, 1]
        payment = await first.payment(row.payment_id)
        assert (payment.status, payment.process_attempts) == (PaymentStatus.SUCCEEDED, 1)
        assert len(await first.rows(row.payment_id, TaskKind.WEBHOOK_SEND)) == 1
        assert first.write_count() + second.write_count() == 1


# --- broken transactions ----------------------------------------------------------------


async def terminate_own_backend(pg: PgHarness) -> None:
    [session] = await pg.sessions("idle in transaction")
    assert await pg.admin.fetchval("SELECT pg_terminate_backend($1, 5000)", session["pid"])


@pytest.mark.case("FLT-04", "ST-04")
async def test_backend_killed_before_commit_is_unavailable_and_writes_nothing(
    pg: PgHarness,
) -> None:
    row = await pg.add_payment()
    kill = lambda: terminate_own_backend(pg)  # noqa: E731
    with pytest.raises(StorageUnavailable, match=r"^commit:") as caught:
        await record_success(pg.storage, row, uuid.uuid7(), after_write=kill)
    assert caught.value.__context__ is None
    await unchanged(pg, row)
    assert await pg.notifications() == 0
    # The pool recovers: the next transaction works on a fresh connection.
    snapshot = await locked(pg, row)
    assert snapshot.task.handled is False


async def test_backend_killed_mid_transaction_fails_the_next_statement(pg: PgHarness) -> None:
    row = await pg.add_payment()
    kill = lambda: terminate_own_backend(pg)  # noqa: E731
    with pytest.raises(StorageUnavailable) as caught:
        await record_success(pg.storage, row, uuid.uuid7(), before_write=kill)
    assert str(caught.value) in {"server_shutdown", "connection_failed"}
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None
    await unchanged(pg, row)


@pytest.fixture
def json_log() -> Iterator[io.StringIO]:
    """Every log record of the run, rendered by the service's own JSON formatter."""
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(JsonFormatter("worker"))
    root = logging.getLogger()
    old_level = root.level
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    try:
        yield buffer
    finally:
        root.removeHandler(handler)
        root.setLevel(old_level)


async def test_failed_commit_never_leaks_sql_or_credentials(
    worker_db: OutboxDatabase, pg: PgHarness, json_log: io.StringIO
) -> None:
    row = await pg.add_payment()
    kill = lambda: terminate_own_backend(pg)  # noqa: E731
    # The writes went through; the backend dies before COMMIT is sent.
    with pytest.raises(StorageUnavailable, match=r"^commit:") as caught:
        await record_success(pg.storage, row, uuid.uuid7(), after_write=kill)
    assert any(s.lstrip().startswith("UPDATE payments") for s in pg.log.statements)
    await unchanged(pg, row)
    entries = [json.loads(line) for line in json_log.getvalue().splitlines()]
    [entry] = [e for e in entries if e.get("logger") == "payments.db.worker_storage"]
    assert entry["action"] == "storage.unavailable"
    assert entry["level"] == "WARNING"
    assert entry["error_code"] == str(caught.value)
    rendered = "".join(traceback.format_exception(caught.value))
    for secret in (
        "SELECT",
        "UPDATE",
        "FROM payments",
        worker_db.worker_password.get_secret_value(),
        worker_db.worker,
        worker_db.name,
        str(row.message_id),
        str(row.payment_id),
        "postgresql",
    ):
        assert secret not in rendered
        assert secret not in json_log.getvalue()
        assert secret not in repr(caught.value)


@pytest.mark.case("FLT-09")
async def test_lost_commit_reply_is_unavailable_but_durable(pg: PgHarness) -> None:
    row = await pg.add_payment()
    event_id = uuid.uuid7()
    pg.break_next_commit("lost_ack")
    with pytest.raises(StorageUnavailable, match=r"^commit:"):
        await record_success(pg.storage, row, event_id)
    assert pg.proxy.commits_swallowed == 1
    payment = await pg.payment(row.payment_id)
    assert (payment.status, payment.event_id) == (PaymentStatus.SUCCEEDED, event_id)
    assert await pg.notifications() == 1


async def deadlock_during(
    pg: PgHarness, row: OutboxRecord
) -> Callable[[], Coroutine[Any, Any, None]]:
    """Arrange a lock cycle with the handler's T2 and return a waiter for its other half.

    The other session takes the task first, then waits for the payment the handler holds.
    Its ``deadlock_timeout`` is long, so the handler's backend detects the cycle and is the
    one PostgreSQL aborts with 40P01.
    """
    other = await pg.database.admin()
    tx = other.transaction()
    await tx.start()
    await other.execute("SET LOCAL deadlock_timeout = '30s'")
    await other.execute("SELECT 1 FROM outbox WHERE id = $1 FOR UPDATE", row.message_id)

    async def close_cycle() -> None:
        try:
            await pg.wait_for_lock_wait()
            await other.execute("SELECT 1 FROM payments WHERE id = $1 FOR UPDATE", row.payment_id)
            await tx.rollback()
        finally:
            await other.close()

    return close_cycle


async def test_deadlock_is_unavailable_and_the_handler_retries(pg: PgHarness) -> None:
    worker = make_worker(pg)
    row = await pg.add_payment()
    pending: list[asyncio.Task[None]] = []

    async def arrange(_: GatewayRequest) -> None:
        close_cycle = await deadlock_during(pg, row)
        pending.append(asyncio.create_task(close_cycle()))

    worker.gateway.before_charge = arrange
    outcome = await worker.run(row)
    await asyncio.gather(*pending)
    assert outcome == TaskOutcome(Disposition.RETRY, "storage_unavailable", row.message_id)
    assert "40P01" in pg.log.sqlstates
    await unchanged(pg, row)
    worker.gateway.before_charge = None
    assert (await worker.run(row)).disposition is Disposition.ACK


async def test_transactions_run_in_read_committed_whatever_the_engine_says(
    pg: PgHarness,
) -> None:
    storage = PgWorkerStorage(pg.engine.execution_options(isolation_level="SERIALIZABLE"))
    levels: list[str] = []

    @event.listens_for(pg.engine.sync_engine, "before_cursor_execute")
    def before_execute(conn: Connection, *_: Any, **__: Any) -> None:
        if conn.info.pop("probing", False):
            return
        conn.info["probing"] = True
        try:
            levels.append(conn.exec_driver_sql("SHOW transaction_isolation").scalar_one())
        finally:
            conn.info.pop("probing", None)

    try:
        assert await storage.load_task(uuid.uuid7()) is None
        async with storage.transaction() as tx:
            assert await tx.lock_task(uuid.uuid7()) is None
    finally:
        event.remove(pg.engine.sync_engine, "before_cursor_execute", before_execute)
    assert levels
    assert set(levels) == {"read committed"}


async def test_serialization_failure_is_unavailable(
    pg: PgHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = await pg.add_payment()
    # 40001 needs a snapshot older than the statement; the adapter itself never asks for one.
    monkeypatch.setattr(worker_storage, "ISOLATION_LEVEL", "REPEATABLE READ")
    storage = PgWorkerStorage(pg.engine)
    writer = await pg.database.admin()
    try:
        tx_writer = writer.transaction()
        await tx_writer.start()
        await writer.execute("UPDATE payments SET updated_at = now() WHERE id = $1", row.payment_id)

        async def lock_behind_the_writer() -> None:
            async with storage.transaction() as tx:
                waiting = asyncio.create_task(tx.lock_task(row.message_id))
                await pg.wait_for_lock_wait()
                await tx_writer.commit()
                await waiting

        with pytest.raises(StorageUnavailable, match=r"^serialization_failure$"):
            await lock_behind_the_writer()
    finally:
        await writer.close()


@pytest.mark.parametrize(
    ("settings", "code"),
    [
        ({"lock_timeout": "200ms"}, "55P03"),
        ({"lock_timeout": "0", "statement_timeout": "200ms"}, "57014"),
    ],
)
async def test_lock_and_statement_timeouts_are_unavailable(
    worker_db: OutboxDatabase, settings: dict[str, str], code: str
) -> None:
    async with pg_harness(worker_db) as pg:
        for name, value in settings.items():
            pg.session_setting(name, value)
        worker = make_worker(pg)
        row = await pg.add_payment()
        blocker = await pg.database.admin()
        try:
            async with blocker.transaction():
                await blocker.execute(
                    "SELECT 1 FROM payments WHERE id = $1 FOR UPDATE", row.payment_id
                )
                outcome = await worker.run(row)
        finally:
            await blocker.close()
        assert outcome.disposition is Disposition.RETRY
        assert code in pg.log.sqlstates
        await unchanged(pg, row)


async def test_pool_exhaustion_is_unavailable(worker_db: OutboxDatabase) -> None:
    async with pg_harness(
        worker_db, db_pool_size=1, db_pool_max_overflow=0, db_pool_timeout_seconds=0.3
    ) as pg:
        row = await pg.add_payment()
        async with pg.storage.transaction() as tx:
            await tx.lock_task(row.message_id)
            started = asyncio.get_running_loop().time()
            with pytest.raises(StorageUnavailable, match=r"^pool_timeout$"):
                await pg.storage.load_task(row.message_id)
            assert asyncio.get_running_loop().time() - started < 2
        assert await pg.storage.load_task(row.message_id) is not None


async def test_unreachable_server_is_unavailable(pg: PgHarness) -> None:
    row = await pg.add_payment()
    await pg.engine.dispose()
    pg.outage(True)
    with pytest.raises(StorageUnavailable, match=r"^connection_failed$") as caught:
        await pg.storage.load_task(row.message_id)
    assert caught.value.__context__ is None
    with pytest.raises(StorageUnavailable, match=r"^connection_failed$"):
        await pg.storage.transaction().__aenter__()
    pg.outage(False)
    assert await pg.storage.load_task(row.message_id) is not None


async def test_silent_server_hits_the_client_bound(worker_db: OutboxDatabase) -> None:
    async with pg_harness(worker_db, command_timeout=0.5) as pg:
        row = await pg.add_payment()
        assert await pg.storage.load_task(row.message_id) is not None
        pg.proxy.stalled = True
        try:
            with pytest.raises(StorageUnavailable, match=r"^client_timeout$"):
                await pg.storage.load_task(row.message_id)
        finally:
            pg.proxy.stalled = False
        assert await pg.storage.load_task(row.message_id) is not None


async def test_wrong_password_is_unavailable(worker_db: OutboxDatabase) -> None:
    settings = pg_settings(worker_db, worker_db.server.port)
    engine = worker_engine(settings, SecretStr("0" * 64))
    try:
        with pytest.raises(StorageUnavailable, match=r"^auth_failed$"):
            await PgWorkerStorage(engine).load_task(uuid.uuid7())
    finally:
        await engine.dispose()


# --- NOTIFY -----------------------------------------------------------------------------


async def test_notify_is_delivered_on_commit_only(pg: PgHarness) -> None:
    row = await pg.add_payment()
    event_id = uuid.uuid7()
    async with pg.storage.transaction() as tx:
        snapshot = await tx.lock_task(row.message_id)
        assert snapshot is not None
        decision, rows = success_rows(snapshot, event_id)
        await tx.record_process(snapshot.task, decision, event_id=event_id, rows=rows)
        assert await pg.notifications() == 0  # issued, but held until COMMIT
    assert await pg.notifications() == 1


async def test_rolled_back_decision_notifies_nothing(pg: PgHarness) -> None:
    row = await pg.add_payment()
    event_id = uuid.uuid7()

    async def fail() -> None:
        raise RuntimeError("after the write")

    with pytest.raises(RuntimeError, match="after the write"):
        await record_success(pg.storage, row, event_id, after_write=fail)
    assert await pg.notifications() == 0
    await unchanged(pg, row)


async def test_delayed_rows_do_not_notify_and_ready_ones_notify_once(pg: PgHarness) -> None:
    worker = make_worker(pg, 500, 500, 500)

    async def down(_: GatewayRequest) -> None:
        raise GatewayUnavailableBeforeExecution("down")

    worker.gateway.before_charge = down
    row = await pg.add_payment()
    await worker.run(row)  # payment.process №2 in 2 s
    assert await pg.notifications() == 0
    await worker.drain()
    # №3 delayed, then payment.dead + webhook.send №1 (one NOTIFY for the transaction),
    # then webhook.send №2 and №3 delayed, then webhook.dead ready at once.
    assert await pg.notifications() == 2
    assert len(await pg.rows(row.payment_id)) == 8


# --- refused writes and conditional UPDATEs ---------------------------------------------


async def test_writes_are_refused_before_reaching_the_database(pg: PgHarness) -> None:
    row = await pg.add_payment()
    event_id = uuid.uuid7()
    async with pg.storage.transaction() as tx:
        snapshot = await tx.lock_task(row.message_id)
        assert snapshot is not None
        task = snapshot.task
        decision, rows = success_rows(snapshot, event_id)
        send: NewOutboxRow = rows[0]
        bad_payload = replace(send, payload={**send.payload, "x": 1})
        foreign = replace(send, request_id=uuid.uuid7())
        other_event = new_row(
            decision.tasks[0], source=task, event_id=uuid.uuid7(), row_id=uuid.uuid7()
        )
        sent = len(pg.log.statements)
        cases: list[tuple[ProcessDecision, UUID | None, list[NewOutboxRow], str]] = [
            (decision, event_id, [], "rows_differ_from_decision"),
            (decision, event_id, [bad_payload], "invalid_payload"),
            (decision, event_id, [foreign], "row_of_another_source"),
            (decision, event_id, [other_event], "foreign_event"),
            (decision, None, rows, "event_mismatch"),
            (
                ProcessDecision(
                    PaymentStatus.SUCCEEDED,
                    FailureCode.DECLINED,
                    1,
                    WebhookStatus.SCHEDULED,
                    True,
                    decision.tasks,
                ),
                event_id,
                rows,
                "invalid_target_state",
            ),
            (
                ProcessDecision(
                    PaymentStatus.SUCCEEDED, None, 1, WebhookStatus.SCHEDULED, True, ()
                ),
                event_id,
                [],
                "schedule_without_row",
            ),
            (
                ProcessDecision(
                    PaymentStatus.SUCCEEDED,
                    None,
                    2,
                    WebhookStatus.SCHEDULED,
                    True,
                    decision.tasks,
                ),
                event_id,
                rows,
                "task_mismatch",
            ),
        ]
        for bad_decision, bad_event, bad_rows, reason in cases:
            with pytest.raises(StorageConflict, match=rf"^{reason}$"):
                await tx.record_process(task, bad_decision, event_id=bad_event, rows=bad_rows)
        with pytest.raises(StorageConflict, match=r"^task_mismatch$"):
            await tx.record_delivery(
                task,
                decide_delivery(FINAL_SCHEDULED, 1, None),
                rows=[],
            )
        assert len(pg.log.statements) == sent
    await unchanged(pg, row)


async def test_write_without_lock_or_after_the_end_is_refused(pg: PgHarness) -> None:
    row = await pg.add_payment()
    snapshot = await pg.storage.load_task(row.message_id)
    assert snapshot is not None
    decision, rows = success_rows(snapshot, uuid.uuid7())
    event_id = UUID(rows[0].payload["event_id"])
    async with pg.storage.transaction() as tx:
        with pytest.raises(StorageConflict, match=r"^write_without_lock$"):
            await tx.record_process(snapshot.task, decision, event_id=event_id, rows=rows)
    with pytest.raises(StorageConflict, match=r"^transaction_finished$"):
        await tx.lock_task(row.message_id)
    with pytest.raises(StorageConflict, match=r"^transaction_finished$"):
        await tx.record_process(snapshot.task, decision, event_id=event_id, rows=rows)
    await unchanged(pg, row)


async def test_conditional_update_rejects_a_moved_counter(pg: PgHarness) -> None:
    row = await pg.add_payment()
    event_id = uuid.uuid7()
    # The counter moved (a valid pending state) while the task still says attempt 1.
    await pg.admin.execute("UPDATE payments SET process_attempts = 1 WHERE id = $1", row.payment_id)
    with pytest.raises(StorageConflict, match=r"^payment_state_changed$"):
        await record_success(pg.storage, row, event_id)
    payment = await pg.payment(row.payment_id)
    assert (payment.status, payment.event_id) == (PaymentStatus.PENDING, None)
    assert await pg.rows(row.payment_id) == [row]


@pytest.mark.case("ST-04")
async def test_outcome_fields_are_written_once(pg: PgHarness) -> None:
    worker = make_worker(pg, 503)
    row = await pg.add_payment()
    await worker.run(row)
    first = await pg.payment_row(row.payment_id)
    assert first["updated_at"] == first["processed_at"] == first["next_attempt_at"]
    # A forged second success for the same attempt cannot replace the event or its time.
    await pg.clear_handled(row.message_id)
    with pytest.raises(StorageConflict, match=r"^payment_state_changed$"):
        await record_success(pg.storage, row, uuid.uuid7())
    after = await pg.payment_row(row.payment_id)
    for name in ("event_id", "processed_at", "status", "amount", "updated_at"):
        assert after[name] == first[name]
    # Delivery after the outcome leaves every outcome column as it was.
    send = await last_row(pg, row.payment_id, TaskKind.WEBHOOK_SEND)
    await worker.run(send)
    delivered = await pg.payment_row(row.payment_id)
    for name in ("event_id", "processed_at", "status", "failure_code", "amount", "currency"):
        assert delivered[name] == first[name]
    assert delivered["last_webhook_error"] == DeliveryError.HTTP_5XX.value
    assert delivered["updated_at"] > first["updated_at"]


@pytest.mark.case("RET-02")
async def test_retry_delay_passes_on_the_database_clock(pg: PgHarness) -> None:
    worker = make_worker(pg)

    async def once(request: GatewayRequest) -> None:
        if request.attempt == 1:
            raise GatewayUnavailableBeforeExecution("down")

    worker.gateway.before_charge = once
    row = await pg.add_payment()
    await worker.run(row)
    second = await last_row(pg, row.payment_id, TaskKind.PAYMENT_PROCESS)
    assert 1.5 < await pg.lag(second) <= 2.0
    early = await worker.run(second)
    assert early.disposition is Disposition.QUARANTINE
    assert len(worker.gateway.requests) == 1
    await asyncio.sleep(await pg.lag(second) + 0.05)  # real time, no clock shifting
    assert (await worker.run(second)).reason == "processed"
    assert (await pg.payment(row.payment_id)).process_attempts == 2
    assert timedelta(seconds=2) == second.available_at - (await pg.row(row.message_id)).handled_at  # type: ignore[operator]


async def test_inconsistent_delivery_decisions_are_refused(pg: PgHarness) -> None:
    worker = make_worker(pg)
    row = await pg.add_payment()
    await worker.run(row)
    send = await last_row(pg, row.payment_id, TaskKind.WEBHOOK_SEND)
    before = await pg.payment_row(row.payment_id)
    async with pg.storage.transaction() as tx:
        snapshot = await tx.lock_task(send.message_id)
        assert snapshot is not None
        sent = len(pg.log.statements)
        for decision in (
            DeliveryDecision(WebhookStatus.DELIVERED, 1, False, None, ()),
            DeliveryDecision(WebhookStatus.DELIVERED, 1, True, DeliveryError.HTTP_5XX, ()),
            DeliveryDecision(WebhookStatus.RETRY, 1, False, None, ()),
        ):
            with pytest.raises(StorageConflict, match=r"^delivery_mismatch$"):
                await tx.record_delivery(snapshot.task, decision, rows=[])
        with pytest.raises(StorageConflict, match=r"^schedule_without_row$"):
            await tx.record_delivery(
                snapshot.task,
                DeliveryDecision(WebhookStatus.RETRY, 1, False, DeliveryError.TIMEOUT, ()),
                rows=[],
            )
        assert len(pg.log.statements) == sent
    assert await pg.payment_row(row.payment_id) == before


@pytest.mark.case("MQ-08")
async def test_probe_follows_the_database(worker_db: OutboxDatabase) -> None:
    async with pg_harness(worker_db, db_pool_size=1, db_pool_max_overflow=0) as pg:
        assert await pg.storage.probe() is True
        pg.outage(True)
        assert await pg.storage.probe() is False
        pg.outage(False)
        assert await pg.storage.probe() is True
        # A silent server: the probe gives up on time and leaks no pool slot.
        silent = PgWorkerStorage(pg.engine, probe_timeout=0.3)
        pg.proxy.stalled = True
        try:
            for _ in range(3):
                assert await silent.probe() is False
        finally:
            pg.proxy.stalled = False
        assert await pg.storage.probe() is True
        assert await pg.storage.load_task(uuid.uuid7()) is None


@pytest.mark.case("MQ-08")
async def test_argument_the_driver_cannot_encode_is_a_handler_error_not_a_retry(
    pg: PgHarness, json_log: io.StringIO
) -> None:
    """asyncpg refuses the argument before sending anything: a bug that repeats on every
    delivery. RETRY would pause, probe, resume and fetch it forever (§6.1); it has to reach the
    poison counter instead. asyncpg 0.32 raises its 22000 DataError here (the client-side
    DataError of older versions is an InterfaceError and is covered by the unit tests)."""
    row = await pg.add_payment()
    worker = make_worker(pg)

    def overflow(
        _conn: Connection, _cursor: Any, statement: str, parameters: Any, *_: Any
    ) -> tuple[str, Any]:
        if "FROM outbox JOIN payments" in statement:
            # An integer far beyond any column where the task id goes.
            parameters = (2**40, *tuple(parameters)[1:])
        return statement, parameters

    event.listen(pg.engine.sync_engine, "before_cursor_execute", overflow, retval=True)
    try:
        outcome = await worker.run(row)
    finally:
        event.remove(pg.engine.sync_engine, "before_cursor_execute", overflow)
    assert outcome.disposition is Disposition.HANDLER_ERROR
    entries = [json.loads(line) for line in json_log.getvalue().splitlines()]
    [entry] = [e for e in entries if e.get("logger") == "payments.db.worker_storage"]
    assert (entry["action"], entry["level"]) == ("storage.conflict", "ERROR")
    assert entry["error_code"] == "DataError:22000"
    assert not any(e.get("action") == "task.storage_unavailable" for e in entries)
    assert str(2**40) not in json_log.getvalue()
    # Nothing was written and the pooled connection is still usable.
    await unchanged(pg, row)
    assert (await worker.run(row)).disposition is Disposition.ACK


@pytest.mark.case("MQ-08")
async def test_statement_made_stale_by_a_migration_is_a_retry_once(
    pg: PgHarness, json_log: io.StringIO
) -> None:
    """DDL from another process (the ``migrate`` service) changes the result type of a
    statement the pooled connection has prepared: its next execution fails once with 0A000.
    SQLAlchemy clears its statement caches on that error, so it is transient (a RETRY of the
    message), and the redelivery is served by a freshly prepared statement."""
    row = await pg.add_payment()
    assert await pg.storage.load_task(row.message_id) is not None
    await pg.admin.execute("ALTER TABLE payments ALTER COLUMN currency TYPE text")
    try:
        with pytest.raises(StorageUnavailable, match=r"^stale_statement$"):
            await pg.storage.load_task(row.message_id)
        snapshot = await pg.storage.load_task(row.message_id)
        assert snapshot is not None
        assert snapshot.payment.currency == "RUB"
    finally:
        await pg.engine.dispose()
        await pg.admin.execute("ALTER TABLE payments ALTER COLUMN currency TYPE varchar(3)")
    entries = [json.loads(line) for line in json_log.getvalue().splitlines()]
    [entry] = [e for e in entries if e.get("logger") == "payments.db.worker_storage"]
    assert (entry["action"], entry["level"]) == ("storage.unavailable", "WARNING")
    assert entry["error_code"] == "stale_statement"
