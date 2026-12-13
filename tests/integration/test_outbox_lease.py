"""Outbox leases against PostgreSQL 17 with migration 0001 and the worker role (spec §5.3).

Each test starts from empty tables. Several :class:`OutboxStore` instances on separate engines
stand for separate Publisher processes.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import traceback
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Protocol
from uuid import UUID

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from payments.db.outbox import (
    ClaimedTask,
    CorruptTask,
    Lease,
    OutboxStorageError,
    OutboxStore,
    PublishFailure,
    StorageErrorCode,
)
from tests.integration.outbox_pg import (
    WORKER_ROLE_SETTINGS,
    OutboxDatabase,
    insert_payment,
    insert_task,
    outbox_database,
    outbox_row,
    postgres_server,
    table_privileges,
)

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]

LEASE_SECONDS = 30


class StoreFactory(Protocol):
    def __call__(self, lease_seconds: int = LEASE_SECONDS, jitter: int = 0) -> OutboxStore: ...


@pytest.fixture(scope="module")
async def database() -> AsyncIterator[OutboxDatabase]:
    async with postgres_server() as server, outbox_database(server) as db:
        yield db


@pytest.fixture
async def admin(database: OutboxDatabase) -> AsyncIterator[asyncpg.Connection]:
    connection = await database.admin()
    await connection.execute("TRUNCATE outbox, payments")
    try:
        yield connection
    finally:
        await connection.close()


@pytest.fixture
async def engines(database: OutboxDatabase) -> AsyncIterator[list[AsyncEngine]]:
    created: list[AsyncEngine] = []
    try:
        yield created
    finally:
        for engine in created:
            await engine.dispose()


@pytest.fixture
def make_store(database: OutboxDatabase, engines: list[AsyncEngine]) -> StoreFactory:
    def make(lease_seconds: int = LEASE_SECONDS, jitter: int = 0) -> OutboxStore:
        engine = database.worker_engine()
        engines.append(engine)
        return OutboxStore(engine, lease_seconds=lease_seconds, jitter_ms=lambda: jitter)

    return make


async def claim(store: OutboxStore) -> ClaimedTask:
    task = await store.claim_next()
    assert task is not None
    return task


async def expire_lease(admin: asyncpg.Connection, task_id: UUID) -> None:
    await admin.execute(
        "UPDATE outbox SET lease_until = now() - interval '1 millisecond' WHERE id = $1", task_id
    )


async def make_due(admin: asyncpg.Connection, task_id: UUID) -> None:
    await admin.execute("UPDATE outbox SET publish_after = available_at WHERE id = $1", task_id)


# --- the harness itself --------------------------------------------------------------------


async def test_worker_role_has_only_the_spec_privileges(
    database: OutboxDatabase, admin: asyncpg.Connection
) -> None:
    grants = await table_privileges(admin, database.worker)
    assert grants == {
        "payments": {"SELECT", "INSERT", "UPDATE"},
        "outbox": {"SELECT", "INSERT", "UPDATE"},
        "alembic_version": {"SELECT"},
    }
    engine = database.worker_engine()
    try:
        async with engine.connect() as connection:
            for name, value in WORKER_ROLE_SETTINGS.items():
                shown = (await connection.execute(text(f"SHOW {name}"))).scalar_one()
                assert shown == value
            with pytest.raises(Exception, match="permission denied"):
                await connection.execute(text("DELETE FROM outbox"))
    finally:
        await engine.dispose()


# --- OB-03: concurrent Publishers ----------------------------------------------------------


@pytest.mark.concurrency
@pytest.mark.case("OB-03")
@pytest.mark.parametrize("round_", [1, 2, 3])
async def test_concurrent_publishers_never_share_a_row(
    admin: asyncpg.Connection, make_store: StoreFactory, round_: int
) -> None:
    publishers, rows = 6, 60
    payment_id = await insert_payment(admin)
    expected: set[UUID] = set()
    for _ in range(rows // 3):
        # Three rows per payment at most (UNIQUE (payment_id, kind, attempt)).
        for attempt in (1, 2, 3):
            expected.add(await insert_task(admin, payment_id=payment_id, attempt=attempt))
        payment_id = await insert_payment(admin)
    stores = [make_store() for _ in range(publishers)]
    barrier = asyncio.Barrier(publishers)

    async def drain(store: OutboxStore) -> list[ClaimedTask]:
        await barrier.wait()
        taken: list[ClaimedTask] = []
        while (task := await store.claim_next()) is not None:
            taken.append(task)
            await asyncio.sleep(0)
        return taken

    results = await asyncio.gather(*(drain(store) for store in stores))
    claimed = [task.outbox_id for taken in results for task in taken]
    assert len(claimed) == len(set(claimed)) == rows
    assert set(claimed) == expected
    tokens = [task.lease.token for taken in results for task in taken]
    assert len(set(tokens)) == rows
    leased = await admin.fetch("SELECT id, lease_token, publish_attempts FROM outbox")
    by_id = {task.outbox_id: task for taken in results for task in taken}
    for row in leased:
        assert row["lease_token"] == by_id[row["id"]].lease.token
        assert row["publish_attempts"] == 1


@pytest.mark.concurrency
@pytest.mark.case("OB-03")
async def test_a_locked_row_does_not_block_the_others(
    database: OutboxDatabase, admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    first = await insert_task(admin)
    second = await insert_task(admin)
    store = make_store()
    blocker = await database.admin()
    try:
        transaction = blocker.transaction()
        await transaction.start()
        await blocker.execute("SELECT 1 FROM outbox WHERE id = $1 FOR UPDATE", first)
        started = time.monotonic()
        task = await claim(store)
        assert task.outbox_id == second
        assert time.monotonic() - started < 1.0  # far below lock_timeout: nobody waited
        assert await store.claim_next() is None
        await transaction.rollback()
    finally:
        await blocker.close()
    assert (await claim(store)).outbox_id == first


@pytest.mark.case("OB-03")
async def test_an_active_lease_is_not_taken_over(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin)
    owner, other = make_store(), make_store()
    task = await claim(owner)
    assert await other.claim_next() is None
    row = await outbox_row(admin, task_id)
    assert row["lease_token"] == task.lease.token
    assert LEASE_SECONDS - 2 < row["lease_in"] <= LEASE_SECONDS
    assert row["publish_attempts"] == 1


# --- OB-04: due and delayed rows, order ----------------------------------------------------


@pytest.mark.case("OB-04")
async def test_future_rows_wait_and_ready_rows_pass(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    later = await insert_task(admin, available_in=timedelta(seconds=30))
    backed_off = await insert_task(
        admin, available_in=timedelta(seconds=-5), publish_after_in=timedelta(seconds=30)
    )
    ready = await insert_task(admin)
    store = make_store()
    assert (await claim(store)).outbox_id == ready
    assert await store.claim_next() is None
    for task_id in (later, backed_off):
        row = await outbox_row(admin, task_id)
        assert row["lease_token"] is None
        assert row["publish_attempts"] == 0


@pytest.mark.case("OB-04")
async def test_delayed_row_is_claimed_once_due(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin, available_in=timedelta(milliseconds=300))
    store = make_store()
    assert await store.claim_next() is None
    await asyncio.sleep(0.4)
    assert (await claim(store)).outbox_id == task_id


@pytest.mark.case("OB-04")
async def test_rows_are_claimed_by_publish_after_then_available_at_then_id(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    # Inserted in an order that differs from the expected claim order.
    c = await insert_task(admin, available_in=timedelta(seconds=-10))
    a = await insert_task(
        admin, available_in=timedelta(seconds=-30), publish_after_in=timedelta(seconds=-20)
    )
    d = await insert_task(
        admin, available_in=timedelta(seconds=-40), publish_after_in=timedelta(seconds=-5)
    )
    b1 = await insert_task(admin, available_in=timedelta(seconds=-15))
    b2 = await insert_task(admin, available_in=timedelta(seconds=-15))
    await admin.execute(
        "UPDATE outbox SET available_at = (SELECT available_at FROM outbox WHERE id = $1),"
        " publish_after = (SELECT publish_after FROM outbox WHERE id = $1) WHERE id = $2",
        b1,
        b2,
    )
    # publish_after: a -20, b1/b2 -15 (tie broken by id), c -10, d -5.
    store = make_store()
    order = [(await claim(store)).outbox_id for _ in range(5)]
    assert order == [a, *sorted([b1, b2]), c, d]
    assert await store.claim_next() is None


async def test_published_or_handled_rows_are_never_claimed(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    published = await insert_task(admin)
    handled = await insert_task(admin)
    await admin.execute("UPDATE outbox SET published_at = now() WHERE id = $1", published)
    await admin.execute("UPDATE outbox SET handled_at = now() WHERE id = $1", handled)
    assert await make_store().claim_next() is None


# --- OB-05: crash after the lease commit -------------------------------------------------


@pytest.mark.case("OB-05")
async def test_expired_lease_is_reclaimed_by_another_publisher(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin)
    crashed, survivor = make_store(lease_seconds=1), make_store()
    first = await claim(crashed)
    # The crashed Publisher never finishes; until the lease runs out nobody else may publish.
    assert await survivor.claim_next() is None
    await asyncio.sleep(1.1)
    second = await claim(survivor)
    assert second.outbox_id == task_id
    assert second.lease.token != first.lease.token
    assert second.lease.publish_attempts == 2
    assert second.body == first.body  # the same message_id and envelope on every retry
    row = await outbox_row(admin, task_id)
    assert row["lease_token"] == second.lease.token
    assert row["publish_attempts"] == 2


# --- OB-06: a stale holder cannot finish a newer lease -----------------------------------


@pytest.mark.concurrency
@pytest.mark.case("OB-06")
async def test_stale_token_changes_nothing(
    admin: asyncpg.Connection, make_store: StoreFactory, caplog: pytest.LogCaptureFixture
) -> None:
    task_id = await insert_task(admin)
    old_holder, new_holder = make_store(), make_store()
    stale = await claim(old_holder)
    await expire_lease(admin, task_id)
    current = await claim(new_holder)
    before = await outbox_row(admin, task_id)

    caplog.set_level(logging.INFO, logger="payments.db.outbox")
    assert await old_holder.mark_published(stale.lease) is False
    assert await old_holder.record_failure(stale.lease, PublishFailure.NACK) is None
    assert await old_holder.release(stale.lease) is False
    assert await old_holder.extend_lease(stale.lease) is False
    after = await outbox_row(admin, task_id)
    assert {k: v for k, v in after.items() if k not in {"publish_in", "lease_in"}} == {
        k: v for k, v in before.items() if k not in {"publish_in", "lease_in"}
    }
    assert after["lease_token"] == current.lease.token
    lost = [r for r in caplog.records if r.msg == "outbox.lease_lost"]
    assert [r.fields["reason"] for r in lost] == [  # type: ignore[attr-defined]
        "mark_published",
        "record_failure",
        "release",
        "extend_lease",
    ]

    assert await new_holder.mark_published(current.lease) is True
    done = await outbox_row(admin, task_id)
    assert done["published_at"] is not None
    assert (done["lease_token"], done["lease_until"]) == (None, None)


@pytest.mark.case("OB-06")
async def test_forged_token_or_wrong_row_changes_nothing(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin)
    other_id = await insert_task(admin)
    store = make_store()
    task = await claim(store)
    assert task.outbox_id == task_id
    forged = Lease(task_id, uuid.uuid7(), task.lease.publish_attempts)
    misdirected = Lease(other_id, task.lease.token, task.lease.publish_attempts)
    for lease in (forged, misdirected):
        assert await store.mark_published(lease) is False
        assert await store.record_failure(lease, PublishFailure.TIMEOUT) is None
    assert (await outbox_row(admin, task_id))["lease_token"] == task.lease.token
    assert (await outbox_row(admin, other_id))["publish_attempts"] == 0


async def test_finished_lease_cannot_be_reused(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin)
    store = make_store()
    task = await claim(store)
    assert await store.mark_published(task.lease) is True
    assert await store.mark_published(task.lease) is False
    assert await store.record_failure(task.lease, PublishFailure.TIMEOUT) is None
    row = await outbox_row(admin, task_id)
    assert row["last_publish_error"] is None
    assert row["publish_attempts"] == 1


# --- closing updates -------------------------------------------------------------------------


async def test_published_row_clears_lease_and_last_error(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin)
    store = make_store()
    failed = await claim(store)
    await store.record_failure(failed.lease, PublishFailure.RETURNED)
    await make_due(admin, task_id)
    task = await claim(store)
    assert await store.mark_published(task.lease) is True
    row = await outbox_row(admin, task_id)
    assert row["published_at"] is not None
    assert row["lease_token"] is None
    assert row["lease_until"] is None
    assert row["last_publish_error"] is None
    assert row["handled_at"] is None
    assert row["publish_attempts"] == 2
    assert await store.claim_next() is None


async def test_handled_row_still_records_its_confirm(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    # The consumer may commit handled_at before the Publisher records the confirm (§4.2).
    task_id = await insert_task(admin)
    store = make_store()
    task = await claim(store)
    await admin.execute("UPDATE outbox SET handled_at = now() WHERE id = $1", task_id)
    assert await store.mark_published(task.lease) is True
    row = await outbox_row(admin, task_id)
    assert row["published_at"] is not None
    assert row["handled_at"] is not None


async def test_release_makes_the_row_due_again_at_once(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin)
    store = make_store()
    before = await outbox_row(admin, task_id)
    task = await claim(store)
    assert await store.release(task.lease) is True
    row = await outbox_row(admin, task_id)
    assert (row["lease_token"], row["lease_until"]) == (None, None)
    assert row["publish_after"] == before["publish_after"]
    assert row["last_publish_error"] is None
    again = await claim(make_store())
    assert again.outbox_id == task_id
    assert again.lease.publish_attempts == 2


async def test_extend_lease_moves_the_deadline_forward(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin)
    store = make_store(lease_seconds=20)
    task = await claim(store)
    await admin.execute(
        "UPDATE outbox SET lease_until = now() + interval '1 second' WHERE id = $1", task_id
    )
    assert await store.extend_lease(task.lease) is True
    row = await outbox_row(admin, task_id)
    assert 18 < row["lease_in"] <= 20
    assert row["lease_token"] == task.lease.token
    assert row["publish_attempts"] == 1


# --- OB-10: transport backoff ------------------------------------------------------------


@pytest.mark.case("OB-10")
async def test_failure_moves_publish_after_by_the_backoff(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin)
    store = make_store(jitter=250)
    task = await claim(store)
    delay = await store.record_failure(task.lease, PublishFailure.TIMEOUT)
    assert delay == 1.25
    row = await outbox_row(admin, task_id)
    assert (row["lease_token"], row["lease_until"]) == (None, None)
    assert row["last_publish_error"] == "publish_timeout"
    assert row["published_at"] is None
    assert 1.0 < row["publish_in"] <= 1.25
    # Not due before publish_after, due after it.
    assert await store.claim_next() is None
    await asyncio.sleep(1.3)
    again = await claim(store)
    assert again.outbox_id == task_id
    assert again.lease.publish_attempts == 2


@pytest.mark.case("OB-10")
async def test_many_failures_respect_the_cap_and_keep_business_counters(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    task_id = await insert_task(admin)
    payment_before = await admin.fetchrow("SELECT * FROM payments")
    store = make_store(jitter=7)
    delays: list[float] = []
    failures = list(PublishFailure)
    for n in range(1, 11):
        task = await claim(store)
        assert task.lease.publish_attempts == n
        started = time.monotonic()
        delay = await store.record_failure(task.lease, failures[n % len(failures)])
        assert delay is not None
        delays.append(delay)
        row = await outbox_row(admin, task_id)
        # publish_in is read later than publish_after was written, by less than this took
        # (a few ms, more under coverage in qa).
        elapsed = time.monotonic() - started
        assert delay - elapsed - 0.001 < row["publish_in"] <= delay
        assert row["last_publish_error"] == failures[n % len(failures)].value
        await make_due(admin, task_id)
    assert delays == [1.007, 2.007, 4.007, 8.007, 16.007, 32.007, 60.007, 60.007, 60.007, 60.007]
    row = await outbox_row(admin, task_id)
    assert row["attempt"] == 1
    assert row["publish_attempts"] == 10
    assert await admin.fetchrow("SELECT * FROM payments") == payment_before


async def test_corrupt_payload_is_parked_with_a_backoff(
    admin: asyncpg.Connection, make_store: StoreFactory, caplog: pytest.LogCaptureFixture
) -> None:
    good = await insert_task(admin, available_in=timedelta(seconds=-1))
    payment_id = await insert_payment(admin)
    task_id = uuid.uuid7()
    # Passes ck_payload_ids but carries a key the envelope does not have.
    payload = {
        "version": 1,
        "message_id": str(task_id),
        "payment_id": str(payment_id),
        "kind": "payment.process",
        "attempt": 1,
        "webhook_url": "https://attacker.example/",
    }
    await admin.execute(
        """
        INSERT INTO outbox (id, payment_id, kind, attempt, payload, request_id, created_at,
            available_at, publish_attempts, publish_after)
        VALUES ($1, $2, 'payment.process', 1, $3::jsonb, $4, now(), now() - interval '1 minute',
            0, now() - interval '1 minute')
        """,
        task_id,
        payment_id,
        json.dumps(payload),
        uuid.uuid7(),
    )
    store = make_store()
    caplog.set_level(logging.INFO, logger="payments.db.outbox")
    with pytest.raises(CorruptTask) as caught:
        await store.claim_next()
    assert caught.value.outbox_id == task_id
    row = await outbox_row(admin, task_id)
    assert row["last_publish_error"] == "invalid_task"
    assert row["lease_token"] is None
    assert row["publish_in"] > 0.9
    assert "attacker" not in caplog.text
    # The corrupt row does not hold up the queue.
    assert (await claim(store)).outbox_id == good


async def test_backlog_reports_due_rows_and_the_oldest_age(
    admin: asyncpg.Connection, make_store: StoreFactory
) -> None:
    store = make_store()
    empty = await store.backlog()
    assert (empty.count, empty.oldest_age_seconds) == (0, 0.0)
    await insert_task(admin, available_in=timedelta(seconds=-90))
    await insert_task(admin)
    await insert_task(admin, available_in=timedelta(seconds=60))
    published = await insert_task(admin, available_in=timedelta(seconds=-300))
    await admin.execute("UPDATE outbox SET published_at = now() WHERE id = $1", published)
    backlog = await store.backlog()
    assert backlog.count == 2
    assert 90 <= backlog.oldest_age_seconds < 95
    delayed = await claim(store)
    assert delayed.delayed
    assert 90 <= delayed.overdue_seconds < 95
    assert not (await claim(store)).delayed


# --- storage errors ----------------------------------------------------------------------


async def test_lock_timeout_surfaces_as_a_typed_error(
    database: OutboxDatabase, admin: asyncpg.Connection
) -> None:
    task_id = await insert_task(admin)
    engine = create_async_engine(
        database.url(database.worker, database.worker_password),
        hide_parameters=True,
        connect_args={"server_settings": {"lock_timeout": "200ms"}},
    )
    store = OutboxStore(engine, lease_seconds=LEASE_SECONDS)
    blocker = await database.admin()
    try:
        task = await claim(store)
        transaction = blocker.transaction()
        await transaction.start()
        # The consumer's lock on the row (§6.1 step 4) while the Publisher closes its lease.
        await blocker.execute("SELECT 1 FROM outbox WHERE id = $1 FOR UPDATE", task_id)
        with pytest.raises(OutboxStorageError) as caught:
            await store.mark_published(task.lease)
        assert caught.value.code is StorageErrorCode.LOCK_TIMEOUT
        assert str(caught.value) == "db_lock_timeout"
        assert caught.value.__cause__ is None
        await transaction.rollback()
        # Nothing was half-applied, and the lease still finishes afterwards.
        assert (await outbox_row(admin, task_id))["published_at"] is None
        assert await store.mark_published(task.lease) is True
    finally:
        await blocker.close()
        await engine.dispose()


async def test_unreachable_database_surfaces_as_a_typed_error(
    database: OutboxDatabase,
) -> None:
    url: URL = database.url(database.worker, database.worker_password).set(port=1)
    engine = create_async_engine(url, hide_parameters=True)
    store = OutboxStore(engine, lease_seconds=LEASE_SECONDS)
    try:
        with pytest.raises(OutboxStorageError) as caught:
            await store.claim_next()
        assert caught.value.code is StorageErrorCode.CONNECTION
        assert database.worker_password.get_secret_value() not in repr(caught.value)
    finally:
        await engine.dispose()


async def test_wrong_password_is_a_storage_error_without_details(
    database: OutboxDatabase,
) -> None:
    url = database.url(database.worker, database.migrator_password)
    engine = create_async_engine(url, hide_parameters=True)
    store = OutboxStore(engine, lease_seconds=LEASE_SECONDS)
    try:
        with pytest.raises(OutboxStorageError) as caught:
            await store.backlog()
        assert caught.value.code is StorageErrorCode.AUTH
        # The whole traceback, chained exceptions included: the server's message names the
        # role, the DSN names the password.
        rendered = "".join(traceback.format_exception(caught.value))
        for detail in (
            database.worker,
            database.migrator_password.get_secret_value(),
            "password authentication",
        ):
            assert detail not in rendered
    finally:
        await engine.dispose()
