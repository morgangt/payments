"""OB-13: ``LISTEN outbox_ready`` wakes the Publisher at once; polling covers a lost LISTEN.

A small loop stands in for the Publisher of task 4.4: it sleeps on :class:`Wakeup`, then
drains the outbox through :class:`OutboxStore` and marks every claimed row published (the
broker is not part of this test). The LISTEN connection is the real one from
:func:`listen_connector`, killed with ``pg_terminate_backend``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from uuid import UUID

import asyncpg
import pytest

from payments.db.listen import (
    APPLICATION_NAME,
    CHANNEL,
    Connect,
    ListenConnection,
    OutboxListener,
    WakeReason,
    Wakeup,
    listen_connector,
)
from payments.db.outbox import OutboxStore
from payments.settings import WorkerSettings
from tests.integration.outbox_pg import (
    OutboxDatabase,
    insert_task,
    outbox_database,
    postgres_server,
    terminate,
)

pytestmark = [pytest.mark.integration, pytest.mark.case("OB-13"), pytest.mark.timeout(120)]

NO_POLL = 3600.0  # "stopped" polling: only a notification can wake the loop in time
FAST_POLL = 0.2
LATENCY_LIMIT = 1.0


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
def connect(database: OutboxDatabase) -> Connect:
    settings = WorkerSettings(
        db_host=database.server.host,
        db_port=database.server.port,
        db_name=database.name,
        db_user=database.worker,
    )
    return listen_connector(settings, database.worker_password)


@dataclass
class Publisher:
    """The 4.4 loop reduced to wake → drain → mark published."""

    store: OutboxStore
    wakeup: Wakeup
    published: dict[UUID, float] = field(default_factory=dict)
    reasons: list[WakeReason] = field(default_factory=list)
    sleeping: bool = False

    def has(self, task_id: UUID) -> Callable[[], bool]:
        return lambda: task_id in self.published

    @property
    def idle(self) -> bool:
        """Drained and asleep with no wake-up queued: the next wake has a new reason."""
        return self.sleeping and not self.wakeup.pending

    async def run(self) -> None:
        while True:
            self.sleeping = True
            reason = await self.wakeup.wait()
            self.sleeping = False
            self.reasons.append(reason)
            while (task := await self.store.claim_next()) is not None:
                assert await self.store.mark_published(task.lease)
                self.published[task.outbox_id] = time.monotonic()


@contextlib.asynccontextmanager
async def running(*coroutines: Awaitable[None]) -> AsyncIterator[None]:
    tasks = [asyncio.ensure_future(coroutine) for coroutine in coroutines]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def until(condition: Callable[[], bool], what: str) -> float:
    started = time.monotonic()
    try:
        async with asyncio.timeout(10):
            while not condition():
                await asyncio.sleep(0.005)
    except TimeoutError:
        raise AssertionError(f"timed out waiting for {what}") from None
    return time.monotonic() - started


async def notify(admin: asyncpg.Connection, payload: str = "") -> None:
    await admin.execute("SELECT pg_notify($1, $2)", CHANNEL, payload)


async def listen_backends(admin: asyncpg.Connection) -> int:
    count = await admin.fetchval(
        "SELECT count(*) FROM pg_stat_activity"
        " WHERE datname = current_database() AND application_name = $1",
        APPLICATION_NAME,
    )
    return int(count)


async def test_notification_publishes_without_waiting_for_the_poll(
    database: OutboxDatabase, admin: asyncpg.Connection, connect: Connect
) -> None:
    engine = database.worker_engine()
    wakeup = Wakeup(NO_POLL)
    listener = OutboxListener(connect, wakeup)
    publisher = Publisher(OutboxStore(engine, lease_seconds=30), wakeup)
    try:
        async with running(listener.run(), publisher.run()):
            await until(lambda: listener.connected, "LISTEN")
            await until(lambda: len(publisher.reasons) >= 1, "the catch-up wake-up")
            assert await listen_backends(admin) == 1
            for round_ in range(5):
                # T1 of the API: COMMIT, then NOTIFY.
                task_id = await insert_task(admin)
                sent = time.monotonic()
                await notify(admin)
                await until(publisher.has(task_id), f"row {round_}")
                assert publisher.published[task_id] - sent < LATENCY_LIMIT
            assert set(publisher.reasons) == {WakeReason.NOTIFY}
            published = await admin.fetchval(
                "SELECT count(*) FROM outbox WHERE published_at IS NOT NULL"
            )
            assert published == 5
    finally:
        await engine.dispose()


async def test_notify_inside_a_transaction_wakes_after_commit(
    database: OutboxDatabase, admin: asyncpg.Connection, connect: Connect
) -> None:
    wakeup = Wakeup(NO_POLL)
    listener = OutboxListener(connect, wakeup)
    async with running(listener.run()):
        await until(lambda: listener.connected, "LISTEN")
        await wakeup.wait()
        transaction = admin.transaction()
        await transaction.start()
        await notify(admin)
        await asyncio.sleep(0.2)
        assert not wakeup.pending
        await transaction.commit()
        await until(lambda: wakeup.pending, "the committed notification")


async def test_untrusted_payload_is_only_a_wake_up_signal(
    database: OutboxDatabase,
    admin: asyncpg.Connection,
    connect: Connect,
    caplog: pytest.LogCaptureFixture,
) -> None:
    wakeup = Wakeup(NO_POLL)
    listener = OutboxListener(connect, wakeup)
    caplog.set_level(logging.DEBUG)
    async with running(listener.run()):
        await until(lambda: listener.connected, "LISTEN")
        await wakeup.wait()
        for payload in ('{"id": "not-a-row"}', "'; DROP TABLE outbox; --", "x" * 7999):
            await notify(admin, payload)
            await until(lambda: wakeup.pending, "a wake-up")
            assert await wakeup.wait() is WakeReason.NOTIFY
        assert listener.connected
    assert "DROP TABLE" not in caplog.text
    assert await admin.fetchval("SELECT to_regclass('outbox') IS NOT NULL")


async def test_polling_publishes_while_listen_is_down_then_listen_returns(
    database: OutboxDatabase, admin: asyncpg.Connection, connect: Connect
) -> None:
    reconnect_allowed = asyncio.Event()
    reconnect_allowed.set()

    async def gated_connect() -> ListenConnection:
        if not reconnect_allowed.is_set():
            raise ConnectionRefusedError("listen is kept down by the test")
        return await connect()

    async def quick_sleep(delay: float) -> None:
        await asyncio.sleep(delay / 10)

    engine = database.worker_engine()
    wakeup = Wakeup(FAST_POLL)
    listener = OutboxListener(gated_connect, wakeup, sleep=quick_sleep)
    publisher = Publisher(OutboxStore(engine, lease_seconds=30), wakeup)
    try:
        async with running(listener.run(), publisher.run()):
            await until(lambda: listener.connected, "LISTEN")
            # The catch-up drain after connecting may still run (its first claim opens a pool
            # connection); rows inserted meanwhile would be published by it, not by polling.
            await until(lambda: publisher.idle, "the catch-up drain")

            reconnect_allowed.clear()
            assert await terminate(admin, APPLICATION_NAME) == 1
            await until(lambda: not listener.connected, "the loss to be noticed")
            assert await listen_backends(admin) == 0
            # A wake-up queued before the loss (a NOTIFY just before it, or the drain it
            # started) must be recorded before the count, or it would land among the polls.
            await until(lambda: publisher.idle, "the publisher to settle")
            woken_before = len(publisher.reasons)

            # Rows written without anyone listening (and without NOTIFY at all).
            rows = [await insert_task(admin) for _ in range(3)]
            await notify(admin)  # lost: nobody listens
            await until(lambda: all(r in publisher.published for r in rows), "polling")
            # Nothing but the poll timer could have woken the loop since LISTEN was lost.
            woken_since = publisher.reasons[woken_before:]
            assert woken_since
            assert set(woken_since) == {WakeReason.POLL}
            assert not listener.connected

            reconnect_allowed.set()
            await until(lambda: listener.connected, "LISTEN to come back")
            assert await listen_backends(admin) == 1
    finally:
        await engine.dispose()


async def test_reconnected_listen_wakes_at_once_again(
    database: OutboxDatabase, admin: asyncpg.Connection, connect: Connect
) -> None:
    reconnect_allowed = asyncio.Event()
    reconnect_allowed.set()

    async def gated_connect() -> ListenConnection:
        if not reconnect_allowed.is_set():
            raise ConnectionRefusedError("listen is kept down by the test")
        return await connect()

    async def quick_sleep(delay: float) -> None:
        await asyncio.sleep(delay / 10)

    engine = database.worker_engine()
    wakeup = Wakeup(NO_POLL)
    listener = OutboxListener(gated_connect, wakeup, sleep=quick_sleep)
    publisher = Publisher(OutboxStore(engine, lease_seconds=30), wakeup)
    try:
        async with running(listener.run(), publisher.run()):
            await until(lambda: listener.connected, "LISTEN")
            for _ in range(2):
                await until(lambda: publisher.idle, "the previous drain")
                reconnect_allowed.clear()
                assert await terminate(admin, APPLICATION_NAME) == 1
                await until(lambda: not listener.connected, "the loss")
                # A row committed while nobody listened: the reconnect itself wakes the loop.
                # Held down until the row is committed; otherwise a fast reconnect could wake
                # the loop before the row exists and, without polling, it would never be seen.
                missed = await insert_task(admin)
                reconnect_allowed.set()
                await until(lambda: listener.connected, "the reconnect")
                await until(publisher.has(missed), "the catch-up")

            task_id = await insert_task(admin)
            sent = time.monotonic()
            await notify(admin)
            await until(lambda: task_id in publisher.published, "the notified row")
            assert publisher.published[task_id] - sent < LATENCY_LIMIT
            assert WakeReason.POLL not in publisher.reasons
    finally:
        await engine.dispose()


async def test_listen_survives_a_database_that_is_briefly_unreachable(
    database: OutboxDatabase, admin: asyncpg.Connection, connect: Connect
) -> None:
    # The worker role is locked out for a moment: every reconnect fails with a server error
    # until it is allowed back, and the listener keeps retrying with its backoff.
    async def quick_sleep(delay: float) -> None:
        await asyncio.sleep(delay / 20)

    wakeup = Wakeup(NO_POLL)
    listener = OutboxListener(connect, wakeup, sleep=quick_sleep)
    role = '"' + database.worker + '"'
    async with running(listener.run()):
        await until(lambda: listener.connected, "LISTEN")
        await admin.execute(f"ALTER ROLE {role} NOLOGIN")
        try:
            await terminate(admin, APPLICATION_NAME)
            await until(lambda: not listener.connected, "the loss")
            await asyncio.sleep(0.5)
            assert not listener.connected
        finally:
            await admin.execute(f"ALTER ROLE {role} LOGIN")
        await until(lambda: listener.connected, "the reconnect")
        await wakeup.wait()
        await notify(admin)
        await until(lambda: wakeup.pending, "a wake-up")
