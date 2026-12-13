"""The Publisher loop against PostgreSQL 17 and RabbitMQ 4 (spec §5.3, §6.4; plan 4.4, 4.5).

Real :class:`OutboxStore` leases on the worker role, a real confirmed publishing channel with
``on_return_raises`` and a fresh vhost per test. Broken routes are made the way an operator
would break them: an unbound queue, a broker outage (a relay that stops relaying; the stopped
broker application on a Docker host).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
from aio_pika.abc import AbstractIncomingMessage, AbstractRobustConnection, DeliveryMode
from sqlalchemy.ext.asyncio import AsyncEngine

from payments.adapters import rabbit
from payments.db.listen import OutboxListener, Wakeup, listen_connector
from payments.db.outbox import Lease, OutboxStorageError, OutboxStore, StorageErrorCode
from payments.db.session import WORKER_COMMAND_TIMEOUT_SECONDS, database_engine
from payments.domain.constants import TaskKind
from payments.domain.messages import build_envelope
from payments.settings import WorkerSettings
from payments.worker.publisher import Outcome, Publisher
from tests.integration.outbox_pg import (
    OutboxDatabase,
    insert_payment,
    insert_task,
    outbox_database,
    outbox_row,
    postgres_server,
)
from tests.integration.rabbit_support import BrokerOutage, Outage, RabbitServer

pytestmark = [pytest.mark.integration, pytest.mark.timeout(180)]

PUBLISH_TIMEOUT = 2.0
LEASE_SECONDS = 12
FAST_POLL = 0.05
NO_POLL = 3600.0
LOGGER = "payments.worker.publisher"


# --- fixtures -----------------------------------------------------------------------------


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


def worker_db_settings(database: OutboxDatabase) -> WorkerSettings:
    return WorkerSettings(
        db_host=database.server.host,
        db_port=database.server.port,
        db_name=database.name,
        db_user=database.worker,
    )


@pytest.fixture
async def engines(database: OutboxDatabase) -> AsyncIterator[Callable[[], AsyncEngine]]:
    """Engines built like the worker's own (pool, timeouts, hidden parameters)."""
    created: list[AsyncEngine] = []

    def make() -> AsyncEngine:
        engine = database_engine(
            worker_db_settings(database),
            database.worker_password,
            application_name="payments-it-publisher",
            command_timeout=WORKER_COMMAND_TIMEOUT_SECONDS,
        )
        created.append(engine)
        return engine

    try:
        yield make
    finally:
        for engine in created:
            await engine.dispose()


type MakePublisher = Callable[..., Awaitable[Publisher]]


@pytest.fixture
async def make_publisher(
    engines: Callable[[], AsyncEngine], topology: AbstractRobustConnection
) -> AsyncIterator[MakePublisher]:
    """A Publisher with its own engine and its own confirmed channel, like a worker process."""
    channels: list[rabbit.ConfirmedPublisher] = []

    async def make(
        *,
        poll: float = FAST_POLL,
        heal: bool = True,
        wakeup: Wakeup | None = None,
        connection: AbstractRobustConnection | None = None,
    ) -> Publisher:
        store = OutboxStore(engines(), lease_seconds=LEASE_SECONDS)
        broker = connection or topology
        channel = await rabbit.ConfirmedPublisher.open(broker, PUBLISH_TIMEOUT)
        channels.append(channel)

        async def declare() -> None:
            await rabbit.declare_topology(broker)

        return Publisher(
            store,
            channel,
            wakeup or Wakeup(poll),
            publish_timeout=PUBLISH_TIMEOUT,
            heal_topology=declare if heal else None,
        )

    try:
        yield make
    finally:
        for channel in channels:
            await channel.close()


@contextlib.asynccontextmanager
async def running(*publishers: Publisher) -> AsyncIterator[None]:
    tasks = [asyncio.create_task(publisher.run()) for publisher in publishers]
    try:
        yield
    finally:
        for publisher in publishers:
            await publisher.stop(grace_seconds=PUBLISH_TIMEOUT + 2)
        for task in tasks:
            error = None if task.cancelled() else task.exception()
            if error is not None:
                raise error


# --- helpers ------------------------------------------------------------------------------


async def eventually[T](
    probe: Callable[[], Awaitable[T]], accept: Callable[[T], bool], seconds: float
) -> T:
    deadline = time.monotonic() + seconds
    while True:
        value = await probe()
        if accept(value):
            return value
        assert time.monotonic() < deadline, f"condition not met within {seconds} s: {value!r}"
        await asyncio.sleep(0.05)


async def published(admin: asyncpg.Connection, task_id: UUID, seconds: float) -> dict[str, Any]:
    return await eventually(
        lambda: outbox_row(admin, task_id), lambda row: row["published_at"] is not None, seconds
    )


async def drain_queue(
    connection: AbstractRobustConnection, queue_name: str
) -> list[AbstractIncomingMessage]:
    channel = await connection.channel()
    try:
        queue = await channel.get_queue(queue_name, ensure=False)
        messages: list[AbstractIncomingMessage] = []
        while (message := await queue.get(no_ack=True, fail=False, timeout=5)) is not None:
            messages.append(message)
        return messages
    finally:
        await channel.close()


async def make_due(admin: asyncpg.Connection, task_id: UUID) -> None:
    await admin.execute("UPDATE outbox SET publish_after = available_at WHERE id = $1", task_id)


async def unbind(connection: AbstractRobustConnection, queue: str, route: rabbit.Route) -> None:
    channel = await connection.channel()
    try:
        bound = await channel.get_queue(queue, ensure=False)
        await bound.unbind(route.exchange, route.routing_key)
    finally:
        await channel.close()


async def bind(connection: AbstractRobustConnection, queue: str, route: rabbit.Route) -> None:
    channel = await connection.channel()
    try:
        bound = await channel.get_queue(queue, ensure=False)
        await bound.bind(route.exchange, route.routing_key)
    finally:
        await channel.close()


async def insert_dead_task(admin: asyncpg.Connection) -> UUID:
    """A ``payment.dead`` row as T2 writes it on the third technical failure."""
    payment_id = await insert_payment(admin)
    task_id = uuid.uuid7()
    payload = build_envelope(
        kind=TaskKind.PAYMENT_DEAD,
        message_id=str(task_id),
        payment_id=str(payment_id),
        attempt=3,
        reason="processing_exhausted",
        source_message_id=str(uuid.uuid7()),
    ).model_dump(mode="json")
    await admin.execute(
        """
        INSERT INTO outbox (id, payment_id, kind, attempt, payload, request_id, created_at,
            available_at, publish_attempts, publish_after)
        VALUES ($1, $2, 'payment.dead', 3, $3::jsonb, $4, now(), now(), 0, now())
        """,
        task_id,
        payment_id,
        json.dumps(payload),
        uuid.uuid7(),
    )
    return task_id


def assert_task_message(message: AbstractIncomingMessage, row: dict[str, Any]) -> None:
    """§5.2: the stored envelope byte for byte and the AMQP properties of the row."""
    envelope = build_envelope(
        kind=TaskKind(row["kind"]),
        message_id=str(row["id"]),
        payment_id=str(row["payment_id"]),
        attempt=row["attempt"],
        **{k: v for k, v in json.loads(row["payload"]).items() if k in _OPTIONAL},
    )
    assert message.body == envelope.to_bytes()
    assert json.loads(message.body) == json.loads(row["payload"])
    assert message.content_type == "application/json"
    assert message.delivery_mode == DeliveryMode.PERSISTENT
    assert message.message_id == str(row["id"])
    assert message.correlation_id == str(row["payment_id"])
    assert message.type == row["kind"]
    assert message.headers == {"x-request-id": str(row["request_id"])}


_OPTIONAL = frozenset({"event_id", "reason", "source_message_id"})


# --- success ------------------------------------------------------------------------------


@pytest.mark.case("OB-07")
async def test_ack_marks_published_and_the_message_lands_in_the_work_queue(
    admin: asyncpg.Connection, topology: AbstractRobustConnection, make_publisher: MakePublisher
) -> None:
    task_id = await insert_task(admin)
    payment_before = await admin.fetchrow("SELECT * FROM payments")
    publisher = await make_publisher()
    async with running(publisher):
        row = await published(admin, task_id, 10)
    assert row["lease_token"] is None
    assert row["lease_until"] is None
    assert row["last_publish_error"] is None
    assert row["publish_attempts"] == 1
    assert row["attempt"] == 1
    assert row["handled_at"] is None
    [message] = await drain_queue(topology, rabbit.QUEUE_WORK)
    assert_task_message(message, row)
    assert await drain_queue(topology, rabbit.QUEUE_DLQ) == []
    assert await admin.fetchrow("SELECT * FROM payments") == payment_before


async def test_drains_every_due_row_and_leaves_future_rows(
    admin: asyncpg.Connection, topology: AbstractRobustConnection, make_publisher: MakePublisher
) -> None:
    due = [await insert_task(admin) for _ in range(5)]
    future = await insert_task(admin, available_in=timedelta(hours=1))
    publisher = await make_publisher()
    async with running(publisher):
        for task_id in due:
            await published(admin, task_id, 10)
    assert (await outbox_row(admin, future))["published_at"] is None
    messages = await drain_queue(topology, rabbit.QUEUE_WORK)
    # Claim order is publish_after, available_at, id: the UUIDv7 insertion order here.
    assert [m.message_id for m in messages] == [str(task_id) for task_id in due]


# --- basic.return (plan 4.5) --------------------------------------------------------------


@pytest.mark.case("OB-08")
async def test_removed_binding_returns_and_never_marks_published(
    admin: asyncpg.Connection, topology: AbstractRobustConnection, make_publisher: MakePublisher
) -> None:
    """The broker confirms the publish, but ``basic.return`` makes it a failure (§5.3)."""
    await unbind(topology, rabbit.QUEUE_WORK, rabbit.WORK_ROUTE)
    task_id = await insert_task(admin)
    publisher = await make_publisher(heal=False)

    assert await publisher.step() is Outcome.FAILED
    row = await outbox_row(admin, task_id)
    assert row["published_at"] is None
    assert row["last_publish_error"] == "publish_returned"
    assert row["lease_token"] is None
    assert row["publish_attempts"] == 1
    assert row["attempt"] == 1
    assert 0.9 < row["publish_in"] <= 1.25  # min(60, 2^0) s plus at most 250 ms of jitter
    assert await drain_queue(topology, rabbit.QUEUE_WORK) == []
    # Not due before publish_after: the next step finds nothing.
    assert await publisher.step() is Outcome.IDLE

    # The operator restores the binding; the row goes out with the same message_id.
    await bind(topology, rabbit.QUEUE_WORK, rabbit.WORK_ROUTE)
    await make_due(admin, task_id)
    assert await publisher.step() is Outcome.PUBLISHED
    row = await outbox_row(admin, task_id)
    assert row["published_at"] is not None
    assert row["last_publish_error"] is None
    assert row["publish_attempts"] == 2
    [message] = await drain_queue(topology, rabbit.QUEUE_WORK)
    assert_task_message(message, row)


@pytest.mark.case("OB-08")
async def test_removed_binding_is_declared_again_by_the_loop(
    admin: asyncpg.Connection,
    topology: AbstractRobustConnection,
    make_publisher: MakePublisher,
    rabbit_server: RabbitServer,
    vhost: str,
) -> None:
    """After a return the loop re-declares the topology and the backoff retry succeeds."""
    work_binding = (rabbit.EXCHANGE_COMMANDS, rabbit.QUEUE_WORK, rabbit.ROUTING_KEY_WORK)
    await unbind(topology, rabbit.QUEUE_WORK, rabbit.WORK_ROUTE)
    assert work_binding not in rabbit_server.bindings(vhost)
    task_id = await insert_task(admin)
    publisher = await make_publisher()
    async with running(publisher):
        failed = await eventually(
            lambda: outbox_row(admin, task_id),
            lambda row: row["last_publish_error"] == "publish_returned",
            10,
        )
        assert failed["published_at"] is None
        row = await published(admin, task_id, 10)
    assert row["publish_attempts"] == 2
    assert work_binding in rabbit_server.bindings(vhost)
    [message] = await drain_queue(topology, rabbit.QUEUE_WORK)
    assert message.message_id == str(task_id)


@pytest.mark.case("OB-12")
async def test_dead_row_waits_for_a_broken_dlq_route_and_lands_after_repair(
    admin: asyncpg.Connection, topology: AbstractRobustConnection, make_publisher: MakePublisher
) -> None:
    await unbind(topology, rabbit.QUEUE_DLQ, rabbit.DEAD_ROUTE)
    task_id = await insert_dead_task(admin)
    publisher = await make_publisher(heal=False)
    for _ in range(3):
        assert await publisher.step() is Outcome.FAILED
        row = await outbox_row(admin, task_id)
        assert row["published_at"] is None
        assert row["last_publish_error"] == "publish_returned"
        await make_due(admin, task_id)
    row = await outbox_row(admin, task_id)
    assert row["publish_attempts"] == 3
    assert row["attempt"] == 3  # the business attempt is never touched
    assert await drain_queue(topology, rabbit.QUEUE_DLQ) == []

    await bind(topology, rabbit.QUEUE_DLQ, rabbit.DEAD_ROUTE)
    assert await publisher.step() is Outcome.PUBLISHED
    row = await outbox_row(admin, task_id)
    assert row["published_at"] is not None
    [message] = await drain_queue(topology, rabbit.QUEUE_DLQ)
    assert_task_message(message, row)
    assert message.type == "payment.dead"
    assert await drain_queue(topology, rabbit.QUEUE_WORK) == []


async def test_missing_exchange_is_declared_again_and_published(
    admin: asyncpg.Connection, topology: AbstractRobustConnection, make_publisher: MakePublisher
) -> None:
    channel = await topology.channel()
    await channel.exchange_delete(rabbit.EXCHANGE_DEAD)
    await channel.close()
    task_id = await insert_dead_task(admin)
    publisher = await make_publisher()
    async with running(publisher):
        await eventually(
            lambda: outbox_row(admin, task_id),
            lambda row: row["last_publish_error"] == "publish_no_exchange",
            10,
        )
        row = await published(admin, task_id, 15)
    assert row["publish_attempts"] >= 2
    [message] = await drain_queue(topology, rabbit.QUEUE_DLQ)
    assert message.message_id == str(task_id)


# --- broker outage ------------------------------------------------------------------------


@pytest.mark.case("OB-02")
async def test_broker_down_rows_wait_with_backoff_and_go_out_after_recovery(
    admin: asyncpg.Connection,
    topology: AbstractRobustConnection,
    make_publisher: MakePublisher,
    broker_outage: BrokerOutage,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="payments.worker.publisher")
    connection = await rabbit.connect(
        broker_outage.settings, broker_outage.password, name="it-outage", reconnect_interval=0.2
    )
    try:
        await _broker_down_then_recovered(
            admin,
            topology,
            await make_publisher(connection=connection),
            broker_outage.down,
            caplog,
        )
    finally:
        await connection.close()


async def _broker_down_then_recovered(
    admin: asyncpg.Connection,
    topology: AbstractRobustConnection,
    publisher: Publisher,
    broker_down: Outage,
    caplog: pytest.LogCaptureFixture,
) -> None:
    payment_before: asyncpg.Record | None = None
    async with running(publisher):
        async with broker_down():
            task_id = await insert_task(admin)
            payment_before = await admin.fetchrow("SELECT * FROM payments")
            failed = await eventually(
                lambda: outbox_row(admin, task_id),
                lambda row: row["publish_attempts"] >= 2,
                30,
            )
            assert failed["published_at"] is None
            assert failed["last_publish_error"] in {"broker_unavailable", "publish_timeout"}
            assert failed["attempt"] == 1
        row = await published(admin, task_id, 60)
    assert row["last_publish_error"] is None
    assert row["attempt"] == 1
    assert await admin.fetchrow("SELECT * FROM payments") == payment_before
    messages = await drain_queue(topology, rabbit.QUEUE_WORK)
    # A timed-out publish may still have been queued: duplicates carry the same id (§5.3).
    assert messages
    assert {m.message_id for m in messages} == {str(task_id)}
    codes = [
        getattr(record, "fields", {}).get("error_code")
        for record in caplog.records
        if record.msg == "publisher.publish_failed"
    ]
    # The outage is a transport failure, never an unexpected error of the loop.
    assert codes
    assert set(codes) <= {"broker_unavailable", "publish_timeout"}
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR and r.name == LOGGER]


class LosesTheMarkOnce(OutboxStore):
    """The database goes away right after the confirm: ``published_at`` is never written."""

    lost = False

    async def mark_published(self, lease: Lease) -> bool:
        if not self.lost:
            self.lost = True
            raise OutboxStorageError(StorageErrorCode.CONNECTION)
        return await super().mark_published(lease)


@pytest.mark.case("FLT-02")
async def test_confirm_without_published_at_is_republished_with_the_same_id(
    admin: asyncpg.Connection,
    topology: AbstractRobustConnection,
    engines: Callable[[], AsyncEngine],
) -> None:
    task_id = await insert_task(admin)
    channel = await rabbit.ConfirmedPublisher.open(topology, PUBLISH_TIMEOUT)
    store = LosesTheMarkOnce(engines(), lease_seconds=LEASE_SECONDS)
    publisher = Publisher(
        store,
        channel,
        Wakeup(FAST_POLL),
        publish_timeout=PUBLISH_TIMEOUT,
    )
    try:
        assert await publisher.step() is Outcome.STORAGE_DOWN
        row = await outbox_row(admin, task_id)
        assert row["published_at"] is None
        assert row["lease_token"] is not None  # still leased: nothing else touches it
        assert await publisher.step() is Outcome.IDLE
        # The lease runs out (OB-05); the next claim publishes the same message again.
        await admin.execute(
            "UPDATE outbox SET lease_until = now() - interval '1 millisecond' WHERE id = $1",
            task_id,
        )
        assert await publisher.step() is Outcome.PUBLISHED
    finally:
        await channel.close()
    row = await outbox_row(admin, task_id)
    assert row["published_at"] is not None
    assert row["publish_attempts"] == 2
    assert row["last_publish_error"] is None
    first, second = await drain_queue(topology, rabbit.QUEUE_WORK)
    assert first.message_id == second.message_id == str(task_id)
    assert first.body == second.body


# --- concurrency and wake-up --------------------------------------------------------------


@pytest.mark.case("OB-03")
async def test_two_publishers_never_publish_the_same_row_twice(
    admin: asyncpg.Connection, topology: AbstractRobustConnection, make_publisher: MakePublisher
) -> None:
    task_ids = [await insert_task(admin) for _ in range(40)]
    first, second = await make_publisher(), await make_publisher()
    async with running(first, second):
        await eventually(
            lambda: admin.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL"),
            lambda count: count == 0,
            30,
        )
    attempts = await admin.fetch("SELECT publish_attempts FROM outbox")
    assert {row["publish_attempts"] for row in attempts} == {1}
    messages = await drain_queue(topology, rabbit.QUEUE_WORK)
    ids = [m.message_id for m in messages]
    assert len(ids) == len(set(ids)) == len(task_ids)
    assert set(ids) == {str(task_id) for task_id in task_ids}


@pytest.mark.case("OB-13")
async def test_notify_wakes_the_publisher_without_waiting_for_the_poll(
    admin: asyncpg.Connection,
    database: OutboxDatabase,
    topology: AbstractRobustConnection,
    make_publisher: MakePublisher,
) -> None:
    wakeup = Wakeup(NO_POLL)
    connect = listen_connector(worker_db_settings(database), database.worker_password)
    listener = OutboxListener(connect, wakeup)
    publisher = await make_publisher(wakeup=wakeup)
    listening = asyncio.create_task(listener.run())
    try:
        async with running(publisher):
            await eventually(
                lambda: asyncio.sleep(0, listener.connected), lambda connected: connected, 10
            )
            await asyncio.sleep(0.1)  # the wake-up of the (re)connect has been consumed
            started = time.monotonic()
            async with admin.transaction():
                task_id = await insert_task(admin)
                await admin.execute("NOTIFY outbox_ready")
            await published(admin, task_id, 5)
            assert time.monotonic() - started < 2.0
    finally:
        listening.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await listening
    [message] = await drain_queue(topology, rabbit.QUEUE_WORK)
    assert message.message_id == str(task_id)


async def test_heartbeat_moves_while_idle(make_publisher: MakePublisher) -> None:
    publisher = await make_publisher()
    async with running(publisher):
        first = await eventually(
            lambda: asyncio.sleep(0, publisher.last_heartbeat), lambda t: t is not None, 5
        )
        assert first is not None
        await eventually(
            lambda: asyncio.sleep(0, publisher.last_heartbeat),
            lambda t: t is not None and t > first,
            5,
        )
