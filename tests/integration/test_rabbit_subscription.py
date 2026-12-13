"""FastStream subscription with manual ACK on a real broker (spike 0.1, spec §6.1)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from uuid import uuid4

import aio_pika
import pytest
from aio_pika.abc import AbstractRobustConnection
from aiormq.exceptions import ChannelNotFoundEntity
from faststream.rabbit import RabbitBroker, RabbitMessage

from payments.adapters import rabbit
from payments.settings import WorkerSettings
from tests.integration.rabbit_support import RabbitServer

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]

type Action = Callable[[RabbitMessage], Awaitable[None]]


async def _leave(_message: RabbitMessage) -> None:
    return None


@dataclass
class Recorder:
    """Handler that records deliveries and settles them with a configurable action."""

    action: Action = _leave
    deliveries: list[tuple[bytes, bool]] = field(default_factory=list)
    arrived: asyncio.Event = field(default_factory=asyncio.Event)

    async def __call__(self, message: RabbitMessage) -> None:
        self.deliveries.append((bytes(message.body), bool(message.raw_message.redelivered)))
        self.arrived.set()
        await self.action(message)

    async def wait(self, count: int, seconds: float = 10) -> None:
        deadline = time.monotonic() + seconds
        while len(self.deliveries) < count:
            assert time.monotonic() < deadline, self.deliveries
            self.arrived.clear()
            try:
                await asyncio.wait_for(self.arrived.wait(), 0.2)
            except TimeoutError:
                continue


@asynccontextmanager
async def _running(
    settings: WorkerSettings, server: RabbitServer, recorder: Recorder
) -> AsyncIterator[RabbitBroker]:
    broker = rabbit.create_broker(settings, server.password)
    rabbit.subscribe_work_queue(broker, recorder)
    await broker.start()
    try:
        yield broker
    finally:
        await broker.stop()


async def _send(connection: AbstractRobustConnection, *bodies: bytes) -> None:
    publisher = await rabbit.ConfirmedPublisher.open(connection, publish_timeout=5)
    for body in bodies:
        await publisher.publish(rabbit.WORK_ROUTE, aio_pika.Message(body, message_id=str(uuid4())))
    await publisher.close()


def _counts(server: RabbitServer, vhost: str, queue: str = "payments.new") -> tuple[int, int]:
    row = server.queues(vhost)[queue]
    return row["messages_ready"], row["messages_unacknowledged"]


async def _eventually(check: Callable[[], bool], seconds: float = 10) -> None:
    deadline = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.1)


async def test_malformed_body_reaches_raw_handler_and_stays_unacked(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    recorder = Recorder()
    async with _running(worker_settings, rabbit_server, recorder):
        await _send(topology, b"{not json")
        await recorder.wait(1)
        await asyncio.sleep(0.3)
        assert recorder.deliveries == [(b"{not json", False)]
        assert _counts(rabbit_server, vhost) == (0, 1)
    # Stopping the broker closes the channel: the unacked delivery goes back to the queue.
    assert _counts(rabbit_server, vhost) == (1, 0)

    async def ack(message: RabbitMessage) -> None:
        await message.ack()

    recorder = Recorder(action=ack)
    async with _running(worker_settings, rabbit_server, recorder):
        await recorder.wait(1)
        await _eventually(lambda: _counts(rabbit_server, vhost) == (0, 0))
    assert recorder.deliveries == [(b"{not json", True)]


async def test_malformed_json_body_is_not_decoded_before_the_handler(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    """With ``content_type=application/json`` FastStream's default decoder would parse the
    body and fail before the handler runs; the delivery would then never be settled."""

    async def ack(message: RabbitMessage) -> None:
        await message.ack()

    recorder = Recorder(action=ack)
    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    await publisher.publish(
        rabbit.WORK_ROUTE,
        aio_pika.Message(b"{not json", message_id=str(uuid4()), content_type="application/json"),
    )
    await publisher.close()
    async with _running(worker_settings, rabbit_server, recorder):
        await recorder.wait(1)
        await _eventually(lambda: _counts(rabbit_server, vhost) == (0, 0))
    assert recorder.deliveries == [(b"{not json", False)]


async def test_handler_exception_neither_acks_nor_requeues(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    async def explode(_message: RabbitMessage) -> None:
        raise RuntimeError("handler bug")

    recorder = Recorder(action=explode)
    async with _running(worker_settings, rabbit_server, recorder):
        await _send(topology, b"first", b"second")
        await recorder.wait(1)
        await asyncio.sleep(0.5)
        # prefetch=1: the failed delivery stays unacked and blocks the next one.
        assert recorder.deliveries == [(b"first", False)]
        assert _counts(rabbit_server, vhost) == (1, 1)
    assert _counts(rabbit_server, vhost) == (2, 0)


async def test_ack_settles_once(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    async def ack_twice(message: RabbitMessage) -> None:
        await message.ack()
        await message.ack()  # ignored by aio-pika: a second basic.ack would close the channel

    recorder = Recorder(action=ack_twice)
    async with _running(worker_settings, rabbit_server, recorder):
        await _send(topology, b"one", b"two")
        await recorder.wait(2)
        await _eventually(lambda: _counts(rabbit_server, vhost) == (0, 0))
    assert recorder.deliveries == [(b"one", False), (b"two", False)]


async def test_nack_without_requeue_is_not_dead_lettered(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    """No DLX on payments.new: the application alone decides what reaches payments.dlq."""

    async def drop(message: RabbitMessage) -> None:
        await message.nack(requeue=False)

    recorder = Recorder(action=drop)
    async with _running(worker_settings, rabbit_server, recorder):
        await _send(topology, b"dropped")
        await recorder.wait(1)
        await _eventually(lambda: _counts(rabbit_server, vhost) == (0, 0))
    assert _counts(rabbit_server, vhost, "payments.dlq") == (0, 0)


async def test_reject_with_requeue_redelivers_with_flag(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    async def first_reject_then_ack(message: RabbitMessage) -> None:
        if message.raw_message.redelivered:
            await message.ack()
        else:
            await message.reject(requeue=True)

    recorder = Recorder(action=first_reject_then_ack)
    async with _running(worker_settings, rabbit_server, recorder):
        await _send(topology, b"again")
        await recorder.wait(2)
        await _eventually(lambda: _counts(rabbit_server, vhost) == (0, 0))
    assert recorder.deliveries == [(b"again", False), (b"again", True)]


async def test_connection_loss_requeues_and_subscription_recovers(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    async def ack_redelivered(message: RabbitMessage) -> None:
        if message.raw_message.redelivered:
            await message.ack()

    recorder = Recorder(action=ack_redelivered)
    async with _running(worker_settings, rabbit_server, recorder):
        await _send(topology, b"in flight")
        await recorder.wait(1)
        rabbit_server.close_connections(vhost)
        await recorder.wait(2, seconds=20)
        await _eventually(lambda: _counts(rabbit_server, vhost) == (0, 0))
    assert recorder.deliveries == [(b"in flight", False), (b"in flight", True)]


async def test_subscription_requires_declared_queue(
    rabbit_server: RabbitServer, worker_settings: WorkerSettings
) -> None:
    """The subscriber only checks the queue passively; it never creates it with defaults."""
    broker = rabbit.create_broker(worker_settings, rabbit_server.password)
    rabbit.subscribe_work_queue(broker, Recorder())
    try:
        with pytest.raises(ChannelNotFoundEntity):
            await broker.start()
    finally:
        await broker.stop()
