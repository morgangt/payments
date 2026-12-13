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
from faststream.rabbit.subscriber import RabbitSubscriber

from payments.adapters import rabbit
from payments.settings import WorkerSettings
from tests.integration.rabbit_support import BrokerOutage, RabbitServer

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]

type Action = Callable[[RabbitMessage], Awaitable[None]]

# A broker outage spanning a few reconnect attempts (RECONNECT_INTERVAL_SECONDS is 2 s).
OUTAGE_SECONDS = 5.0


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


def _message(body: bytes) -> aio_pika.Message:
    """Any body with the properties ConfirmedPublisher insists on."""
    return aio_pika.Message(
        body,
        message_id=str(uuid4()),
        content_type=rabbit.CONTENT_TYPE,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        type="payment.process",
    )


async def _send(connection: AbstractRobustConnection, *bodies: bytes) -> None:
    publisher = await rabbit.ConfirmedPublisher.open(connection, publish_timeout=5)
    for body in bodies:
        await publisher.publish(rabbit.WORK_ROUTE, _message(body))
    await publisher.close()


async def _counts(server: RabbitServer, vhost: str, queue: str = "payments.new") -> tuple[int, int]:
    row = (await server.queues(vhost))[queue]
    return row["messages_ready"], row["messages_unacknowledged"]


async def _counts_are(
    server: RabbitServer, vhost: str, expected: tuple[int, int], queue: str = "payments.new"
) -> bool:
    return await _counts(server, vhost, queue) == expected


async def _consumers_are(server: RabbitServer, vhost: str, expected: int) -> bool:
    return int((await server.queues(vhost))["payments.new"]["consumers"]) == expected


async def _eventually(check: Callable[[], bool | Awaitable[bool]], seconds: float = 10) -> None:
    """Wait for ``check``, awaited when it reads the broker's counters."""
    deadline = time.monotonic() + seconds
    while True:
        result = check()
        if result if isinstance(result, bool) else await result:
            return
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
        assert await _counts(rabbit_server, vhost) == (0, 1)
    # Stopping the broker closes the channel: the unacked delivery goes back to the queue.
    assert await _counts(rabbit_server, vhost) == (1, 0)

    async def ack(message: RabbitMessage) -> None:
        await message.ack()

    recorder = Recorder(action=ack)
    async with _running(worker_settings, rabbit_server, recorder):
        await recorder.wait(1)
        await _eventually(lambda: _counts_are(rabbit_server, vhost, (0, 0)))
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
    await publisher.publish(rabbit.WORK_ROUTE, _message(b"{not json"))
    await publisher.close()
    async with _running(worker_settings, rabbit_server, recorder):
        await recorder.wait(1)
        await _eventually(lambda: _counts_are(rabbit_server, vhost, (0, 0)))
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
        assert await _counts(rabbit_server, vhost) == (1, 1)
    assert await _counts(rabbit_server, vhost) == (2, 0)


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
        await _eventually(lambda: _counts_are(rabbit_server, vhost, (0, 0)))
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
        await _eventually(lambda: _counts_are(rabbit_server, vhost, (0, 0)))
    assert await _counts(rabbit_server, vhost, "payments.dlq") == (0, 0)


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
        await _eventually(lambda: _counts_are(rabbit_server, vhost, (0, 0)))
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
        await rabbit_server.close_connections(vhost)
        await recorder.wait(2, seconds=20)
        await _eventually(lambda: _counts_are(rabbit_server, vhost, (0, 0)))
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


async def test_both_worker_connections_carry_their_names(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    """The names the broker reports, so an operator can tell the two connections apart."""
    broker = rabbit.create_broker(worker_settings, rabbit_server.password)
    rabbit.subscribe_work_queue(broker, Recorder())
    await broker.start()
    try:
        await _eventually(lambda: len(rabbit_server.connection_names(vhost)) >= 2)
        names = rabbit_server.connection_names(vhost)
    finally:
        await broker.stop()
    # The publishing one is the fixture's connection, opened by rabbit.connect.
    assert names == ["it-publisher", rabbit.SUBSCRIBER_CONNECTION_NAME]


async def test_subscription_ready_follows_the_consumer_and_its_channel(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    """The heartbeat probe of the subscriber (spec §8.1): consumer registered, channel open."""
    broker = rabbit.create_broker(worker_settings, rabbit_server.password)
    subscription = rabbit.subscribe_work_queue(broker, Recorder())
    assert not rabbit.subscription_ready(subscription)
    await broker.start()
    try:
        assert rabbit.subscription_ready(subscription)

        await subscription.stop()  # a pause of the subscriber: basic.cancel
        assert not rabbit.subscription_ready(subscription)
        await subscription.start()
        assert rabbit.subscription_ready(subscription)

        # aio-pika reconnects within about 100 ms, far below the polling step of _eventually,
        # and closing them through the management API may take a while: sample the probe
        # continuously while the call runs (a coroutine; the reconnect is never blocked by it).
        seen = await _sampled_during(subscription, rabbit_server.close_connections(vhost))
        assert False in seen
        # aio-pika restores the channel and the consumer by itself.
        await _eventually(lambda: rabbit.subscription_ready(subscription), seconds=30)
        await _eventually(lambda: _consumers_are(rabbit_server, vhost, 1))
    finally:
        await broker.stop()
    assert not rabbit.subscription_ready(subscription)


async def _sampled_during(subscription: RabbitSubscriber, action: Awaitable[object]) -> list[bool]:
    """Every value of the readiness probe, read every 5 ms while ``action`` runs and until the
    probe has reported a lost subscription at least once (at most 10 s after ``action``)."""
    seen: list[bool] = []
    done = asyncio.Event()

    async def sample() -> None:
        while not done.is_set():
            seen.append(rabbit.subscription_ready(subscription))
            await asyncio.sleep(0.005)

    sampler = asyncio.create_task(sample())
    try:
        await action
        await _eventually(lambda: False in seen)
    finally:
        done.set()
        await sampler
    return seen


async def test_subscription_stays_not_ready_through_a_broker_outage(
    rabbit_server: RabbitServer,
    vhost: str,
    broker_outage: BrokerOutage,
    topology: AbstractRobustConnection,
) -> None:
    """While the broker is down the heartbeat probe reports the subscriber, every time it is
    read, and only the restored consumer makes it healthy again (spec §8.1)."""
    broker = rabbit.create_broker(broker_outage.settings, broker_outage.password)
    subscription = rabbit.subscribe_work_queue(broker, Recorder())
    await broker.start()
    try:
        assert rabbit.subscription_ready(subscription)
        async with broker_outage.down():
            await _eventually(lambda: not rabbit.subscription_ready(subscription))
            loop = asyncio.get_running_loop()
            deadline = loop.time() + OUTAGE_SECONDS
            during: list[bool] = []
            while loop.time() < deadline:  # several reconnect attempts fail in this window
                during.append(rabbit.subscription_ready(subscription))
                await asyncio.sleep(0.05)
        assert len(during) > 10
        assert not any(during)
        await _eventually(lambda: rabbit.subscription_ready(subscription), seconds=60)
        await _eventually(lambda: _consumers_are(rabbit_server, vhost, 1))
    finally:
        await broker.stop()


async def test_stop_broker_does_not_wait_for_a_handler_again(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    """The broker closer: a handler that outlived the drain is not waited for again, and the
    delivery it holds goes back to the queue as soon as the connection closes (§6.1)."""
    release = asyncio.Event()

    async def hang(_message: RabbitMessage) -> None:
        await release.wait()

    recorder = Recorder(action=hang)
    broker = rabbit.create_broker(worker_settings, rabbit_server.password)
    rabbit.subscribe_work_queue(broker, recorder)
    await broker.start()
    try:
        await _send(topology, b"held")
        await recorder.wait(1)
        started = time.monotonic()
        await rabbit.stop_broker(broker, 0.1)
        elapsed = time.monotonic() - started
        await _eventually(lambda: _counts_are(rabbit_server, vhost, (1, 0)))
    finally:
        release.set()
    assert elapsed < 2
    assert worker_settings.shutdown_seconds > 2  # the graceful timeout it replaced


def _consumers_active(server: RabbitServer, vhost: str) -> list[bool]:
    return sorted(row["active"] for row in server.consumers(vhost))


@pytest.mark.case("MQ-09")
async def test_second_subscriber_stays_idle_until_the_active_one_leaves(
    rabbit_server: RabbitServer,
    vhost: str,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    """``x-single-active-consumer`` on ``payments.new`` (spec §5.1): a second worker started by
    mistake gets nothing while the first one consumes, and takes over when it disconnects."""
    release = asyncio.Event()

    async def hold(_message: RabbitMessage) -> None:
        await release.wait()

    async def ack(message: RabbitMessage) -> None:
        await message.ack()

    active, standby = Recorder(action=hold), Recorder(action=ack)
    first = rabbit.create_broker(worker_settings, rabbit_server.password)
    rabbit.subscribe_work_queue(first, active)
    await first.start()
    try:
        await _eventually(lambda: _consumers_active(rabbit_server, vhost) == [True])
        async with _running(worker_settings, rabbit_server, standby):
            # Both are registered; the broker marks only the first one active.
            await _eventually(lambda: _consumers_active(rabbit_server, vhost) == [False, True])

            await _send(topology, b"one", b"two")
            await active.wait(1)
            # The active one holds "one" unacknowledged (prefetch 1), so "two" stays ready
            # although the standby subscriber is idle: the broker does not hand it over.
            await _eventually(lambda: _counts_are(rabbit_server, vhost, (1, 1)))
            assert _consumers_active(rabbit_server, vhost) == [False, True]
            assert active.deliveries == [(b"one", False)]
            assert standby.deliveries == []

            # The active subscriber disconnects with "one" unacknowledged.
            await rabbit.stop_broker(first, 0.1)
            await standby.wait(2)
            await _eventually(lambda: _counts_are(rabbit_server, vhost, (0, 0)))
            await _eventually(lambda: _consumers_active(rabbit_server, vhost) == [True])
    finally:
        release.set()
        await first.stop()

    assert active.deliveries == [(b"one", False)]
    # "one" comes back marked as redelivered; nothing is lost or handled twice by the standby.
    assert sorted(standby.deliveries) == [(b"one", True), (b"two", False)]
