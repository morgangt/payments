"""Confirmed publishing on a real broker (spike 0.2, spec §5.3).

Only a ``basic.ack`` without a preceding ``basic.return`` is success. Every other outcome
surfaces as :class:`PublishFailed` with a code that is safe for ``last_publish_error``.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator
from uuid import uuid7

import aio_pika
import pytest
from aio_pika.abc import AbstractRobustConnection
from aiormq.abc import DeliveredMessage
from faststream.rabbit import RabbitExchange

from payments.adapters import rabbit
from payments.adapters.rabbit import PublishErrorCode, PublishFailed
from payments.domain.constants import TaskKind
from payments.domain.messages import build_envelope
from payments.settings import WorkerSettings
from tests.integration.rabbit_support import Outage, RabbitServer
from tests.integration.tcp_relay import TcpRelay

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]


def _message() -> aio_pika.Message:
    envelope = build_envelope(
        kind=TaskKind.PAYMENT_PROCESS, message_id=str(uuid7()), payment_id=str(uuid7()), attempt=1
    )
    return rabbit.task_message(envelope, uuid7())


async def _depth(connection: AbstractRobustConnection) -> dict[str, int]:
    states = await rabbit.verify_topology(connection)
    return {name: state.message_count for name, state in states.items()}


async def test_positive_confirm_with_binding(topology: AbstractRobustConnection) -> None:
    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    await publisher.publish(rabbit.WORK_ROUTE, _message())
    assert await _depth(topology) == {"payments.new": 1, "payments.dlq": 0}


async def test_removed_binding_is_a_failure_despite_positive_confirm(
    topology: AbstractRobustConnection,
) -> None:
    channel = await topology.channel()
    queue = await channel.get_queue("payments.new", ensure=False)
    await queue.unbind("payments.commands", "payments.new")

    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    with pytest.raises(PublishFailed) as exc:
        await publisher.publish(rabbit.WORK_ROUTE, _message())
    assert exc.value.code is PublishErrorCode.RETURNED
    assert await _depth(topology) == {"payments.new": 0, "payments.dlq": 0}

    # basic.return does not close the channel: the same publisher works once routed again.
    assert not publisher.channel.is_closed
    await queue.bind("payments.commands", "payments.new")
    await publisher.publish(rabbit.WORK_ROUTE, _message())
    assert await _depth(topology) == {"payments.new": 1, "payments.dlq": 0}
    await channel.close()


async def test_return_without_on_return_raises_would_look_like_success(
    topology: AbstractRobustConnection,
) -> None:
    """Why the publisher opens its own channel: the default answer to a return is a value."""
    channel = await topology.channel(publisher_confirms=True, on_return_raises=False)
    exchange = await channel.get_exchange("payments.commands", ensure=False)
    result = await exchange.publish(_message(), "no-such-key", mandatory=True, timeout=5)
    assert isinstance(result, DeliveredMessage)  # no exception raised

    publisher = rabbit.ConfirmedPublisher(channel, publish_timeout=5)
    with pytest.raises(PublishFailed) as exc:
        await publisher.publish(rabbit.Route("payments.commands", "no-such-key"), _message())
    assert exc.value.code is PublishErrorCode.RETURNED


async def test_missing_exchange_and_recovery(topology: AbstractRobustConnection) -> None:
    admin = await topology.channel()
    await admin.exchange_delete("payments.dead")
    await admin.close()

    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    with pytest.raises(PublishFailed) as exc:
        await publisher.publish(rabbit.DEAD_ROUTE, _message())
    assert exc.value.code is PublishErrorCode.NO_EXCHANGE

    # NOT_FOUND closes the channel; the robust channel reopens it by itself.
    await rabbit.declare_topology(topology)
    deadline = time.monotonic() + 10
    while True:
        try:
            await publisher.publish(rabbit.DEAD_ROUTE, _message())
            break
        except PublishFailed as retry:
            assert retry.code is PublishErrorCode.UNAVAILABLE
            assert time.monotonic() < deadline
            await asyncio.sleep(0.1)
    assert await _depth(topology) == {"payments.new": 0, "payments.dlq": 1}


async def test_broker_nack(topology: AbstractRobustConnection) -> None:
    channel = await topology.channel()
    exchange = await channel.declare_exchange("it.overflow", durable=True, robust=False)
    queue = await channel.declare_queue(
        "it.overflow",
        durable=True,
        arguments={"x-max-length": 0, "x-overflow": "reject-publish"},
        robust=False,
    )
    await queue.bind(exchange, "k", robust=False)

    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    with pytest.raises(PublishFailed) as exc:
        await publisher.publish(rabbit.Route("it.overflow", "k"), _message())
    assert exc.value.code is PublishErrorCode.NACKED
    await channel.close()


@contextlib.asynccontextmanager
async def _publishing_connection(
    blocked_by: str,
    rabbit_server: RabbitServer,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> AsyncIterator[tuple[AbstractRobustConnection, Outage]]:
    """A connection to publish on and what blocks it while ``async with`` it.

    ``memory_alarm``: the broker's resource alarm blocks every publishing connection (needs
    ``rabbitmqctl`` in the container). ``relay``: a relay keeps what the client sends and
    forwards it, in order, once released; the same outcome for the client.
    """
    if blocked_by == "memory_alarm":

        @contextlib.asynccontextmanager
        async def alarm() -> AsyncIterator[None]:
            rabbit_server.set_memory_alarm(on=True)
            try:
                await asyncio.sleep(0.5)
                yield
            finally:
                rabbit_server.set_memory_alarm(on=False)

        yield topology, alarm
        return
    async with TcpRelay(rabbit_server.host, rabbit_server.port) as relay:
        relayed = worker_settings.model_copy(
            update={"amqp_host": relay.host, "amqp_port": relay.port}
        )
        connection = await rabbit.connect(relayed, rabbit_server.password, name="it-relayed")
        try:
            yield connection, relay.holding
        finally:
            await connection.close()


@pytest.mark.parametrize(
    "blocked_by", ["relay", pytest.param("memory_alarm", marks=pytest.mark.docker_host)]
)
async def test_timeout_is_an_unknown_outcome(
    blocked_by: str,
    rabbit_server: RabbitServer,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    """A blocked connection never confirms; the message may still be queued later."""
    async with _publishing_connection(blocked_by, rabbit_server, worker_settings, topology) as (
        connection,
        blocked,
    ):
        publisher = await rabbit.ConfirmedPublisher.open(connection, publish_timeout=1)
        async with blocked():
            started = time.monotonic()
            with pytest.raises(PublishFailed) as exc:
                await publisher.publish(rabbit.WORK_ROUTE, _message())
            assert exc.value.code is PublishErrorCode.TIMEOUT
            assert 0.9 <= time.monotonic() - started < 3

        await publisher.publish(rabbit.WORK_ROUTE, _message())
    # The timed-out message reached the queue once unblocked: a timeout is not a failure,
    # which is why the consumer deduplicates by message_id and handled_at.
    assert await _depth(topology) == {"payments.new": 2, "payments.dlq": 0}


async def test_connection_loss_fails_fast_and_recovers(
    rabbit_server: RabbitServer, vhost: str, topology: AbstractRobustConnection
) -> None:
    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    await publisher.publish(rabbit.WORK_ROUTE, _message())
    await rabbit_server.close_connections(vhost)
    await asyncio.sleep(0.05)

    outcomes: list[PublishErrorCode | None] = []
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            await publisher.publish(rabbit.WORK_ROUTE, _message())
            outcomes.append(None)
            break
        except PublishFailed as exc:
            outcomes.append(exc.code)
            await asyncio.sleep(0.1)
    assert outcomes[-1] is None, outcomes
    assert set(outcomes[:-1]) <= {PublishErrorCode.UNAVAILABLE}
    assert (await _depth(topology))["payments.new"] == 2


async def test_concurrent_publishes_on_one_channel_all_land(
    topology: AbstractRobustConnection,
) -> None:
    # Only that they all arrive confirmed: RabbitMQ would accept them unserialized too. The
    # lock itself is proven by test_publishes_are_serialized in tests/unit/test_rabbit.py.
    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    await asyncio.gather(*(publisher.publish(rabbit.WORK_ROUTE, _message()) for _ in range(20)))
    assert await _depth(topology) == {"payments.new": 20, "payments.dlq": 0}


async def test_faststream_default_channel_hides_basic_return(
    rabbit_server: RabbitServer,
    worker_settings: WorkerSettings,
    topology: AbstractRobustConnection,
) -> None:
    """Why publishing does not go through FastStream: a return comes back as a value."""
    broker = rabbit.create_broker(worker_settings, rabbit_server.password)
    await broker.start()
    try:
        result: object = await broker.publish(
            b"{}",
            exchange=RabbitExchange("payments.commands", declare=False),
            routing_key="no-such-key",
            mandatory=True,
            message_id=str(uuid7()),
        )
    finally:
        await broker.stop()
    assert isinstance(result, DeliveredMessage)
    assert await _depth(topology) == {"payments.new": 0, "payments.dlq": 0}
