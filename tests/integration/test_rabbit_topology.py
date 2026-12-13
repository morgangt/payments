"""Topology declaration, verification and routing on a real broker (spec §5.1, §5.2)."""

from __future__ import annotations

import asyncio
import json
from uuid import UUID, uuid7

import aio_pika
import pytest
from aio_pika.abc import AbstractIncomingMessage, AbstractRobustConnection, DeliveryMode

from payments.adapters import rabbit
from payments.domain.constants import QuarantineReason, TaskKind
from payments.domain.messages import (
    AnyEnvelope,
    InvalidMessageEnvelope,
    body_sha256,
    build_envelope,
)
from tests.integration.rabbit_support import RabbitServer

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]

EXPECTED_BINDINGS = [
    ("payments.commands", "payments.new", "payments.new"),
    ("payments.dead", "payments.dlq", "payments.failed"),
]


def _envelope(kind: TaskKind) -> AnyEnvelope:
    extra: dict[str, str] = {}
    if kind in {TaskKind.WEBHOOK_SEND, TaskKind.WEBHOOK_DEAD}:
        extra["event_id"] = str(uuid7())
    if kind is TaskKind.PAYMENT_DEAD:
        extra |= {"reason": "processing_exhausted", "source_message_id": str(uuid7())}
    if kind is TaskKind.WEBHOOK_DEAD:
        extra |= {"reason": "http_5xx", "source_message_id": str(uuid7())}
    attempt = 3 if kind in {TaskKind.PAYMENT_DEAD, TaskKind.WEBHOOK_DEAD} else 1
    return build_envelope(
        kind=kind, message_id=str(uuid7()), payment_id=str(uuid7()), attempt=attempt, **extra
    )


async def _get(connection: AbstractRobustConnection, queue: str) -> AbstractIncomingMessage:
    channel = await connection.channel()
    declared = await channel.get_queue(queue, ensure=False)
    message = await declared.get(no_ack=True, fail=True, timeout=5)
    assert message is not None
    await channel.close()
    return message


async def _assert_topology(server: RabbitServer, vhost: str) -> None:
    exchanges = server.exchanges(vhost)
    assert set(exchanges) == {"payments.commands", "payments.dead"}
    for exchange in exchanges.values():
        assert (exchange["type"], exchange["durable"], exchange["auto_delete"]) == (
            "direct",
            True,
            False,
        )
    queues = await server.queues(vhost)
    assert set(queues) == {"payments.new", "payments.dlq"}
    for queue in queues.values():
        assert queue["type"] == "classic"
        assert (queue["durable"], queue["auto_delete"], queue["exclusive"]) == (True, False, False)
    assert queues["payments.new"]["arguments"] == {
        "x-queue-type": "classic",
        "x-single-active-consumer": True,
    }
    assert queues["payments.dlq"]["arguments"] == {"x-queue-type": "classic"}
    assert server.bindings(vhost) == EXPECTED_BINDINGS


@pytest.mark.case("MQ-01")
async def test_declare_twice_is_idempotent(
    rabbit_server: RabbitServer, vhost: str, connection: AbstractRobustConnection
) -> None:
    await rabbit.declare_topology(connection)
    await rabbit.declare_topology(connection)
    await _assert_topology(rabbit_server, vhost)
    states = await rabbit.verify_topology(connection)
    assert states == {
        "payments.new": rabbit.QueueState("payments.new", 0, 0),
        "payments.dlq": rabbit.QueueState("payments.dlq", 0, 0),
    }


@pytest.mark.case("MQ-01")
@pytest.mark.parametrize(
    ("queue", "arguments"),
    [
        ("payments.new", {"x-queue-type": "classic"}),  # no single-active-consumer
        ("payments.new", {"x-queue-type": "quorum", "x-single-active-consumer": True}),
        ("payments.dlq", {"x-queue-type": "classic", "x-message-ttl": 60_000}),
        ("payments.dlq", {"x-queue-type": "classic", "x-max-length": 10}),
    ],
)
async def test_conflicting_queue_arguments_stop_the_start(
    rabbit_server: RabbitServer,
    vhost: str,
    connection: AbstractRobustConnection,
    queue: str,
    arguments: dict[str, object],
) -> None:
    channel = await connection.channel()
    await channel.declare_queue(queue, durable=True, arguments=arguments, robust=False)
    await channel.close()

    with pytest.raises(rabbit.TopologyMismatch) as exc:
        await rabbit.declare_topology(connection)
    assert exc.value.component == queue
    assert exc.value.code == "precondition_failed"
    # The broker kept the operator's queue as it was: no silent fallback, no deletion.
    assert (await rabbit_server.queues(vhost))[queue]["arguments"] == arguments
    # The failure closed only the declaration channel; the connection is still usable.
    assert not connection.is_closed
    probe = await connection.channel()
    await probe.declare_queue(queue, passive=True, robust=False)
    await probe.close()


@pytest.mark.case("MQ-01")
async def test_conflicting_exchange_type_stops_the_start(
    connection: AbstractRobustConnection,
) -> None:
    channel = await connection.channel()
    await channel.declare_exchange(
        "payments.dead", aio_pika.ExchangeType.FANOUT, durable=True, robust=False
    )
    await channel.close()
    with pytest.raises(rabbit.TopologyMismatch) as exc:
        await rabbit.declare_topology(connection)
    assert exc.value.component == "payments.dead"


@pytest.mark.case("MQ-01")
async def test_single_active_consumer(
    rabbit_server: RabbitServer, vhost: str, topology: AbstractRobustConnection
) -> None:
    async def ignore(_message: object) -> None:
        return None

    channels = [await topology.channel() for _ in range(2)]
    for channel in channels:
        queue = await channel.get_queue("payments.new", ensure=False)
        await queue.consume(ignore)
    # The consumer list is sampled statistics: it shows both after a few seconds.
    consumers = rabbit_server.consumers(vhost)
    for _ in range(100):
        if len(consumers) >= 2:
            break
        await asyncio.sleep(0.1)
        consumers = rabbit_server.consumers(vhost)
    assert len(consumers) == 2
    assert sorted(consumer["active"] for consumer in consumers) == [False, True]
    for channel in channels:
        await channel.close()


async def test_verify_reports_missing_objects(topology: AbstractRobustConnection) -> None:
    channel = await topology.channel()
    await channel.queue_delete("payments.dlq")
    await channel.close()
    with pytest.raises(rabbit.TopologyMissing) as exc:
        await rabbit.verify_topology(topology)
    assert exc.value.component == "payments.dlq"

    channel = await topology.channel()
    await channel.exchange_delete("payments.commands")
    await channel.close()
    with pytest.raises(rabbit.TopologyMissing) as exc:
        await rabbit.verify_topology(topology)
    assert exc.value.component == "payments.commands"
    assert not topology.is_closed


async def test_verify_reports_queue_depth(topology: AbstractRobustConnection) -> None:
    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    envelope = InvalidMessageEnvelope(
        version=1, reason="oversize", body_sha256=body_sha256(b"x" * 5000)
    )
    await publisher.publish(rabbit.QUARANTINE_ROUTE, rabbit.quarantine_message(envelope))
    await publisher.close()
    states = await rabbit.verify_topology(topology)
    assert states["payments.dlq"].message_count == 1
    assert states["payments.new"].message_count == 0


async def test_topology_is_redeclared_after_reconnect(
    rabbit_server: RabbitServer, vhost: str, topology: AbstractRobustConnection
) -> None:
    rabbit.redeclare_on_reconnect(topology)
    channel = await topology.channel()
    await channel.queue_delete("payments.dlq")
    await channel.exchange_delete("payments.dead")
    await channel.close()

    await rabbit_server.close_connections(vhost)
    for _ in range(100):
        await asyncio.sleep(0.1)
        if set(await rabbit_server.queues(vhost)) == {"payments.new", "payments.dlq"}:
            break
    await _assert_topology(rabbit_server, vhost)


@pytest.mark.case("MQ-02")
@pytest.mark.parametrize("kind", list(TaskKind))
async def test_task_message_properties_and_route(
    topology: AbstractRobustConnection, kind: TaskKind
) -> None:
    envelope = _envelope(kind)
    request_id = uuid7()
    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    await publisher.publish(rabbit.route_for(kind), rabbit.task_message(envelope, request_id))
    await publisher.close()

    work = kind in {TaskKind.PAYMENT_PROCESS, TaskKind.WEBHOOK_SEND}
    expected_queue = "payments.new" if work else "payments.dlq"
    received = await _get(topology, expected_queue)
    assert received.delivery_mode == DeliveryMode.PERSISTENT
    assert received.content_type == "application/json"
    assert received.message_id == envelope.message_id
    assert received.correlation_id == envelope.payment_id
    assert received.type == kind.value
    assert received.headers == {"x-request-id": str(request_id)}
    assert UUID(str(received.headers["x-request-id"])) == request_id
    body = json.loads(received.body)
    assert body == envelope.model_dump(mode="json")
    assert body["version"] == 1
    states = await rabbit.verify_topology(topology)
    assert {name: state.message_count for name, state in states.items()} == {
        "payments.new": 0,
        "payments.dlq": 0,
    }


@pytest.mark.case("MQ-02")
async def test_quarantine_message_goes_to_dlq_without_source_metadata(
    topology: AbstractRobustConnection,
) -> None:
    digest = body_sha256(b"{not json")
    envelope = InvalidMessageEnvelope(
        version=1, reason=QuarantineReason.INVALID_ENVELOPE.value, body_sha256=digest
    )
    publisher = await rabbit.ConfirmedPublisher.open(topology, publish_timeout=5)
    await publisher.publish(rabbit.QUARANTINE_ROUTE, rabbit.quarantine_message(envelope))
    await publisher.close()

    received = await _get(topology, "payments.dlq")
    assert received.type == "invalid.message"
    assert received.message_id == "sha256:" + digest
    assert received.correlation_id is None
    assert not received.headers
    assert received.delivery_mode == DeliveryMode.PERSISTENT
    assert json.loads(received.body) == {
        "version": 1,
        "reason": "invalid_envelope",
        "body_sha256": digest,
    }
