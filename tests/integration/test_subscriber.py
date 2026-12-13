"""The subscriber on a real broker with the §5.1 topology (spec §6.1; plan 5.2, 5.5).

The handler runs over in-memory storage; the broker side is real: FastStream subscription with
manual ACK, the quarantine on its own confirmed channel, ``basic.cancel`` and requeue during a
pause. Queue depths and consumers are read through the management API and a passive
``queue.declare``, as an operator would (:mod:`tests.integration.rabbit_support`).
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from uuid import uuid4

import aio_pika
import pytest
from aio_pika.abc import AbstractIncomingMessage, AbstractRobustConnection

from payments.adapters import rabbit
from payments.application.ports import GatewayRequest
from payments.application.process_task import IncomingMessage
from payments.application.tasks import TaskOutcome
from payments.domain.constants import MAX_ENVELOPE_BYTES, QUARANTINE_THRESHOLD, PaymentStatus
from payments.domain.messages import body_sha256, build_envelope
from payments.settings import WorkerSettings
from payments.worker.quarantine import Quarantine
from payments.worker.subscriber import Backoff, Subscriber, attach
from tests.fakes import OutboxRecord
from tests.integration.rabbit_support import RabbitServer
from tests.worker_support import Worker, make_worker

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]


@dataclass
class Rig:
    server: RabbitServer
    vhost: str
    connection: AbstractRobustConnection
    worker: Worker = field(default_factory=make_worker)
    handled: list[IncomingMessage] = field(default_factory=list)
    probes: int = 0

    async def handle(self, message: IncomingMessage) -> TaskOutcome:
        self.handled.append(message)
        return await self.worker.handle(message)

    async def probe(self) -> bool:
        self.probes += 1
        return not self.worker.storage.unavailable

    async def counts(self, queue: str = rabbit.QUEUE_WORK) -> tuple[int, int]:
        row = (await self.server.queues(self.vhost))[queue]
        return row["messages_ready"], row["messages_unacknowledged"]

    async def consumers(self) -> int:
        return int((await self.server.queues(self.vhost))[rabbit.QUEUE_WORK]["consumers"])

    async def counts_are(
        self,
        expected: tuple[int, int],
        queue: str = rabbit.QUEUE_WORK,
        *,
        consumers: int | None = None,
    ) -> bool:
        """``(ready, unacknowledged)`` of ``queue`` and, given, its consumers, in one read."""
        row = (await self.server.queues(self.vhost))[queue]
        counts = (row["messages_ready"], row["messages_unacknowledged"])
        return counts == expected and consumers in {None, row["consumers"]}

    async def send_task(self, row: OutboxRecord) -> None:
        envelope = build_envelope(
            kind=row.kind,
            message_id=str(row.message_id),
            payment_id=str(row.payment_id),
            attempt=row.attempt,
        )
        await self.send(rabbit.task_message(envelope, row.request_id))

    async def send(self, *messages: aio_pika.Message) -> None:
        """Publish as any producer could: ConfirmedPublisher refuses forged or oversized
        messages, which is exactly what the consumer must cope with here."""
        channel = await self.connection.channel(publisher_confirms=True, on_return_raises=True)
        try:
            exchange = await channel.get_exchange(rabbit.EXCHANGE_COMMANDS, ensure=False)
            for message in messages:
                await exchange.publish(message, rabbit.ROUTING_KEY_WORK, mandatory=True)
        finally:
            await channel.close()

    async def dead_letters(self) -> list[AbstractIncomingMessage]:
        channel = await self.connection.channel()
        try:
            queue = await channel.declare_queue(rabbit.QUEUE_DLQ, passive=True)
            found: list[AbstractIncomingMessage] = []
            while (message := await queue.get(no_ack=True, fail=False)) is not None:
                found.append(message)
            return found
        finally:
            await channel.close()


async def eventually(check: Callable[[], bool | Awaitable[bool]], seconds: float = 20) -> None:
    """Wait for ``check``, awaited when it reads the broker's counters.

    Such a read takes a while (a settle period and a passive declare per queue, longer on a
    loaded host); it is a coroutine, so the subscriber the test waits for keeps running.
    """
    deadline = time.monotonic() + seconds
    while True:
        result = check()
        if result if isinstance(result, bool) else await result:
            return
        assert time.monotonic() < deadline, "condition not reached"
        await asyncio.sleep(0.05)


@pytest.fixture
def rig(rabbit_server: RabbitServer, vhost: str, topology: AbstractRobustConnection) -> Rig:
    return Rig(rabbit_server, vhost, topology)


class PauseGate:
    """The subscriber's sleep: every pause waits until the test opens the gate.

    With real delays a fast test depends on timing: a few pauses of 0.05…0.4 s can all pass
    while one check of the broker's counters is still running on a loaded host.
    """

    def __init__(self) -> None:
        self.opened = asyncio.Event()
        self.pauses = 0

    async def __call__(self, _seconds: float) -> None:
        self.pauses += 1
        await self.opened.wait()


@asynccontextmanager
async def running(
    rig: Rig,
    settings: WorkerSettings,
    *,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> AsyncIterator[Subscriber]:
    quarantine = await Quarantine.open(rig.connection, publish_timeout=5)
    subscriber = Subscriber(
        rig.handle, quarantine, rig.probe, backoff=Backoff(0.05, 0.4), sleep=sleep
    )
    broker = rabbit.create_broker(settings, rig.server.password)
    consumption = attach(broker, subscriber)
    await broker.start()
    supervisor = asyncio.create_task(subscriber.run(consumption))
    try:
        yield subscriber
    finally:
        supervisor.cancel()
        with suppress(asyncio.CancelledError):
            await supervisor
        await broker.stop()
        await quarantine.close()


def forged(body: bytes) -> aio_pika.Message:
    return aio_pika.Message(
        body,
        message_id=str(uuid4()),
        correlation_id=str(uuid4()),
        type="payment.process",
        headers={"x-request-id": str(uuid4()), "x-forged": "secret-header"},
        content_type="application/json",
    )


@pytest.mark.case("MQ-04")
async def test_forged_messages_land_in_dlq_with_hash_ids(
    rig: Rig, worker_settings: WorkerSettings
) -> None:
    version_2 = json.dumps(
        {
            "version": 2,
            "message_id": str(uuid4()),
            "payment_id": str(uuid4()),
            "kind": "payment.process",
            "attempt": 1,
        }
    ).encode()
    bodies = {
        b"{not json": "invalid_envelope",
        version_2: "unsupported_version",
        b" " * (MAX_ENVELOPE_BYTES + 1): "oversize",
    }
    async with running(rig, worker_settings):
        await rig.send(*(forged(body) for body in bodies))
        await eventually(lambda: rig.counts_are((len(bodies), 0), rabbit.QUEUE_DLQ))
        await eventually(lambda: rig.counts_are((0, 0)))
    found = {message.message_id: message for message in await rig.dead_letters()}
    assert set(found) == {"sha256:" + body_sha256(body) for body in bodies}
    for body, reason in bodies.items():
        message = found["sha256:" + body_sha256(body)]
        assert message.type == "invalid.message"
        assert message.correlation_id is None
        assert not message.headers
        assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
        assert json.loads(message.body) == {
            "version": 1,
            "reason": reason,
            "body_sha256": body_sha256(body),
        }
    assert rig.worker.gateway.requests == []


@pytest.mark.case("MQ-06")
async def test_unroutable_quarantine_keeps_the_original_until_confirmed(
    rig: Rig, worker_settings: WorkerSettings
) -> None:
    channel = await rig.connection.channel()
    dlq = await channel.declare_queue(rabbit.QUEUE_DLQ, passive=True)
    await dlq.unbind(rabbit.EXCHANGE_DEAD, rabbit.ROUTING_KEY_DEAD)
    body = b"{broken"
    async with running(rig, worker_settings):
        await rig.send(forged(body))
        # basic.return each time: never acked, never lost, retried after a pause.
        await eventually(lambda: len(rig.handled) >= 3)
        assert sum(await rig.counts()) == 1
        assert await rig.counts(rabbit.QUEUE_DLQ) == (0, 0)
        await dlq.bind(rabbit.EXCHANGE_DEAD, rabbit.ROUTING_KEY_DEAD)
        await eventually(lambda: rig.counts_are((1, 0), rabbit.QUEUE_DLQ))
        await eventually(lambda: rig.counts_are((0, 0)))
    await channel.close()
    [message] = await rig.dead_letters()
    assert message.message_id == "sha256:" + body_sha256(body)


@pytest.mark.case("MQ-08")
async def test_unavailable_database_pauses_consumption_and_redelivers(
    rig: Rig, worker_settings: WorkerSettings
) -> None:
    row = rig.worker.storage.add_payment()
    rig.worker.storage.unavailable = True
    async with running(rig, worker_settings) as subscriber:
        await rig.send_task(row)
        await eventually(lambda: len(rig.handled) == 1)
        # The consumer is cancelled and the message is back in the queue, not acked.
        await eventually(lambda: rig.counts_are((1, 0), consumers=0))
        assert subscriber.paused
        await eventually(lambda: rig.probes >= 3)
        assert len(rig.handled) == 1  # no redelivery loop while the database is away
        rig.worker.storage.unavailable = False
        await eventually(lambda: rig.counts_are((0, 0), consumers=1))
    assert len(rig.handled) == 2
    assert rig.worker.storage.payments[row.payment_id].status is not PaymentStatus.PENDING
    assert rig.worker.storage.outbox[row.message_id].handled_at is not None
    assert await rig.counts(rabbit.QUEUE_DLQ) == (0, 0)


@pytest.mark.case("MQ-10", "FLT-10")
async def test_poison_message_is_quarantined_on_the_fifth_failure(
    rig: Rig, worker_settings: WorkerSettings
) -> None:
    poison = rig.worker.storage.add_payment()
    healthy = rig.worker.storage.add_payment()

    async def explode(request: GatewayRequest) -> None:
        if request.payment_id == poison.payment_id:
            raise RuntimeError("deterministic bug")

    rig.worker.gateway.before_charge = explode
    gate = PauseGate()
    async with running(rig, worker_settings, sleep=gate) as subscriber:
        await rig.send_task(poison)
        # The first failure: consumer cancelled, delivery released, the pause held open. Every
        # state checked here stays put until the gate opens, however slow the host is.
        await eventually(lambda: gate.pauses == 1)
        assert subscriber.paused
        assert len(rig.handled) == 1
        # FLT-10: no unconditional ACK, consumption paused, the message back in the queue.
        await eventually(lambda: rig.counts_are((1, 0)))
        assert await rig.consumers() == 0
        await rig.send_task(healthy)
        gate.opened.set()
        await eventually(lambda: rig.counts_are((1, 0), rabbit.QUEUE_DLQ))
        await eventually(lambda: rig.counts_are((0, 0)))
        await eventually(
            lambda: rig.worker.storage.outbox[healthy.message_id].handled_at is not None
        )
    attempts = [m for m in rig.handled if m.message_id == str(poison.message_id)]
    assert len(attempts) == QUARANTINE_THRESHOLD
    [message] = await rig.dead_letters()
    body = json.loads(message.body)
    assert body["reason"] == "handler_error"
    assert body["source_message_id"] == str(poison.message_id)
    assert message.message_id == "sha256:" + body["body_sha256"]
    # The poison row stays published and unhandled: visible as stuck to the operator.
    assert rig.worker.storage.outbox[poison.message_id].handled_at is None
    assert rig.worker.storage.payments[poison.payment_id].status is PaymentStatus.PENDING


@pytest.mark.case("MQ-03")
async def test_duplicate_delivery_is_acked_without_side_effects(
    rig: Rig, worker_settings: WorkerSettings
) -> None:
    row = rig.worker.storage.add_payment()
    async with running(rig, worker_settings):
        await rig.send_task(row)
        await eventually(lambda: rig.worker.storage.outbox[row.message_id].handled_at is not None)
        commits = rig.worker.storage.commits
        await rig.send_task(row)
        await eventually(lambda: len(rig.handled) == 2)
        await eventually(lambda: rig.counts_are((0, 0)))
    assert len(rig.worker.gateway.requests) == 1
    assert rig.worker.storage.commits == commits
    assert await rig.counts(rabbit.QUEUE_DLQ) == (0, 0)
