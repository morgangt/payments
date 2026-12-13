"""The subscriber: every handler outcome mapped to broker actions (spec §5.1, §6.1)."""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, cast
from uuid import uuid7

import pytest
from aio_pika import IncomingMessage as AioIncomingMessage
from aiormq.abc import AbstractChannel, DeliveredMessage
from faststream.rabbit import RabbitMessage
from pamqp.commands import Basic
from pamqp.header import ContentHeader
from pydantic import SecretStr

from payments.adapters import rabbit
from payments.adapters.rabbit import PublishErrorCode, PublishFailed
from payments.application.ports import GatewayRequest
from payments.application.process_task import IncomingMessage
from payments.application.tasks import Disposition, TaskOutcome
from payments.domain.canonical import canonical_bytes
from payments.domain.constants import (
    MAX_ENVELOPE_BYTES,
    QUARANTINE_THRESHOLD,
    AppEnv,
    QuarantineReason,
)
from payments.observability import JsonFormatter
from payments.settings import WorkerSettings
from payments.worker import subscriber as module
from payments.worker.quarantine import FailureCounter
from payments.worker.subscriber import Backoff, RabbitDelivery, Settlement, Subscriber
from tests.fakes import OutboxRecord, message_for
from tests.worker_fakes import (
    Events,
    FakeConsumption,
    FakeDelivery,
    FakeQuarantine,
    FakeSleep,
    ScriptedProbe,
    until,
)
from tests.worker_support import Worker, make_worker

pytestmark = pytest.mark.unit

type Handler = Callable[[IncomingMessage], Awaitable[TaskOutcome]]


def sha(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


@dataclass
class Rig:
    worker: Worker
    events: Events = field(default_factory=list)
    clock: list[float] = field(default_factory=lambda: [0.0])
    handler: Handler | None = None
    counter_size: int = 1024

    def __post_init__(self) -> None:
        self.quarantine = FakeQuarantine(self.events)
        self.probe = ScriptedProbe(self.events)
        self.sleep = FakeSleep(self.events)
        self.consumption = FakeConsumption(self.events)
        self.counter = FailureCounter(max_entries=self.counter_size, clock=lambda: self.clock[0])
        self.handled: list[IncomingMessage] = []
        self.subscriber = Subscriber(
            self._handle,
            self.quarantine,
            self.probe,
            counter=self.counter,
            sleep=self.sleep,
        )

    async def _handle(self, message: IncomingMessage) -> TaskOutcome:
        self.handled.append(message)
        if self.handler is not None:
            return await self.handler(message)
        return await self.worker.handle(message)

    def delivery(self, message: IncomingMessage) -> FakeDelivery:
        return FakeDelivery(message, self.events)

    async def deliver(self, message: IncomingMessage) -> FakeDelivery:
        delivery = self.delivery(message)
        await self.subscriber.deliver(delivery)
        return delivery

    @asynccontextmanager
    async def supervised(self) -> AsyncIterator[asyncio.Task[None]]:
        task = asyncio.create_task(self.subscriber.run(self.consumption))
        try:
            yield task
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    async def resumed(self) -> None:
        """Wait until the supervisor finished the current pause."""
        await until(lambda: not self.subscriber.paused and self.consumption.running)


@pytest.fixture
def rig() -> Rig:
    return Rig(make_worker())


@pytest.fixture
def stream() -> Iterator[io.StringIO]:
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(JsonFormatter("test"))
    root = logging.getLogger()
    old_handlers, old_level = root.handlers[:], root.level
    root.handlers[:] = [handler]
    root.setLevel(logging.DEBUG)
    try:
        yield buffer
    finally:
        root.handlers[:] = old_handlers
        root.setLevel(old_level)


def entries(buffer: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in buffer.getvalue().splitlines()]


def actions(buffer: io.StringIO) -> list[str]:
    return [entry["action"] for entry in entries(buffer) if entry["logger"].endswith("subscriber")]


def raw(body: bytes, **properties: Any) -> IncomingMessage:
    return IncomingMessage(
        body=body,
        message_id=properties.get("message_id"),
        correlation_id=properties.get("correlation_id"),
        type=properties.get("type"),
        content_type=properties.get("content_type", "application/json"),
    )


def failing(rig: Rig, row: OutboxRecord) -> None:
    """A deterministic code error before COMMIT for the payment of ``row`` only."""

    async def explode(request: GatewayRequest) -> None:
        if request.payment_id == row.payment_id:
            raise RuntimeError("bug in the stage")

    rig.worker.gateway.before_charge = explode


def scripted(*outcomes: TaskOutcome) -> Handler:
    queue = list(outcomes)

    async def handle(_message: IncomingMessage) -> TaskOutcome:
        return queue.pop(0) if len(queue) > 1 else queue[0]

    return handle


# --- ACK --------------------------------------------------------------------------------


async def test_processed_task_is_acked_once(rig: Rig) -> None:
    row = rig.worker.storage.add_payment()
    delivery = await rig.deliver(message_for(row))
    assert rig.events == ["ack"]
    assert delivery.acks == 1
    assert delivery.releases == 0
    assert rig.worker.storage.outbox[row.message_id].handled_at is not None
    assert not rig.subscriber.paused


@pytest.mark.case("MQ-03")
async def test_duplicate_delivery_is_acked_without_side_effects(rig: Rig) -> None:
    row = rig.worker.storage.add_payment()
    first = await rig.deliver(message_for(row))
    commits = rig.worker.storage.commits
    payment = rig.worker.storage.payments[row.payment_id]
    outbox = dict(rig.worker.storage.outbox)
    second = await rig.deliver(message_for(row))
    assert (first.acks, second.acks) == (1, 1)
    assert len(rig.worker.gateway.requests) == 1
    assert rig.worker.storage.commits == commits
    assert rig.worker.storage.payments[row.payment_id] == payment
    assert rig.worker.storage.outbox == outbox
    assert rig.quarantine.attempts == 0


# --- QUARANTINE -------------------------------------------------------------------------


def _forged() -> list[tuple[IncomingMessage, QuarantineReason]]:
    version_2 = canonical_bytes(
        {
            "version": 2,
            "message_id": str(uuid7()),
            "payment_id": str(uuid7()),
            "kind": "payment.process",
            "attempt": 1,
        }
    )
    return [
        (raw(b"{not json"), QuarantineReason.INVALID_ENVELOPE),
        (raw(version_2), QuarantineReason.UNSUPPORTED_VERSION),
        (raw(b"x" * (MAX_ENVELOPE_BYTES + 1)), QuarantineReason.OVERSIZE),
    ]


@pytest.mark.case("MQ-04")
@pytest.mark.parametrize(("message", "reason"), _forged(), ids=["json", "version", "oversize"])
async def test_forged_message_is_quarantined_then_acked(
    rig: Rig, message: IncomingMessage, reason: QuarantineReason
) -> None:
    delivery = await rig.deliver(message)
    assert rig.events == ["publish", "ack"]
    assert delivery.acks == 1
    [envelope] = rig.quarantine.published
    assert envelope.reason == reason.value
    assert envelope.body_sha256 == sha(message.body)
    assert envelope.amqp_message_id == "sha256:" + sha(message.body)
    assert envelope.source_message_id is None
    assert not rig.subscriber.paused


@pytest.mark.case("MQ-04")
async def test_forged_properties_are_quarantined(rig: Rig) -> None:
    row = rig.worker.storage.add_payment()
    genuine = message_for(row)
    forged = raw(genuine.body, message_id=genuine.message_id, type=genuine.type)
    await rig.deliver(forged)
    assert rig.events == ["publish", "ack"]
    assert rig.quarantine.published[0].reason == QuarantineReason.INVALID_ENVELOPE.value
    assert rig.worker.gateway.requests == []


@pytest.mark.case("MQ-05")
async def test_unknown_task_is_quarantined_with_hash_id(rig: Rig) -> None:
    row = rig.worker.storage.add_payment()
    message = message_for(row)
    del rig.worker.storage.outbox[row.message_id]
    await rig.deliver(message)
    [envelope] = rig.quarantine.published
    assert envelope.reason == QuarantineReason.UNKNOWN_MESSAGE.value
    assert envelope.amqp_message_id == "sha256:" + sha(message.body)
    assert rig.events == ["publish", "ack"]


_PUBLISH_ERRORS = [
    *(PublishFailed(code) for code in PublishErrorCode),
    RuntimeError("channel bug"),
]


@pytest.mark.case("MQ-06")
@pytest.mark.parametrize(
    "error", _PUBLISH_ERRORS, ids=[*(c.value for c in PublishErrorCode), "unexpected"]
)
async def test_unconfirmed_quarantine_leaves_message_unacked(
    rig: Rig, error: Exception, stream: io.StringIO
) -> None:
    message = raw(b"{not json")
    rig.quarantine.errors = [error]
    async with rig.supervised():
        delivery = await rig.deliver(message)
        assert delivery.acks == 0
        assert rig.subscriber.paused
        await rig.resumed()
        assert rig.events == ["publish", "stop", "release", "sleep 1", "start"]
        assert rig.probe.calls == 0
        # The redelivery is confirmed this time: only now is it acked.
        again = await rig.deliver(message)
    assert again.acks == 1
    assert delivery.acks == 0
    assert delivery.releases == 1
    assert len(rig.quarantine.published) == 1
    assert "subscriber.quarantine_unconfirmed" in actions(stream)
    unconfirmed = next(e for e in entries(stream) if e["action"].endswith("_unconfirmed"))
    assert unconfirmed["message_id"] == "sha256:" + sha(message.body)


async def test_failed_ack_after_confirm_pauses_without_release(
    rig: Rig, stream: io.StringIO
) -> None:
    delivery = rig.delivery(raw(b"{not json"))
    delivery.ack_error = ConnectionError("channel closed")
    async with rig.supervised():
        await rig.subscriber.deliver(delivery)
        await rig.resumed()
    assert rig.events == ["publish", "ack", "stop", "sleep 1", "start"]
    assert delivery.releases == 0
    found = actions(stream)
    assert "subscriber.ack_failed" in found
    assert "subscriber.already_settled" not in found


async def test_quarantine_outcome_without_diagnostics_is_still_quarantined(rig: Rig) -> None:
    source = uuid7()
    rig.handler = scripted(
        TaskOutcome(Disposition.QUARANTINE, QuarantineReason.INCONSISTENT_STATE.value, source),
    )
    message = raw(b"body")
    await rig.deliver(message)
    [envelope] = rig.quarantine.published
    assert envelope.reason == "inconsistent_state"
    assert envelope.source_message_id == str(source)
    assert envelope.body_sha256 == sha(b"body")
    assert rig.events == ["publish", "ack"]


async def test_quarantine_outcome_with_unknown_reason_is_invalid_envelope(rig: Rig) -> None:
    rig.handler = scripted(TaskOutcome(Disposition.QUARANTINE, "something_else"))
    await rig.deliver(raw(b"body"))
    assert rig.quarantine.published[0].reason == "invalid_envelope"
    assert rig.quarantine.published[0].source_message_id is None


# --- RETRY (database unavailable) -------------------------------------------------------


@pytest.mark.case("MQ-08")
async def test_unavailable_database_pauses_until_probe_succeeds(
    rig: Rig, stream: io.StringIO
) -> None:
    row = rig.worker.storage.add_payment()
    rig.worker.storage.unavailable = True
    rig.probe.script = [False, OSError("connection refused")]

    async def database_back() -> None:
        if rig.probe.calls == 3:
            rig.worker.storage.unavailable = False

    rig.probe.when_called = database_back
    async with rig.supervised():
        delivery = await rig.deliver(message_for(row))
        assert delivery.acks == 0
        assert rig.subscriber.paused
        await rig.resumed()
        again = await rig.deliver(message_for(row))
    assert rig.events == [
        "stop",
        "release",
        "sleep 1",
        "probe",
        "sleep 2",
        "probe",
        "sleep 4",
        "probe",
        "start",
        "ack",
    ]
    assert (delivery.acks, delivery.releases) == (0, 1)
    assert again.acks == 1
    # No false quarantine and no external call while the database was away.
    assert rig.quarantine.attempts == 0
    assert len(rig.worker.gateway.requests) == 1
    logged = entries(stream)
    probes = [e for e in logged if e["action"] == "subscriber.probe_failed"]
    assert [e["error_code"] for e in probes] == ["not_ready", "OSError"]
    paused = [e for e in logged if e["action"] == "subscriber.paused"]
    assert {e["reason"] for e in paused} == {"storage_unavailable"}


@pytest.mark.case("MQ-08")
async def test_long_outage_backoff_is_capped_at_30_seconds(rig: Rig) -> None:
    row = rig.worker.storage.add_payment()
    rig.worker.storage.unavailable = True
    rig.probe.script = [False] * 7
    async with rig.supervised():
        await rig.deliver(message_for(row))
        await rig.resumed()
    assert rig.sleep.delays == [1, 2, 4, 8, 16, 30, 30, 30]
    assert rig.probe.calls == 8


async def test_successful_ack_resets_the_backoff(rig: Rig) -> None:
    row = rig.worker.storage.add_payment()
    async with rig.supervised():
        for _ in range(2):
            rig.worker.storage.unavailable = True
            await rig.deliver(message_for(row))
            await rig.resumed()
        assert rig.sleep.delays == [1, 2]
        rig.worker.storage.unavailable = False
        await rig.deliver(message_for(row))
        rig.worker.storage.unavailable = True
        await rig.deliver(message_for(row))
        await rig.resumed()
    assert rig.sleep.delays == [1, 2, 1]


# --- HANDLER_ERROR (poison counter) -----------------------------------------------------


@pytest.mark.case("FLT-10")
async def test_handler_error_pauses_without_ack(rig: Rig, stream: io.StringIO) -> None:
    row = rig.worker.storage.add_payment()
    failing(rig, row)
    async with rig.supervised():
        delivery = await rig.deliver(message_for(row))
        assert delivery.acks == 0
        await rig.resumed()
    assert rig.events == ["stop", "release", "sleep 1", "start"]
    assert rig.quarantine.attempts == 0
    assert rig.worker.storage.outbox[row.message_id].handled_at is None
    error = next(e for e in entries(stream) if e["action"] == "subscriber.handler_error")
    assert error["level"] == "ERROR"
    assert error["message_id"] == str(row.message_id)
    assert error["count"] == 1


@pytest.mark.case("MQ-10", "FLT-10")
async def test_fifth_consecutive_failure_quarantines_as_handler_error(
    rig: Rig, stream: io.StringIO
) -> None:
    row = rig.worker.storage.add_payment()
    other = rig.worker.storage.add_payment()
    failing(rig, row)
    deliveries: list[FakeDelivery] = []
    async with rig.supervised():
        for _ in range(QUARANTINE_THRESHOLD - 1):
            deliveries.append(await rig.deliver(message_for(row)))
            assert rig.quarantine.attempts == 0
            await rig.resumed()
        assert rig.counter.count(str(row.message_id)) == 4
        deliveries.append(await rig.deliver(message_for(row)))
        assert not rig.subscriber.paused
        nxt = await rig.deliver(message_for(other))
    assert [d.acks for d in deliveries] == [0, 0, 0, 0, 1]
    assert [d.releases for d in deliveries] == [1, 1, 1, 1, 0]
    assert rig.sleep.delays == [1, 2, 4, 8]
    [envelope] = rig.quarantine.published
    assert envelope.reason == "handler_error"
    assert envelope.source_message_id == str(row.message_id)
    assert envelope.body_sha256 == sha(message_for(row).body)
    assert rig.events[-3:] == ["publish", "ack", "ack"]
    # The row stays published and unhandled ("stuck"); the next message is processed.
    assert rig.worker.storage.outbox[row.message_id].handled_at is None
    assert nxt.acks == 1
    assert rig.worker.storage.outbox[other.message_id].handled_at is not None
    assert rig.counter.count(str(row.message_id)) == 0
    poison = next(e for e in entries(stream) if e["action"] == "subscriber.poison_message")
    assert poison["level"] == "ERROR"
    assert (poison["message_id"], poison["count"]) == (str(row.message_id), 5)


@pytest.mark.case("MQ-10")
@pytest.mark.parametrize("failures", [1, QUARANTINE_THRESHOLD - 1, QUARANTINE_THRESHOLD])
async def test_poison_threshold_boundary(rig: Rig, failures: int) -> None:
    message_id = uuid7()
    rig.handler = scripted(TaskOutcome.handler_error(sha(b"body"), message_id))
    async with rig.supervised():
        for _ in range(failures):
            await rig.deliver(raw(b"body"))
            await rig.resumed()
    quarantined = failures >= QUARANTINE_THRESHOLD
    assert rig.quarantine.attempts == int(quarantined)
    assert rig.events.count("ack") == int(quarantined)
    assert rig.events.count("release") == failures - int(quarantined)


@pytest.mark.case("MQ-06", "MQ-10")
async def test_unconfirmed_poison_quarantine_is_retried_on_the_next_failure(rig: Rig) -> None:
    message_id = uuid7()
    rig.handler = scripted(TaskOutcome.handler_error(sha(b"body"), message_id))
    rig.quarantine.errors = [PublishFailed(PublishErrorCode.RETURNED)]
    async with rig.supervised():
        for _ in range(QUARANTINE_THRESHOLD):
            await rig.deliver(raw(b"body"))
            await rig.resumed()
        assert rig.events.count("ack") == 0
        assert rig.quarantine.attempts == 1
        last = await rig.deliver(raw(b"body"))
    assert last.acks == 1
    assert rig.quarantine.attempts == 2
    assert len(rig.quarantine.published) == 1


@pytest.mark.case("MQ-10")
async def test_handler_crash_is_counted_by_body_hash(rig: Rig, stream: io.StringIO) -> None:
    async def crash(_message: IncomingMessage) -> TaskOutcome:
        raise ValueError("bug outside the handler's own guard")

    rig.handler = crash
    body = b'{"secret-marker": 1}'
    async with rig.supervised():
        for _ in range(QUARANTINE_THRESHOLD):
            await rig.deliver(raw(body))
            await rig.resumed()
    [envelope] = rig.quarantine.published
    assert envelope.reason == "handler_error"
    assert envelope.source_message_id is None
    assert envelope.body_sha256 == sha(body)
    assert rig.events[-2:] == ["publish", "ack"]
    crashed = [e for e in entries(stream) if e["action"] == "subscriber.handler_crashed"]
    assert len(crashed) == QUARANTINE_THRESHOLD
    assert crashed[0]["error_type"] == "ValueError"
    assert crashed[0]["message_id"] == "sha256:" + sha(body)
    assert "secret-marker" not in stream.getvalue()
    assert "bug outside" not in stream.getvalue()


async def test_streak_survives_a_storage_outage(rig: Rig) -> None:
    message_id = uuid7()
    error = TaskOutcome.handler_error(sha(b"body"), message_id)
    retry = TaskOutcome.retry(message_id)
    rig.handler = scripted(error, error, retry, error, error, error)
    async with rig.supervised():
        for _ in range(6):
            await rig.deliver(raw(b"body"))
            await rig.resumed()
    assert rig.quarantine.attempts == 1
    assert rig.probe.calls == 1


async def test_storage_retries_of_one_message_signal_the_operator(
    rig: Rig, stream: io.StringIO
) -> None:
    # The probe passes, the message keeps failing on storage: never quarantined (MQ-08),
    # but no longer silent either.
    message_id = uuid7()
    rig.handler = scripted(TaskOutcome.retry(message_id))
    rounds = QUARANTINE_THRESHOLD + 1
    async with rig.supervised():
        for _ in range(rounds):
            await rig.deliver(raw(b"body"))
            await rig.resumed()
    stuck = [e for e in entries(stream) if e["action"] == "subscriber.retry_stuck"]
    assert [e["count"] for e in stuck] == [QUARANTINE_THRESHOLD, QUARANTINE_THRESHOLD + 1]
    assert {(e["level"], e["message_id"], e["reason"]) for e in stuck} == {
        ("ERROR", str(message_id), "storage_unavailable")
    }
    assert rig.quarantine.attempts == 0
    assert rig.events.count("release") == rounds


async def test_retry_bookkeeping_failure_never_counts_toward_quarantine(
    rig: Rig, stream: io.StringIO, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A RETRY is never quarantined (MQ-08), not even when counting it breaks.
    def broken_record(_key: str) -> int:
        raise RuntimeError("counter bug")

    monkeypatch.setattr(rig.subscriber._retries, "record", broken_record)
    rig.handler = scripted(TaskOutcome.retry(uuid7()))
    rounds = QUARANTINE_THRESHOLD + 1
    async with rig.supervised():
        for _ in range(rounds):
            await rig.deliver(raw(b"body"))
            await rig.resumed()
    assert rig.quarantine.attempts == 0
    assert len(rig.counter) == 0
    assert rig.events.count("release") == rounds
    assert actions(stream).count("subscriber.retry_uncounted") == rounds
    assert "subscriber.dispatch_failed" not in actions(stream)


async def test_ack_ends_a_retry_streak(rig: Rig, stream: io.StringIO) -> None:
    message_id = uuid7()
    retry = TaskOutcome.retry(message_id)
    done = TaskOutcome.ack("processed", message_id)
    outcomes = [retry] * (QUARANTINE_THRESHOLD - 1) + [done] + [retry] * 2
    rig.handler = scripted(*outcomes, retry)
    async with rig.supervised():
        for _ in outcomes:
            await rig.deliver(raw(b"body"))
            await rig.resumed()
    assert "subscriber.retry_stuck" not in actions(stream)


async def test_counter_memory_is_bounded() -> None:
    rig = Rig(make_worker(), counter_size=3)
    async with rig.supervised():
        for index in range(20):
            body = f"body-{index}".encode()
            rig.handler = scripted(TaskOutcome.handler_error(sha(body), uuid7()))
            await rig.deliver(raw(body))
            await rig.resumed()
            assert len(rig.counter) <= 3
    assert rig.quarantine.attempts == 0


@pytest.mark.case("MQ-10")
async def test_ack_ends_the_streak_under_both_keys(rig: Rig) -> None:
    """Escaped crashes count by the body hash; an ack by message id must end that streak too."""
    message_id = uuid7()
    crashes = [True] * (QUARANTINE_THRESHOLD - 1) + [False, True]

    async def handle(_message: IncomingMessage) -> TaskOutcome:
        if crashes.pop(0):
            raise RuntimeError("bug outside the handler's own guard")
        return TaskOutcome.ack("handled", message_id)

    rig.handler = handle
    async with rig.supervised():
        for _ in range(QUARANTINE_THRESHOLD - 1):
            await rig.deliver(raw(b"body"))
            await rig.resumed()
        assert rig.counter.count("sha256:" + sha(b"body")) == QUARANTINE_THRESHOLD - 1
        acked = await rig.deliver(raw(b"body"))
        assert acked.acks == 1
        assert len(rig.counter) == 0
        await rig.deliver(raw(b"body"))
        await rig.resumed()
    # A fresh streak of one, not the fifth failure in a row.
    assert rig.counter.count("sha256:" + sha(b"body")) == 1
    assert rig.quarantine.attempts == 0


@dataclass
class _BrokenDelivery:
    """A delivery whose properties cannot be read; the body too unless ``body_ok``."""

    events: Events
    body_ok: bool = False
    acks: int = 0
    releases: int = 0

    @property
    def message(self) -> IncomingMessage:
        raise RuntimeError("cannot read the delivery")

    @property
    def body(self) -> bytes:
        if not self.body_ok:
            raise RuntimeError("cannot read the body")
        return b"unreadable properties"

    async def ack(self) -> None:
        self.acks += 1
        self.events.append("ack")

    async def release(self) -> None:
        self.releases += 1
        self.events.append("release")


@pytest.mark.case("FLT-10")
async def test_bug_in_dispatch_pauses_and_requeues(rig: Rig, stream: io.StringIO) -> None:
    async with rig.supervised():
        await rig.subscriber.deliver(_BrokenDelivery(rig.events))
        assert rig.subscriber.paused
        await rig.resumed()
    assert rig.events == ["stop", "release", "sleep 1", "start"]
    assert rig.handled == []
    failed = next(e for e in entries(stream) if e["action"] == "subscriber.dispatch_failed")
    assert (failed["level"], failed["error_type"]) == ("ERROR", "RuntimeError")
    uncounted = next(e for e in entries(stream) if e["action"] == "subscriber.dispatch_uncounted")
    assert uncounted["error_code"] == "RuntimeError"
    paused = next(e for e in entries(stream) if e["action"] == "subscriber.paused")
    assert paused["reason"] == "handler_error"


@pytest.mark.case("MQ-10", "FLT-10")
async def test_dispatch_failure_with_a_readable_body_is_counted_and_quarantined(
    rig: Rig, stream: io.StringIO
) -> None:
    # It used to pause and come back forever, blocking the head of the queue.
    deliveries = [_BrokenDelivery(rig.events, body_ok=True) for _ in range(QUARANTINE_THRESHOLD)]
    async with rig.supervised():
        for delivery in deliveries:
            await rig.subscriber.deliver(delivery)
            await rig.resumed()
    digest = sha(b"unreadable properties")
    assert [d.releases for d in deliveries] == [1] * (QUARANTINE_THRESHOLD - 1) + [0]
    assert deliveries[-1].acks == 1
    [envelope] = rig.quarantine.published
    assert (envelope.reason, envelope.body_sha256) == ("handler_error", digest)
    assert envelope.source_message_id is None
    assert rig.counter.count("sha256:" + digest) == 0
    poison = next(e for e in entries(stream) if e["action"] == "subscriber.poison_message")
    assert (poison["message_id"], poison["count"]) == ("sha256:" + digest, QUARANTINE_THRESHOLD)


async def test_dispatch_failure_without_a_readable_body_is_never_quarantined(rig: Rig) -> None:
    async with rig.supervised():
        for _ in range(QUARANTINE_THRESHOLD + 1):
            await rig.subscriber.deliver(_BrokenDelivery(rig.events))
            await rig.resumed()
    assert rig.quarantine.attempts == 0
    assert rig.events.count("release") == QUARANTINE_THRESHOLD + 1


async def test_failure_after_the_ack_pauses_nothing(
    rig: Rig, stream: io.StringIO, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken_clear(_key: str) -> None:
        raise RuntimeError("counter bug")

    monkeypatch.setattr(rig.counter, "clear", broken_clear)
    rig.handler = scripted(TaskOutcome.ack("processed", uuid7()))
    delivery = await rig.deliver(raw(b"x"))
    assert (delivery.acks, delivery.releases) == (1, 0)
    assert not rig.subscriber.paused
    assert actions(stream) == ["subscriber.dispatch_failed"]


async def test_mapping_and_counting_both_failing_still_pause(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, stream: io.StringIO
) -> None:
    def broken(*_args: object) -> None:
        raise RuntimeError("diagnostics bug")

    monkeypatch.setattr(module, "_diagnostics", broken)
    subscriber = Subscriber(
        scripted(TaskOutcome(Disposition.QUARANTINE, "invalid_envelope")),
        rig.quarantine,
        rig.probe,
        sleep=rig.sleep,
        threshold=1,
    )
    delivery = FakeDelivery(raw(b"x"), rig.events)
    await subscriber.deliver(delivery)
    assert subscriber.paused
    assert actions(stream).count("subscriber.dispatch_failed") == 2
    assert (delivery.acks, delivery.releases) == (0, 0)  # held for the supervisor
    assert rig.quarantine.attempts == 0


async def test_bug_in_the_poison_counter_pauses_and_requeues(rig: Rig) -> None:
    def explode() -> float:
        raise RuntimeError("clock bug")

    rig.counter._clock = explode
    rig.handler = scripted(TaskOutcome.handler_error(sha(b"x"), uuid7()))
    async with rig.supervised():
        delivery = await rig.deliver(raw(b"x"))
        await rig.resumed()
    assert (delivery.acks, delivery.releases) == (0, 1)
    assert rig.events == ["stop", "release", "sleep 1", "start"]


# --- double settlement ------------------------------------------------------------------


async def test_settlement_never_acks_twice(stream: io.StringIO) -> None:
    events: Events = []
    delivery = FakeDelivery(raw(b"x"), events)
    settlement = Settlement(delivery)
    assert [settlement.settled] == [False]
    await settlement.ack()
    await settlement.ack()
    await settlement.release()
    assert settlement.settled
    assert settlement.delivery is delivery
    assert (delivery.acks, delivery.releases) == (1, 0)
    assert actions(stream).count("subscriber.already_settled") == 2


async def test_settlement_counts_a_failed_ack_as_settled() -> None:
    delivery = FakeDelivery(raw(b"x"), [], ack_error=ConnectionError())
    settlement = Settlement(delivery)
    with pytest.raises(ConnectionError):
        await settlement.ack()
    await settlement.ack()
    await settlement.release()
    assert (delivery.acks, delivery.releases) == (1, 0)


async def test_failed_release_is_logged_not_raised(stream: io.StringIO) -> None:
    delivery = FakeDelivery(raw(b"x"), [], release_error=ConnectionError())
    await Settlement(delivery).release()
    assert delivery.releases == 1
    warning = next(e for e in entries(stream) if e["action"] == "subscriber.release_failed")
    assert warning["error_code"] == "ConnectionError"


# --- supervisor -------------------------------------------------------------------------


async def test_failed_stop_ends_the_run_without_release(rig: Rig, stream: io.StringIO) -> None:
    # The consumer may still be registered: a reject would hand the delivery straight back
    # to it, a start would add a second consumer. The worker restarts instead.
    rig.consumption.stop_error = ConnectionError("channel gone")
    rig.handler = scripted(TaskOutcome.retry(uuid7()))
    delivery = await rig.deliver(raw(b"x"))
    with pytest.raises(module.SubscriptionStuck):
        await rig.subscriber.run(rig.consumption)
    assert rig.events == ["stop"]
    assert (delivery.acks, delivery.releases) == (0, 0)
    assert "subscriber.stop_failed" in actions(stream)


async def test_stop_during_a_pause_never_resubscribes(rig: Rig, stream: io.StringIO) -> None:
    rig.handler = scripted(TaskOutcome.handler_error(sha(b"x"), uuid7()))
    rig.sleep.gate = asyncio.Event()
    async with rig.supervised():
        await rig.deliver(raw(b"x"))
        await until(lambda: rig.sleep.delays == [1])
        await rig.subscriber.stop(rig.consumption)  # the worker shuts down
        rig.sleep.gate.set()  # the pause ends before run() is cancelled
        await until(lambda: "subscriber.resume_skipped" in actions(stream))
        assert not rig.consumption.running
    assert rig.events == ["stop", "release", "sleep 1", "stop"]


async def test_stop_while_the_consumer_registers_cancels_it_again(
    rig: Rig, stream: io.StringIO
) -> None:
    registering = asyncio.Event()
    registered = asyncio.Event()
    start = rig.consumption.start

    async def slow_start() -> None:
        registering.set()
        await registered.wait()
        await start()

    rig.consumption.start = slow_start  # type: ignore[method-assign]
    rig.handler = scripted(TaskOutcome.handler_error(sha(b"x"), uuid7()))
    async with rig.supervised():
        await rig.deliver(raw(b"x"))
        await registering.wait()
        await rig.subscriber.stop(rig.consumption)
        registered.set()
        await until(lambda: "subscriber.resume_skipped" in actions(stream))
        assert not rig.consumption.running
    assert rig.events == ["stop", "release", "sleep 1", "stop", "start", "stop"]
    assert "subscriber.resumed" not in actions(stream)


async def test_failed_resubscribe_is_retried_with_backoff(rig: Rig, stream: io.StringIO) -> None:
    rig.consumption.start_errors = [ConnectionError(), OSError()]
    rig.handler = scripted(TaskOutcome.handler_error(sha(b"x"), uuid7()))
    async with rig.supervised():
        await rig.deliver(raw(b"x"))
        await rig.resumed()
    assert rig.events == [
        "stop",
        "release",
        "sleep 1",
        "start",
        "sleep 2",
        "start",
        "sleep 4",
        "start",
    ]
    assert actions(stream).count("subscriber.resubscribe_failed") == 2
    assert actions(stream)[-1] == "subscriber.resumed"


async def test_delivery_during_pause_is_held_not_processed(rig: Rig) -> None:
    rig.handler = scripted(TaskOutcome.retry(uuid7()))
    rig.sleep.gate = asyncio.Event()
    async with rig.supervised():
        first = await rig.deliver(raw(b"first"))
        await until(lambda: rig.sleep.delays == [1])
        # A reconnect restored the consumer before the pause ended.
        second = await rig.deliver(raw(b"second"))
        assert [m.body for m in rig.handled] == [b"first"]
        rig.sleep.gate.set()
        await rig.resumed()
    assert (first.releases, second.releases) == (1, 1)
    assert (first.acks, second.acks) == (0, 0)
    assert rig.events == ["stop", "release", "sleep 1", "probe", "release", "start"]


async def test_pause_requested_before_supervisor_starts(rig: Rig) -> None:
    rig.handler = scripted(TaskOutcome.retry(uuid7()))
    await rig.deliver(raw(b"x"))
    assert rig.subscriber.paused
    async with rig.supervised():
        await rig.resumed()
    assert rig.events == ["stop", "release", "sleep 1", "probe", "start"]


@pytest.mark.parametrize(
    ("first", "second", "probed"),
    [
        (Disposition.HANDLER_ERROR, Disposition.RETRY, True),
        (Disposition.RETRY, Disposition.HANDLER_ERROR, True),
        (Disposition.HANDLER_ERROR, Disposition.HANDLER_ERROR, False),
    ],
)
async def test_concurrent_pauses_merge(
    rig: Rig, first: Disposition, second: Disposition, probed: bool
) -> None:
    gates = {b"a": asyncio.Event(), b"b": asyncio.Event()}
    kinds = {b"a": first, b"b": second}

    async def handle(message: IncomingMessage) -> TaskOutcome:
        await gates[message.body].wait()
        if kinds[message.body] is Disposition.RETRY:
            return TaskOutcome.retry(uuid7())
        return TaskOutcome.handler_error(sha(message.body), uuid7())

    rig.handler = handle
    a = asyncio.create_task(rig.deliver(raw(b"a")))
    b = asyncio.create_task(rig.deliver(raw(b"b")))
    await until(lambda: len(rig.handled) == 2)
    gates[b"a"].set()
    await a
    gates[b"b"].set()
    await b
    async with rig.supervised():
        await rig.resumed()
    assert rig.events.count("release") == 2
    assert ("probe" in rig.events) is probed


# --- cancellation -----------------------------------------------------------------------


async def test_cancelled_handler_propagates_without_settling(rig: Rig) -> None:
    started = asyncio.Event()

    async def hang(_message: IncomingMessage) -> TaskOutcome:
        started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    rig.handler = hang
    delivery = rig.delivery(raw(b"x"))
    task = asyncio.create_task(rig.subscriber.deliver(delivery))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert rig.events == []
    assert not rig.subscriber.paused


async def test_cancelled_quarantine_publish_does_not_ack(rig: Rig) -> None:
    rig.quarantine.block = asyncio.Event()
    delivery = rig.delivery(raw(b"{not json"))
    task = asyncio.create_task(rig.subscriber.deliver(delivery))
    await until(lambda: rig.quarantine.attempts == 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert delivery.acks == 0
    assert rig.events == ["publish"]


async def test_cancelled_supervisor_stops_during_pause(rig: Rig) -> None:
    rig.handler = scripted(TaskOutcome.retry(uuid7()))
    rig.sleep.gate = asyncio.Event()
    async with rig.supervised() as task:
        await rig.deliver(raw(b"x"))
        await until(lambda: rig.sleep.delays == [1])
    assert task.cancelled()
    assert "start" not in rig.events


# --- adapter and wiring -----------------------------------------------------------------


class _Channel:
    """The two aiormq channel calls a delivery makes."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, int, bool]] = []
        self.is_closed = False

    async def basic_ack(self, delivery_tag: int, multiple: bool = False) -> None:
        self.calls.append(("ack", delivery_tag, multiple))

    async def basic_reject(self, delivery_tag: int, requeue: bool = True) -> None:
        self.calls.append(("reject", delivery_tag, requeue))


def _aio_message(channel: _Channel, body: bytes, **properties: Any) -> AioIncomingMessage:
    delivered = DeliveredMessage(
        delivery=Basic.Deliver(consumer_tag="ctag", delivery_tag=7, routing_key="payments.new"),
        header=ContentHeader(properties=Basic.Properties(**properties)),
        body=body,
        channel=cast(AbstractChannel, channel),
    )
    return AioIncomingMessage(delivered)


async def test_rabbit_delivery_reads_raw_properties_and_settles() -> None:
    channel = _Channel()
    message_id, payment_id = str(uuid7()), str(uuid7())
    delivery = RabbitDelivery(
        _aio_message(
            channel,
            b"{}",
            message_id=message_id,
            correlation_id=payment_id,
            message_type="payment.process",
            content_type="application/json",
        )
    )
    assert delivery.message == IncomingMessage(
        body=b"{}",
        message_id=message_id,
        correlation_id=payment_id,
        type="payment.process",
        content_type="application/json",
    )
    assert delivery.body == b"{}"
    await delivery.ack()
    assert channel.calls == [("ack", 7, False)]
    other = RabbitDelivery(_aio_message(channel, b"{}"))
    await other.release()
    assert channel.calls[-1] == ("reject", 7, True)


async def test_on_message_ignores_faststream_generated_ids(rig: Rig) -> None:
    """A forged message without ids must not pass with ids FastStream made up for it."""
    channel = _Channel()
    aio = _aio_message(channel, b"{not json")
    message = RabbitMessage(raw_message=aio, body=aio.body)
    assert message.message_id  # FastStream's own random fallback
    await rig.subscriber.on_message(message)
    [seen] = rig.handled
    assert (seen.message_id, seen.correlation_id, seen.type) == (None, None, None)
    assert channel.calls == [("ack", 7, False)]
    assert rig.quarantine.published[0].reason == "invalid_envelope"


def test_attach_registers_the_single_manual_ack_subscription(rig: Rig) -> None:
    broker = rabbit.create_broker(WorkerSettings(app_env=AppEnv.TEST), SecretStr("e" * 64))
    registered = module.attach(broker, rig.subscriber)
    assert list(broker.subscribers) == [registered]
    assert registered.queue.name == "payments.new"


def test_backoff_sequence_and_reset() -> None:
    backoff = Backoff()
    assert [backoff.next() for _ in range(8)] == [1, 2, 4, 8, 16, 30, 30, 30]
    backoff.reset()
    assert backoff.next() == 1
    small = Backoff(0.01, 0.05)
    assert [small.next() for _ in range(5)] == [0.01, 0.02, 0.04, 0.05, 0.05]


@pytest.mark.parametrize(("initial", "cap"), [(0, 30), (-1, 30), (2, 1)])
def test_backoff_rejects_bad_bounds(initial: float, cap: float) -> None:
    with pytest.raises(ValueError, match="backoff"):
        Backoff(initial, cap)


def test_threshold_must_be_positive(rig: Rig) -> None:
    with pytest.raises(ValueError, match="threshold"):
        Subscriber(rig.worker.handle, rig.quarantine, rig.probe, threshold=0)


def test_defaults_follow_the_spec(rig: Rig) -> None:
    subscriber = Subscriber(rig.worker.handle, rig.quarantine, rig.probe)
    assert not subscriber.paused
    assert module.RESUBSCRIBE_INITIAL_SECONDS == 1.0
    assert module.RESUBSCRIBE_MAX_SECONDS == 30.0
    assert QUARANTINE_THRESHOLD == 5


async def test_logs_never_carry_the_body(rig: Rig, stream: io.StringIO) -> None:
    secret = b'{"webhook_url": "https://user:pw@example.com/hook", "card": "4111"}'
    rig.quarantine.errors = [PublishFailed(PublishErrorCode.UNAVAILABLE)]
    async with rig.supervised():
        await rig.deliver(raw(secret))
        await rig.resumed()
        await rig.deliver(raw(secret))
    text = stream.getvalue()
    for fragment in ("example.com", "4111", "webhook_url", "pw@"):
        assert fragment not in text
    ids = {entry["message_id"] for entry in entries(stream) if "message_id" in entry}
    assert ids == {"sha256:" + sha(secret)}


# --- exact entries (§8.4: an operator finds the pause and its cause by action and reason) --


def logged(buffer: io.StringIO) -> list[dict[str, Any]]:
    """The subscriber's entries without the fields that change on every run.

    ``frames`` is reduced to its presence: ``exc=True`` must add it, its lines may move.
    """
    found = []
    for entry in entries(buffer):
        if not entry.pop("logger").endswith("subscriber"):
            continue
        del entry["ts"], entry["service"]
        if "frames" in entry:
            entry["frames"] = True
        found.append(entry)
    return found


def resumed() -> dict[str, Any]:
    return {"level": "INFO", "action": "subscriber.resumed"}


def paused(reason: str) -> dict[str, Any]:
    return {
        "level": "WARNING",
        "action": "subscriber.paused",
        "reason": reason,
        "delay_seconds": 1.0,
    }


async def test_failed_ack_is_logged_and_pauses_as_ack_failed(rig: Rig, stream: io.StringIO) -> None:
    message = raw(b"{not json")
    delivery = rig.delivery(message)
    delivery.ack_error = ConnectionError("channel closed")
    async with rig.supervised():
        await rig.subscriber.deliver(delivery)
        await rig.resumed()
    key = "sha256:" + sha(message.body)
    assert logged(stream) == [
        {
            "level": "INFO",
            "action": "subscriber.quarantine_published",
            "message_id": key,
            "reason": "invalid_envelope",
        },
        {
            "level": "ERROR",
            "action": "subscriber.ack_failed",
            "message_id": key,
            "error_code": "ConnectionError",
        },
        paused("ack_failed"),
        resumed(),
    ]


async def test_unexpected_quarantine_error_is_logged_and_pauses_unconfirmed(
    rig: Rig, stream: io.StringIO
) -> None:
    message = raw(b"{not json")
    rig.quarantine.errors = [RuntimeError("channel bug")]
    async with rig.supervised():
        await rig.deliver(message)
        await rig.resumed()
    assert logged(stream) == [
        {
            "level": "ERROR",
            "action": "subscriber.quarantine_error",
            "error_code": "RuntimeError",
            "error_type": "RuntimeError",
            "frames": True,
        },
        {
            "level": "ERROR",
            "action": "subscriber.quarantine_unconfirmed",
            "message_id": "sha256:" + sha(message.body),
            "reason": "invalid_envelope",
            "error_code": "RuntimeError",
        },
        paused("quarantine_unconfirmed"),
        resumed(),
    ]


async def test_refused_quarantine_is_logged_by_code_only(rig: Rig, stream: io.StringIO) -> None:
    message = raw(b"{not json")
    rig.quarantine.errors = [PublishFailed(PublishErrorCode.NACKED)]
    async with rig.supervised():
        await rig.deliver(message)
        await rig.resumed()
    assert logged(stream) == [
        {
            "level": "ERROR",
            "action": "subscriber.quarantine_unconfirmed",
            "message_id": "sha256:" + sha(message.body),
            "reason": "invalid_envelope",
            "error_code": PublishErrorCode.NACKED.value,
        },
        paused("quarantine_unconfirmed"),
        resumed(),
    ]


async def test_handler_error_is_logged_and_pauses_as_handler_error(
    rig: Rig, stream: io.StringIO
) -> None:
    source = uuid7()
    rig.handler = scripted(TaskOutcome.handler_error(sha(b"x"), source))
    async with rig.supervised():
        await rig.deliver(raw(b"x"))
        await rig.resumed()
    assert logged(stream) == [
        {
            "level": "ERROR",
            "action": "subscriber.handler_error",
            "message_id": str(source),
            "count": 1,
            "reason": "handler_error",
        },
        paused("handler_error"),
        resumed(),
    ]


async def test_handler_crash_is_logged_by_body_hash(rig: Rig, stream: io.StringIO) -> None:
    async def crash(_message: IncomingMessage) -> TaskOutcome:
        raise RuntimeError("bug")

    rig.handler = crash
    async with rig.supervised():
        await rig.deliver(raw(b"x"))
        await rig.resumed()
    key = "sha256:" + sha(b"x")
    assert logged(stream) == [
        {
            "level": "ERROR",
            "action": "subscriber.handler_crashed",
            "message_id": key,
            "error_type": "RuntimeError",
            "frames": True,
        },
        {
            "level": "ERROR",
            "action": "subscriber.handler_error",
            "message_id": key,
            "count": 1,
            "reason": "handler_error",
        },
        paused("handler_error"),
        resumed(),
    ]


async def test_failed_stop_is_logged_exactly(rig: Rig, stream: io.StringIO) -> None:
    # A failed basic.cancel ends the run (SubscriptionStuck): no pause, no resubscription.
    rig.consumption.stop_error = ConnectionError("channel gone")
    rig.handler = scripted(TaskOutcome.retry(uuid7()))
    await rig.deliver(raw(b"x"))
    with pytest.raises(module.SubscriptionStuck) as stuck:
        await rig.subscriber.run(rig.consumption)
    assert str(stuck.value) == "basic.cancel failed"
    assert stuck.value.__cause__ is None
    assert stuck.value.__suppress_context__
    assert logged(stream) == [
        {
            "level": "ERROR",
            "action": "subscriber.stop_failed",
            "error_code": "ConnectionError",
            "error_type": "ConnectionError",
            "frames": True,
        },
    ]


async def test_second_settlement_names_the_refused_action(stream: io.StringIO) -> None:
    settlement = Settlement(FakeDelivery(raw(b"x"), []))
    await settlement.release()
    await settlement.ack()
    await settlement.release()
    assert logged(stream) == [
        {"level": "ERROR", "action": "subscriber.already_settled", "reason": "ack"},
        {"level": "ERROR", "action": "subscriber.already_settled", "reason": "release"},
    ]


@pytest.mark.parametrize("threshold", [-1, 0])
def test_threshold_below_one_is_refused_exactly(rig: Rig, threshold: int) -> None:
    with pytest.raises(ValueError, match=r"^threshold must be at least 1$"):
        Subscriber(rig.worker.handle, rig.quarantine, rig.probe, threshold=threshold)


async def test_threshold_of_one_quarantines_the_first_handler_error(rig: Rig) -> None:
    subscriber = Subscriber(
        scripted(TaskOutcome.handler_error(sha(b"x"), uuid7())),
        rig.quarantine,
        rig.probe,
        threshold=1,
    )
    delivery = rig.delivery(raw(b"x"))
    await subscriber.deliver(delivery)
    assert len(rig.quarantine.published) == 1
    assert (delivery.acks, delivery.releases) == (1, 0)
    assert not subscriber.paused


async def test_merged_pause_is_logged_with_the_reason_that_needs_the_probe(
    rig: Rig, stream: io.StringIO
) -> None:
    gates = {b"a": asyncio.Event(), b"b": asyncio.Event()}

    async def handle(message: IncomingMessage) -> TaskOutcome:
        await gates[message.body].wait()
        if message.body == b"b":
            return TaskOutcome.retry(uuid7())
        return TaskOutcome.handler_error(sha(message.body), uuid7())

    rig.handler = handle
    a = asyncio.create_task(rig.deliver(raw(b"a")))
    b = asyncio.create_task(rig.deliver(raw(b"b")))
    await until(lambda: len(rig.handled) == 2)
    gates[b"a"].set()
    await a
    gates[b"b"].set()
    await b
    async with rig.supervised():
        await rig.resumed()
    assert [e for e in logged(stream) if e["action"] == "subscriber.paused"] == [
        paused("storage_unavailable")
    ]


async def test_failed_resubscribe_is_logged_exactly(rig: Rig, stream: io.StringIO) -> None:
    rig.consumption.start_errors = [ConnectionError()]
    rig.handler = scripted(TaskOutcome.handler_error(sha(b"x"), uuid7()))
    async with rig.supervised():
        await rig.deliver(raw(b"x"))
        await rig.resumed()
    assert [e for e in logged(stream) if e["action"] != "subscriber.handler_error"] == [
        paused("handler_error"),
        {
            "level": "ERROR",
            "action": "subscriber.resubscribe_failed",
            "error_code": "ConnectionError",
            "delay_seconds": 2.0,
        },
        resumed(),
    ]
