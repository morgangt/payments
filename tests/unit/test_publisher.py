"""The Publisher loop with a fake store, a fake broker and a fake clock (spec §5.3).

The real PostgreSQL leases and the real broker (return, nack, broker restart, two Publishers)
are covered in ``tests/integration/test_publisher.py``.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import aio_pika
import pytest
from aio_pika.abc import DeliveryMode
from aio_pika.exceptions import AMQPError
from hypothesis import given
from hypothesis import strategies as st

from payments.adapters.rabbit import (
    DEAD_ROUTE,
    WORK_ROUTE,
    InvalidMessage,
    PublishErrorCode,
    PublishFailed,
    Route,
    TopologyMismatch,
)
from payments.db.listen import WakeReason, Wakeup
from payments.db.outbox import (
    ClaimedTask,
    CorruptTask,
    Lease,
    OutboxStorageError,
    PublishFailure,
    StorageErrorCode,
)
from payments.domain.constants import PUBLISH_DELAY_WARNING_SECONDS, TaskKind
from payments.domain.messages import build_envelope
from payments.observability import ALLOWED_FIELDS, JsonFormatter
from payments.worker import publisher as publisher_module
from payments.worker.publisher import (
    LEASE_MARGIN_SECONDS,
    STORAGE_BACKOFF_CAP_SECONDS,
    TOPOLOGY_HEAL_INTERVAL_SECONDS,
    Outcome,
    Publisher,
    failure_for,
    storage_backoff_seconds,
)

pytestmark = [pytest.mark.unit, pytest.mark.timeout(30)]

TIMEOUT = 5.0
LOGGER = "payments.worker.publisher"


# --- fakes --------------------------------------------------------------------------------


def make_task(
    kind: TaskKind = TaskKind.PAYMENT_PROCESS,
    *,
    publish_attempts: int = 1,
    overdue: float = 0.0,
) -> ClaimedTask:
    outbox_id = uuid.uuid7()
    payment_id = uuid.uuid7()
    attempt = 3 if kind in (TaskKind.PAYMENT_DEAD, TaskKind.WEBHOOK_DEAD) else 1
    extra: dict[str, str] = {}
    if kind in (TaskKind.WEBHOOK_SEND, TaskKind.WEBHOOK_DEAD):
        extra["event_id"] = str(uuid.uuid7())
    if kind is TaskKind.PAYMENT_DEAD:
        extra |= {"reason": "processing_exhausted", "source_message_id": str(uuid.uuid7())}
    if kind is TaskKind.WEBHOOK_DEAD:
        extra |= {"reason": "http_5xx", "source_message_id": str(uuid.uuid7())}
    envelope = build_envelope(
        kind=kind,
        message_id=str(outbox_id),
        payment_id=str(payment_id),
        attempt=attempt,
        **extra,
    )
    return ClaimedTask(
        lease=Lease(outbox_id, uuid.uuid7(), publish_attempts),
        payment_id=payment_id,
        kind=kind,
        attempt=attempt,
        request_id=uuid.uuid7(),
        envelope=envelope,
        overdue_seconds=overdue,
    )


def retry_of(task: ClaimedTask) -> ClaimedTask:
    """The same row claimed again after a failure: a new lease, the same stored envelope."""
    lease = Lease(task.outbox_id, uuid.uuid7(), task.lease.publish_attempts + 1)
    return dataclasses.replace(task, lease=lease)


def heartbeat_of(publisher: Publisher) -> float | None:
    # A call, not the property: mypy would narrow ``last_heartbeat`` across awaits.
    return publisher.last_heartbeat


type Claim = ClaimedTask | BaseException | None
type Hang = Callable[[], Awaitable[None]]


async def hang() -> None:
    await asyncio.Event().wait()


def storage_error() -> OutboxStorageError:
    return OutboxStorageError(StorageErrorCode.CONNECTION)


@dataclass
class FakeStore:
    """Scripted outbox; an exhausted claim script means nothing is due."""

    claims: list[Claim] = field(default_factory=list)
    mark_results: list[bool | BaseException] = field(default_factory=list)
    failure_results: list[float | BaseException | None] = field(default_factory=list)
    release_result: bool | BaseException | Hang = True
    lease_seconds: int = int(TIMEOUT + 10)
    claimed: int = 0
    published: list[Lease] = field(default_factory=list)
    failures: list[tuple[Lease, PublishFailure]] = field(default_factory=list)
    released: list[Lease] = field(default_factory=list)
    on_claim: Callable[[], None] | None = None

    async def claim_next(self) -> ClaimedTask | None:
        self.claimed += 1
        if self.on_claim is not None:
            self.on_claim()
        if not self.claims:
            return None
        result = self.claims.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result

    async def mark_published(self, lease: Lease) -> bool:
        self.published.append(lease)
        result = self.mark_results.pop(0) if self.mark_results else True
        if isinstance(result, BaseException):
            raise result
        return result

    async def record_failure(self, lease: Lease, failure: PublishFailure) -> float | None:
        self.failures.append((lease, failure))
        result = self.failure_results.pop(0) if self.failure_results else 1.0
        if isinstance(result, BaseException):
            raise result
        return result

    async def release(self, lease: Lease) -> bool:
        self.released.append(lease)
        result = self.release_result
        if isinstance(result, BaseException):
            raise result
        if isinstance(result, bool):
            return result
        await result()
        return True


type PublishResult = BaseException | Hang | None


@dataclass
class FakeBroker:
    """Scripted publish results; an exhausted script means ``basic.ack``."""

    results: list[PublishResult] = field(default_factory=list)
    sent: list[tuple[Route, aio_pika.Message]] = field(default_factory=list)
    started: asyncio.Event = field(default_factory=asyncio.Event)

    async def publish(self, route: Route, message: aio_pika.Message) -> None:
        self.sent.append((route, message))
        self.started.set()
        result = self.results.pop(0) if self.results else None
        if isinstance(result, BaseException):
            raise result
        if result is not None:
            await result()


@dataclass
class FakeWakeup:
    """Counts waits; ``on_wait`` runs before each one returns."""

    waits: int = 0
    notified: int = 0
    on_wait: Callable[[int], None] | None = None

    async def wait(self) -> WakeReason:
        self.waits += 1
        if self.on_wait is not None:
            self.on_wait(self.waits)
        await asyncio.sleep(0)
        return WakeReason.POLL

    def notify(self) -> None:
        self.notified += 1


@dataclass
class FakeClock:
    now: float = 1000.0

    def __call__(self) -> float:
        return self.now


@dataclass
class Healer:
    results: list[BaseException | Hang | None] = field(default_factory=list)
    calls: int = 0
    on_call: Callable[[], None] | None = None

    async def __call__(self) -> None:
        self.calls += 1
        if self.on_call is not None:
            self.on_call()
        result = self.results.pop(0) if self.results else None
        if isinstance(result, BaseException):
            raise result
        if result is not None:
            await result()


@dataclass
class Rig:
    store: FakeStore
    broker: FakeBroker
    wakeup: FakeWakeup
    clock: FakeClock
    healer: Healer
    backoffs: list[int]
    publisher: Publisher


def rig(
    *,
    claims: list[Claim] | None = None,
    results: list[PublishResult] | None = None,
    heal: bool = True,
    heartbeat: Callable[[], None] | None = None,
    backoff: float = 0.0,
    timeout: float = TIMEOUT,
) -> Rig:
    store = FakeStore(claims=list(claims or []))
    broker = FakeBroker(results=list(results or []))
    wakeup = FakeWakeup()
    clock = FakeClock()
    healer = Healer()
    backoffs: list[int] = []

    def storage_backoff(failures: int) -> float:
        backoffs.append(failures)
        return backoff

    publisher = Publisher(
        store,
        broker,
        wakeup,
        publish_timeout=timeout,
        heal_topology=healer if heal else None,
        heartbeat=heartbeat,
        clock=clock,
        storage_backoff=storage_backoff,
    )
    return Rig(store, broker, wakeup, clock, healer, backoffs, publisher)


def fields(caplog: pytest.LogCaptureFixture, action: str) -> list[dict[str, Any]]:
    return [
        getattr(record, "fields", {})
        for record in caplog.records
        if record.name == LOGGER and record.msg == action
    ]


@pytest.fixture(autouse=True)
def _capture(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger=LOGGER)


# --- pure helpers -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("failures", "delay"),
    [(1, 0.5), (2, 1.0), (3, 2.0), (4, 4.0), (5, 5.0), (6, 5.0), (10**6, 5.0)],
)
def test_storage_backoff_doubles_up_to_the_cap(failures: int, delay: float) -> None:
    assert storage_backoff_seconds(failures) == delay


def test_storage_backoff_counts_from_one() -> None:
    with pytest.raises(ValueError, match="starts at 1"):
        storage_backoff_seconds(0)


@given(st.integers(min_value=1, max_value=10**9))
def test_storage_backoff_is_positive_monotonic_and_bounded(failures: int) -> None:
    delay = storage_backoff_seconds(failures)
    assert 0 < delay <= STORAGE_BACKOFF_CAP_SECONDS
    assert delay <= storage_backoff_seconds(failures + 1)


@pytest.mark.case("OB-10")
@pytest.mark.parametrize(
    ("code", "failure"),
    [
        (PublishErrorCode.RETURNED, PublishFailure.RETURNED),
        (PublishErrorCode.NACKED, PublishFailure.NACK),
        (PublishErrorCode.TIMEOUT, PublishFailure.TIMEOUT),
        (PublishErrorCode.NO_EXCHANGE, PublishFailure.NO_EXCHANGE),
        (PublishErrorCode.ACCESS_REFUSED, PublishFailure.ACCESS_REFUSED),
        (PublishErrorCode.UNAVAILABLE, PublishFailure.BROKER_UNAVAILABLE),
    ],
)
def test_every_adapter_failure_has_a_stored_code(
    code: PublishErrorCode, failure: PublishFailure
) -> None:
    assert failure_for(code) is failure


def test_every_adapter_failure_is_mapped() -> None:
    assert {failure_for(code) for code in PublishErrorCode} <= set(PublishFailure)


@pytest.mark.parametrize("timeout", [0.0, -1.0])
def test_publish_timeout_must_be_positive(timeout: float) -> None:
    with pytest.raises(ValueError, match="publish_timeout"):
        Publisher(FakeStore(), FakeBroker(), FakeWakeup(), publish_timeout=timeout)


def test_lease_must_outlast_the_publish_deadline() -> None:
    store = FakeStore(lease_seconds=15)
    with pytest.raises(ValueError, match="lease_seconds"):
        Publisher(store, FakeBroker(), FakeWakeup(), publish_timeout=5.001)
    Publisher(store, FakeBroker(), FakeWakeup(), publish_timeout=5)
    assert LEASE_MARGIN_SECONDS == 10


# --- one row ------------------------------------------------------------------------------


async def test_nothing_due_is_idle() -> None:
    r = rig()
    assert await r.publisher.step() is Outcome.IDLE
    assert r.broker.sent == []


@pytest.mark.case("OB-07")
async def test_ack_marks_the_row_published_with_its_lease(
    caplog: pytest.LogCaptureFixture,
) -> None:
    task = make_task()
    r = rig(claims=[task])
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert r.store.published == [task.lease]
    assert r.store.failures == []
    [(route, message)] = r.broker.sent
    assert route == WORK_ROUTE
    # §5.2: the stored envelope, persistent, ids and kind as properties, request id header.
    assert message.body == task.envelope.to_bytes() == task.body
    assert message.content_type == "application/json"
    assert message.delivery_mode == DeliveryMode.PERSISTENT
    assert message.message_id == str(task.outbox_id)
    assert message.correlation_id == str(task.payment_id)
    assert message.type == "payment.process"
    assert message.headers == {"x-request-id": str(task.request_id)}
    [entry] = fields(caplog, "publisher.published")
    assert entry["message_id"] == task.outbox_id
    assert entry["payment_id"] == task.payment_id
    assert entry["request_id"] == task.request_id
    assert entry["duration_ms"] == 0.0


@pytest.mark.parametrize(
    ("kind", "route"),
    [
        (TaskKind.PAYMENT_PROCESS, WORK_ROUTE),
        (TaskKind.WEBHOOK_SEND, WORK_ROUTE),
        (TaskKind.PAYMENT_DEAD, DEAD_ROUTE),
        (TaskKind.WEBHOOK_DEAD, DEAD_ROUTE),
    ],
)
async def test_every_kind_goes_to_its_route(kind: TaskKind, route: Route) -> None:
    task = make_task(kind)
    r = rig(claims=[task])
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert r.broker.sent[0][0] == route
    assert r.broker.sent[0][1].type == kind.value


@pytest.mark.case("OB-08", "OB-09")
@pytest.mark.parametrize(
    ("code", "failure", "outcome"),
    [
        (PublishErrorCode.RETURNED, PublishFailure.RETURNED, Outcome.FAILED),
        (PublishErrorCode.NACKED, PublishFailure.NACK, Outcome.FAILED),
        (PublishErrorCode.NO_EXCHANGE, PublishFailure.NO_EXCHANGE, Outcome.FAILED),
        (PublishErrorCode.TIMEOUT, PublishFailure.TIMEOUT, Outcome.BROKER_DOWN),
        (PublishErrorCode.UNAVAILABLE, PublishFailure.BROKER_UNAVAILABLE, Outcome.BROKER_DOWN),
    ],
)
async def test_anything_but_an_ack_is_recorded_and_never_published(
    code: PublishErrorCode,
    failure: PublishFailure,
    outcome: Outcome,
    caplog: pytest.LogCaptureFixture,
) -> None:
    task = make_task(publish_attempts=4)
    r = rig(claims=[task], results=[PublishFailed(code)])
    r.store.failure_results = [8.1]
    assert await r.publisher.step() is outcome
    assert r.store.published == []
    assert r.store.failures == [(task.lease, failure)]
    [entry] = fields(caplog, "publisher.publish_failed")
    assert entry["error_code"] == failure.value
    assert entry["delay_seconds"] == 8.1
    assert entry["publish_attempts"] == 4
    assert entry["attempt"] == 1


@pytest.mark.case("OB-09")
async def test_retry_publishes_the_same_message_id_and_body() -> None:
    first = make_task()
    again = retry_of(first)
    r = rig(claims=[first, again], results=[PublishFailed(PublishErrorCode.NACKED)])
    assert await r.publisher.step() is Outcome.FAILED
    assert await r.publisher.step() is Outcome.PUBLISHED
    (_, failed), (_, retried) = r.broker.sent
    assert failed.message_id == retried.message_id == str(first.outbox_id)
    assert failed.body == retried.body
    assert r.store.published == [again.lease]


@pytest.mark.case("OB-09")
async def test_own_deadline_bounds_a_publish_that_never_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(publisher_module, "PUBLISH_DEADLINE_GRACE_SECONDS", 0.0)
    task = make_task()
    r = rig(claims=[task], results=[hang], timeout=0.05)
    assert await r.publisher.step() is Outcome.BROKER_DOWN
    assert r.store.failures == [(task.lease, PublishFailure.TIMEOUT)]
    assert r.store.published == []


async def test_cancelled_error_from_the_transport_is_an_unknown_outcome(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """aiormq rejects a pending confirm with CancelledError when it closes the connection."""
    first, second = make_task(), make_task()
    r = rig(claims=[first, second], results=[asyncio.CancelledError()])
    assert await r.publisher.step() is Outcome.BROKER_DOWN
    assert r.store.failures == [(first.lease, PublishFailure.UNCONFIRMED)]
    assert r.store.released == []
    [entry] = fields(caplog, "publisher.publish_error")
    assert entry["error_code"] == "CancelledError"
    assert await r.publisher.step() is Outcome.PUBLISHED


async def test_transport_cancellation_keeps_the_loop_but_a_stop_still_cancels_it() -> None:
    first, second = make_task(), make_task()
    r = rig(claims=[first, second], results=[asyncio.CancelledError(), hang])
    loop = asyncio.create_task(r.publisher.run())
    async with asyncio.timeout(1):
        while len(r.broker.sent) < 2:
            await asyncio.sleep(0.001)
    assert not loop.done()
    async with asyncio.timeout(1):
        await r.publisher.stop(grace_seconds=0.01)
    assert loop.cancelled()
    assert r.store.failures == [(first.lease, PublishFailure.UNCONFIRMED)]
    assert r.store.released == [second.lease]


async def test_unexpected_publish_error_is_an_unknown_outcome(
    caplog: pytest.LogCaptureFixture,
) -> None:
    task = make_task()
    r = rig(claims=[task], results=[RuntimeError("amqp://user:secret@host")])
    assert await r.publisher.step() is Outcome.BROKER_DOWN
    assert r.store.failures == [(task.lease, PublishFailure.UNCONFIRMED)]
    [record] = [r for r in caplog.records if r.msg == "publisher.publish_error"]
    assert record.levelno == logging.ERROR
    assert record.exc_info is not None


@pytest.mark.case("OB-12")
async def test_dead_row_without_a_route_stays_and_is_retried() -> None:
    task = make_task(TaskKind.PAYMENT_DEAD)
    again = retry_of(task)
    r = rig(claims=[task, again], results=[PublishFailed(PublishErrorCode.RETURNED)])
    assert await r.publisher.step() is Outcome.FAILED
    assert r.store.published == []
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert [route for route, _ in r.broker.sent] == [DEAD_ROUTE, DEAD_ROUTE]
    assert r.store.published == [again.lease]


async def test_unroutable_kind_is_rejected_with_a_signal(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def no_route(kind: TaskKind) -> Route:
        raise KeyError(kind)

    monkeypatch.setattr(publisher_module, "route_for", no_route)
    task = make_task()
    r = rig(claims=[task])
    assert await r.publisher.step() is Outcome.FAILED
    assert r.broker.sent == []
    assert r.store.failures == [(task.lease, PublishFailure.UNROUTABLE_KIND)]
    assert fields(caplog, "publisher.unroutable_kind")


async def test_message_that_cannot_be_built_is_not_published(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def oversize(*_args: object) -> aio_pika.Message:
        raise ValueError("envelope exceeds the message size limit")

    monkeypatch.setattr(publisher_module, "task_message", oversize)
    task = make_task()
    r = rig(claims=[task])
    assert await r.publisher.step() is Outcome.FAILED
    assert r.broker.sent == []
    assert r.store.failures == [(task.lease, PublishFailure.INVALID_TASK)]
    assert fields(caplog, "publisher.invalid_task")


async def test_message_refused_by_the_channel_is_an_invalid_task(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # ConfirmedPublisher refuses an incomplete message before sending: no unknown outcome.
    task = make_task()
    r = rig(claims=[task], results=[InvalidMessage("type is required")])
    assert await r.publisher.step() is Outcome.FAILED
    assert r.store.failures == [(task.lease, PublishFailure.INVALID_TASK)]
    assert fields(caplog, "publisher.invalid_task")
    assert not fields(caplog, "publisher.publish_error")


async def test_other_value_error_from_the_client_is_an_unknown_outcome(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Raised inside the client library, possibly after the frames went out.
    task = make_task()
    r = rig(claims=[task], results=[ValueError("bad frame")])
    assert await r.publisher.step() is Outcome.BROKER_DOWN
    assert r.store.failures == [(task.lease, PublishFailure.UNCONFIRMED)]
    assert fields(caplog, "publisher.publish_error")
    assert not fields(caplog, "publisher.invalid_task")


async def test_corrupt_row_is_skipped(caplog: pytest.LogCaptureFixture) -> None:
    outbox_id = uuid.uuid7()
    r = rig(claims=[CorruptTask(outbox_id), make_task()])
    assert await r.publisher.step() is Outcome.CORRUPT
    assert r.broker.sent == []
    assert fields(caplog, "publisher.corrupt_task") == [{"message_id": outbox_id}]
    assert await r.publisher.step() is Outcome.PUBLISHED


async def test_lease_lost_before_marking_is_logged_not_raised(
    caplog: pytest.LogCaptureFixture,
) -> None:
    r = rig(claims=[make_task()])
    r.store.mark_results = [False]
    assert await r.publisher.step() is Outcome.LEASE_LOST
    [entry] = fields(caplog, "publisher.lease_lost")
    assert entry["reason"] == "mark_published"
    assert not fields(caplog, "publisher.published")


async def test_lease_lost_before_recording_a_failure_is_logged_not_raised(
    caplog: pytest.LogCaptureFixture,
) -> None:
    r = rig(claims=[make_task()], results=[PublishFailed(PublishErrorCode.NACKED)])
    r.store.failure_results = [None]
    assert await r.publisher.step() is Outcome.LEASE_LOST
    [entry] = fields(caplog, "publisher.lease_lost")
    assert entry["reason"] == "record_failure"


@pytest.mark.parametrize(
    ("overdue", "warned"),
    [
        (0.0, False),
        (PUBLISH_DELAY_WARNING_SECONDS, False),
        (PUBLISH_DELAY_WARNING_SECONDS + 0.001, True),
        (3600.0, True),
    ],
)
async def test_warns_about_a_row_delayed_by_more_than_a_minute(
    overdue: float, warned: bool, caplog: pytest.LogCaptureFixture
) -> None:
    task = make_task(overdue=overdue)
    r = rig(claims=[task])
    assert await r.publisher.step() is Outcome.PUBLISHED
    entries = fields(caplog, "publisher.delayed")
    assert bool(entries) is warned
    if warned:
        assert entries[0]["lag_seconds"] == round(overdue, 3)
        assert entries[0]["message_id"] == task.outbox_id
        assert [r.levelno for r in caplog.records if r.msg == "publisher.delayed"] == [
            logging.WARNING
        ]


# --- storage unavailable ------------------------------------------------------------------


async def test_storage_failures_back_off_and_reset_after_a_claim(
    caplog: pytest.LogCaptureFixture,
) -> None:
    r = rig(claims=[storage_error(), storage_error(), None, storage_error()])
    assert await r.publisher.step() is Outcome.STORAGE_DOWN
    assert await r.publisher.step() is Outcome.STORAGE_DOWN
    assert await r.publisher.step() is Outcome.IDLE
    assert await r.publisher.step() is Outcome.STORAGE_DOWN
    assert r.backoffs == [1, 2, 1]
    entries = fields(caplog, "publisher.storage_unavailable")
    assert [e["count"] for e in entries] == [1, 2, 1]
    assert {e["error_code"] for e in entries} == {"db_connection"}
    assert {e["reason"] for e in entries} == {"claim"}


@pytest.mark.case("FLT-02")
async def test_storage_lost_after_confirm_republishes_the_same_message() -> None:
    """Queued but not marked: the lease expires and the same message_id goes out again."""
    task = make_task()
    again = retry_of(task)
    r = rig(claims=[task, again])
    r.store.mark_results = [storage_error(), True]
    assert await r.publisher.step() is Outcome.STORAGE_DOWN
    assert r.store.failures == []  # never recorded as a failure: the confirm was positive
    assert await r.publisher.step() is Outcome.PUBLISHED
    (_, first), (_, second) = r.broker.sent
    assert first.message_id == second.message_id
    assert first.body == second.body
    assert r.store.published == [task.lease, again.lease]


async def test_storage_lost_while_recording_a_failure_leaves_the_lease_to_expire(
    caplog: pytest.LogCaptureFixture,
) -> None:
    r = rig(claims=[make_task()], results=[PublishFailed(PublishErrorCode.NACKED)])
    r.store.failure_results = [storage_error()]
    assert await r.publisher.step() is Outcome.STORAGE_DOWN
    assert fields(caplog, "publisher.storage_unavailable")[0]["reason"] == "record_failure"


async def test_storage_backoff_is_interrupted_by_a_stop() -> None:
    r = rig(claims=[storage_error()], backoff=60.0)
    step = asyncio.create_task(r.publisher.step())
    await asyncio.sleep(0.01)
    assert not step.done()
    r.publisher.request_stop()
    async with asyncio.timeout(1):
        assert await step is Outcome.STORAGE_DOWN


# --- topology heal ------------------------------------------------------------------------


@pytest.mark.case("OB-08")
@pytest.mark.parametrize("code", [PublishErrorCode.RETURNED, PublishErrorCode.NO_EXCHANGE])
async def test_lost_route_declares_the_topology_before_the_next_claim(
    code: PublishErrorCode, caplog: pytest.LogCaptureFixture
) -> None:
    order: list[str] = []
    r = rig(claims=[make_task(), make_task(), make_task()], results=[PublishFailed(code)])
    r.store.on_claim = lambda: order.append("claim")
    r.healer.on_call = lambda: order.append("heal")
    assert await r.publisher.step() is Outcome.FAILED
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert await r.publisher.step() is Outcome.PUBLISHED
    # Healed once, before the claim that followed the failure; not again once healthy.
    assert order == ["claim", "heal", "claim", "claim"]
    assert fields(caplog, "publisher.topology_declared")


@pytest.mark.parametrize(
    "code", [PublishErrorCode.NACKED, PublishErrorCode.TIMEOUT, PublishErrorCode.UNAVAILABLE]
)
async def test_other_failures_do_not_redeclare(code: PublishErrorCode) -> None:
    r = rig(claims=[make_task(), make_task()], results=[PublishFailed(code)])
    await r.publisher.step()
    await r.publisher.step()
    assert r.healer.calls == 0


async def test_heal_is_rate_limited_and_retried_after_the_interval(
    caplog: pytest.LogCaptureFixture,
) -> None:
    returned = PublishFailed(PublishErrorCode.RETURNED)
    r = rig(claims=[make_task() for _ in range(4)], results=[returned, returned, returned])
    r.healer.results = [TopologyMismatch("payments.new", "exists with different properties")]
    await r.publisher.step()  # returned
    await r.publisher.step()  # heal fails, returned again
    assert r.healer.calls == 1
    r.clock.now += TOPOLOGY_HEAL_INTERVAL_SECONDS - 0.5
    await r.publisher.step()  # too early to heal again; returned again
    assert r.healer.calls == 1
    r.clock.now += 0.5
    assert await r.publisher.step() is Outcome.PUBLISHED  # healed, then published
    assert r.healer.calls == 2
    [failed] = fields(caplog, "publisher.topology_heal_failed")
    assert failed == {"component": "payments.new", "error_code": "precondition_failed"}
    assert [r.levelno for r in caplog.records if r.msg == "publisher.topology_heal_failed"] == [
        logging.ERROR
    ]


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (OSError("connection reset"), "OSError"),
        (AMQPError("channel closed"), "AMQPError"),
        (hang, "TimeoutError"),
        # A robust connection that is reconnecting has no transport yet.
        (RuntimeError("Connection was not opened"), "RuntimeError"),
        # aiormq rejecting a pending future; nobody is cancelling the loop.
        (asyncio.CancelledError(), "CancelledError"),
    ],
)
async def test_heal_errors_are_warnings_and_never_end_the_loop(
    error: BaseException | Hang, code: str, caplog: pytest.LogCaptureFixture
) -> None:
    returned = PublishFailed(PublishErrorCode.RETURNED)
    r = rig(claims=[make_task() for _ in range(4)], results=[returned, returned], timeout=0.05)
    r.healer.results = [error]
    assert await r.publisher.step() is Outcome.FAILED
    assert await r.publisher.step() is Outcome.FAILED  # the loop goes on after the error
    assert r.healer.calls == 1
    [failed] = fields(caplog, "publisher.topology_heal_failed")
    assert failed == {"component": "topology", "error_code": code}
    assert [r.levelno for r in caplog.records if r.msg == "publisher.topology_heal_failed"] == [
        logging.WARNING
    ]
    # Still suspect: tried again once the interval has passed.
    r.clock.now += TOPOLOGY_HEAL_INTERVAL_SECONDS
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert r.healer.calls == 2


async def test_heal_during_a_broker_outage_does_not_crash_the_loop() -> None:
    """Return, then the broker restarts: the heal fails on the reconnecting connection."""
    returned = PublishFailed(PublishErrorCode.RETURNED)
    down = PublishFailed(PublishErrorCode.UNAVAILABLE)
    tasks = [make_task() for _ in range(3)]
    r = rig(claims=list(tasks), results=[returned, down])
    r.healer.results = [RuntimeError("Connection was not opened")]

    def on_wait(n: int) -> None:
        r.clock.now += TOPOLOGY_HEAL_INTERVAL_SECONDS
        if n == 2:
            r.publisher.request_stop()

    r.wakeup.on_wait = on_wait
    await r.publisher.run()
    assert r.healer.calls == 2
    assert r.store.published == [tasks[2].lease]


async def test_cancelling_the_loop_during_a_heal_propagates(
    caplog: pytest.LogCaptureFixture,
) -> None:
    returned = PublishFailed(PublishErrorCode.RETURNED)
    r = rig(claims=[make_task(), make_task()], results=[returned])
    healing = asyncio.Event()

    async def slow_heal() -> None:
        healing.set()
        await hang()

    r.healer.results = [slow_heal]
    assert await r.publisher.step() is Outcome.FAILED
    step = asyncio.create_task(r.publisher.step())
    await healing.wait()
    step.cancel()
    with pytest.raises(asyncio.CancelledError):
        await step
    assert not fields(caplog, "publisher.topology_heal_failed")
    assert r.store.claimed == 1


async def test_an_acknowledged_publish_ends_the_suspicion() -> None:
    returned = PublishFailed(PublishErrorCode.RETURNED)
    r = rig(claims=[make_task() for _ in range(3)], results=[returned])
    r.healer.results = [OSError("connection reset")]
    assert await r.publisher.step() is Outcome.FAILED
    assert await r.publisher.step() is Outcome.PUBLISHED  # heal failed, the route works
    r.clock.now += TOPOLOGY_HEAL_INTERVAL_SECONDS
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert r.healer.calls == 1


async def test_without_a_healer_the_failure_is_only_recorded() -> None:
    returned = PublishFailed(PublishErrorCode.RETURNED)
    r = rig(claims=[make_task(), make_task()], results=[returned], heal=False)
    assert await r.publisher.step() is Outcome.FAILED
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert r.healer.calls == 0


# --- heartbeat ----------------------------------------------------------------------------


async def test_heartbeat_on_every_row_and_every_wakeup() -> None:
    beats: list[float] = []
    clock_ref: list[FakeClock] = []
    r = rig(claims=[make_task(), make_task()], heartbeat=lambda: beats.append(clock_ref[0]()))
    clock_ref.append(r.clock)
    assert heartbeat_of(r.publisher) is None

    def on_wait(n: int) -> None:
        r.clock.now += 1
        if n == 3:
            r.publisher.request_stop()

    r.wakeup.on_wait = on_wait
    await r.publisher.run()
    # drain: 2 rows + idle; then 3 waits, each followed by a beat and an (idle) drain.
    assert len(beats) == 3 + 3 + 2
    assert heartbeat_of(r.publisher) == r.clock.now == 1003.0
    assert beats == sorted(beats)


async def test_failing_heartbeat_sink_does_not_stop_publishing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def broken() -> None:
        raise OSError("read-only file system")

    r = rig(claims=[make_task()], heartbeat=broken)
    r.wakeup.on_wait = lambda _n: r.publisher.request_stop()
    await r.publisher.run()
    assert len(r.store.published) == 1
    assert fields(caplog, "publisher.heartbeat_failed")
    assert heartbeat_of(r.publisher) == r.clock.now


# --- the loop -----------------------------------------------------------------------------


async def test_drains_every_due_row_on_one_wakeup() -> None:
    tasks = [make_task() for _ in range(3)]
    r = rig(claims=list(tasks))
    r.wakeup.on_wait = lambda _n: r.publisher.request_stop()
    await r.publisher.run()
    assert r.store.published == [task.lease for task in tasks]
    assert r.wakeup.waits == 1


@pytest.mark.case("OB-02")
async def test_broker_down_ends_the_drain_and_recovers_on_a_later_wakeup() -> None:
    down = PublishFailed(PublishErrorCode.UNAVAILABLE)
    first, second = make_task(), make_task()
    first_again = retry_of(first)
    r = rig(claims=[first, second, first_again], results=[down])
    waits_seen: list[int] = []

    def on_wait(n: int) -> None:
        waits_seen.append(len(r.broker.sent))
        if n == 2:
            r.publisher.request_stop()

    r.wakeup.on_wait = on_wait
    await r.publisher.run()
    # The failure stopped the drain: nothing else was tried before the next wake-up.
    assert waits_seen == [1, 3]
    assert r.store.failures == [(first.lease, PublishFailure.BROKER_UNAVAILABLE)]
    assert r.store.published == [second.lease, first_again.lease]


async def test_refused_access_is_stored_as_such_and_ends_the_drain() -> None:
    # A 403 used to be stored as broker_unavailable; it needs an operator, not a retry storm.
    refused = PublishFailed(PublishErrorCode.ACCESS_REFUSED)
    first = make_task()
    r = rig(claims=[first, make_task()], results=[refused])
    r.wakeup.on_wait = lambda _n: r.publisher.request_stop()
    await r.publisher.run()
    assert len(r.broker.sent) == 1
    assert r.store.failures == [(first.lease, PublishFailure.ACCESS_REFUSED)]
    assert r.healer.calls == 0


async def test_route_failure_does_not_end_the_drain() -> None:
    returned = PublishFailed(PublishErrorCode.RETURNED)
    r = rig(claims=[make_task(TaskKind.PAYMENT_DEAD), make_task()], results=[returned])
    r.wakeup.on_wait = lambda _n: r.publisher.request_stop()
    await r.publisher.run()
    assert len(r.broker.sent) == 2
    assert len(r.store.published) == 1
    assert r.wakeup.waits == 1


async def test_notify_wakes_the_loop_without_waiting_for_the_poll() -> None:
    wakeup = Wakeup(poll_seconds=60)
    store = FakeStore()
    claimed = asyncio.Event()
    store.on_claim = claimed.set
    publisher = Publisher(store, FakeBroker(), wakeup, publish_timeout=TIMEOUT)
    loop = asyncio.create_task(publisher.run())
    async with asyncio.timeout(1):
        await claimed.wait()  # the first drain at start
    claimed.clear()
    store.claims = [make_task()]
    wakeup.notify()
    async with asyncio.timeout(1):
        await claimed.wait()
    async with asyncio.timeout(1):
        await publisher.stop(grace_seconds=1)
    assert loop.done()
    assert len(store.published) == 1


@pytest.mark.case("OB-13")
async def test_without_any_notify_the_poll_still_publishes() -> None:
    # LISTEN lost: nobody calls notify(), the OUTBOX_POLL_MS timer alone wakes the loop.
    wakeup = Wakeup(poll_seconds=0.02)
    store = FakeStore()
    claims = 0

    def on_claim() -> None:
        nonlocal claims
        claims += 1
        if claims == 2:  # a row committed after the first drain, its NOTIFY lost
            store.claims.append(make_task())

    store.on_claim = on_claim
    publisher = Publisher(store, FakeBroker(), wakeup, publish_timeout=TIMEOUT)
    loop = asyncio.create_task(publisher.run())
    async with asyncio.timeout(2):
        while not store.published:
            await asyncio.sleep(0.01)
    async with asyncio.timeout(1):
        await publisher.stop(grace_seconds=1)
    assert loop.done()
    assert len(store.published) == 1


async def test_run_twice_is_refused() -> None:
    r = rig()
    started = asyncio.Event()

    def on_wait(_n: int) -> None:
        started.set()

    r.wakeup.on_wait = on_wait
    loop = asyncio.create_task(r.publisher.run())
    await started.wait()
    with pytest.raises(RuntimeError, match="already running"):
        await r.publisher.run()
    await r.publisher.stop(grace_seconds=1)
    await loop


async def test_unexpected_error_is_logged_and_propagates(
    caplog: pytest.LogCaptureFixture,
) -> None:
    r = rig(claims=[ZeroDivisionError()])
    with pytest.raises(ZeroDivisionError):
        await r.publisher.run()
    [record] = [r for r in caplog.records if r.msg == "publisher.crashed"]
    assert record.levelno == logging.ERROR
    assert fields(caplog, "publisher.stopped")


async def test_stop_before_run_claims_nothing() -> None:
    r = rig(claims=[make_task()])
    r.publisher.request_stop()
    assert r.publisher.stopping
    await r.publisher.run()
    assert r.store.claimed == 0
    assert r.wakeup.notified == 1


async def test_stop_of_a_publisher_that_never_ran_returns() -> None:
    r = rig()
    async with asyncio.timeout(1):
        await r.publisher.stop(grace_seconds=10)
    assert r.publisher.stopping


async def test_stop_of_a_finished_loop_returns() -> None:
    r = rig()
    r.wakeup.on_wait = lambda _n: r.publisher.request_stop()
    await r.publisher.run()
    async with asyncio.timeout(1):
        await r.publisher.stop(grace_seconds=10)


async def test_stop_from_inside_the_loop_does_not_wait_for_itself() -> None:
    returned = PublishFailed(PublishErrorCode.RETURNED)
    r = rig(claims=[make_task(), make_task(), make_task()], results=[returned])
    publisher = r.publisher

    async def heal_then_stop() -> None:
        await publisher.stop(grace_seconds=10)

    r.healer.results = [heal_then_stop]
    async with asyncio.timeout(1):
        await publisher.run()
    # The row claimed after the heal was still published; nothing after it.
    assert len(r.store.published) == 1
    assert r.store.claimed == 2


async def test_stop_finishes_the_publish_in_flight() -> None:
    gate = asyncio.Event()

    async def slow_ack() -> None:
        await gate.wait()

    task = make_task()
    r = rig(claims=[task, make_task()], results=[slow_ack])
    loop = asyncio.create_task(r.publisher.run())
    await r.broker.started.wait()
    stopping = asyncio.create_task(r.publisher.stop(grace_seconds=5))
    await asyncio.sleep(0.01)
    assert not stopping.done()
    gate.set()
    async with asyncio.timeout(1):
        await stopping
    assert loop.done() and not loop.cancelled()
    # The row in flight was marked; the next one was never claimed.
    assert r.store.published == [task.lease]
    assert r.store.claimed == 1
    assert r.store.released == []


async def test_stop_after_the_grace_period_cancels_and_releases(
    caplog: pytest.LogCaptureFixture,
) -> None:
    task = make_task()
    r = rig(claims=[task], results=[hang])
    loop = asyncio.create_task(r.publisher.run())
    await r.broker.started.wait()
    async with asyncio.timeout(1):
        await r.publisher.stop(grace_seconds=0.01)
    assert loop.cancelled()
    assert r.store.released == [task.lease]
    assert r.store.published == []
    assert r.store.failures == []
    assert fields(caplog, "publisher.stop_timeout")
    [released] = fields(caplog, "publisher.released")
    assert released["state"] == "released"


async def test_cancellation_propagates_from_a_publish_in_flight() -> None:
    task = make_task()
    r = rig(claims=[task], results=[hang])
    step = asyncio.create_task(r.publisher.step())
    await r.broker.started.wait()
    step.cancel()
    with pytest.raises(asyncio.CancelledError):
        await step
    assert r.store.released == [task.lease]


@pytest.mark.parametrize(
    ("result", "action", "expected"),
    [
        (False, "publisher.released", {"state": "lease_lost"}),
        (storage_error(), "publisher.release_failed", {"error_code": "db_connection"}),
        (hang, "publisher.release_failed", {"error_code": "release_timeout"}),
        (RuntimeError("pool closed"), "publisher.release_failed", {"error_code": "RuntimeError"}),
    ],
)
async def test_release_problems_on_cancellation_are_logged(
    result: bool | BaseException | Hang,
    action: str,
    expected: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(publisher_module, "RELEASE_TIMEOUT_SECONDS", 0.05)
    r = rig(claims=[make_task()], results=[hang])
    r.store.release_result = result
    step = asyncio.create_task(r.publisher.step())
    await r.broker.started.wait()
    step.cancel()
    with pytest.raises(asyncio.CancelledError):
        await step
    [entry] = fields(caplog, action)
    assert expected.items() <= entry.items()


# --- logs ---------------------------------------------------------------------------------


async def test_logs_use_only_allowed_fields_and_never_the_body(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """§7.3: every field survives the allowlist; no body, headers or exception text."""
    returned = PublishFailed(PublishErrorCode.RETURNED)
    tasks = [make_task(TaskKind.WEBHOOK_SEND, overdue=120.0) for _ in range(2)]
    r = rig(
        claims=[storage_error(), CorruptTask(uuid.uuid7()), *tasks],
        results=[returned, RuntimeError("password=hunter2")],
    )
    r.healer.results = [OSError("amqp://u:p@h")]
    r.wakeup.on_wait = lambda _n: r.publisher.request_stop()
    await r.publisher.run()
    records = [rec for rec in caplog.records if rec.name == LOGGER]
    assert {rec.msg for rec in records} >= {
        "publisher.started",
        "publisher.delayed",
        "publisher.publish_failed",
        "publisher.topology_heal_failed",
        "publisher.storage_unavailable",
        "publisher.corrupt_task",
        "publisher.publish_error",
        "publisher.stopped",
    }
    formatter = JsonFormatter("worker")
    output = "\n".join(formatter.format(rec) for rec in records)
    for rec in records:
        assert set(getattr(rec, "fields", {})) <= ALLOWED_FIELDS, rec.msg
    assert "[invalid]" not in output
    for task in tasks:
        assert task.body.decode() not in output
        assert task.envelope.model_dump()["event_id"] not in output
    assert "hunter2" not in output
    assert "amqp://" not in output


# --- exact lifecycle entries (§7.3: an operator searches by action and state) -------------


def logged(caplog: pytest.LogCaptureFixture, *actions: str) -> list[tuple[str, str, Any, bool]]:
    """``(action, level, fields, with traceback)`` of the publisher's entries for ``actions``."""
    return [
        (rec.msg, rec.levelname, getattr(rec, "fields", {}), bool(rec.exc_info))
        for rec in caplog.records
        if rec.name == LOGGER and rec.msg in actions
    ]


LIFECYCLE = ("publisher.started", "publisher.stopped", "publisher.crashed")
STARTED = ("publisher.started", "INFO", {"component": "publisher", "state": "running"}, False)
STOPPED = ("publisher.stopped", "INFO", {"component": "publisher", "state": "stopped"}, False)


async def test_start_and_stop_are_logged_exactly(caplog: pytest.LogCaptureFixture) -> None:
    r = rig()
    r.wakeup.on_wait = lambda _n: r.publisher.request_stop()
    await r.publisher.run()
    assert logged(caplog, *LIFECYCLE) == [STARTED, STOPPED]


async def test_crash_is_logged_exactly_between_start_and_stop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    r = rig(claims=[ZeroDivisionError()])
    with pytest.raises(ZeroDivisionError):
        await r.publisher.run()
    crashed = ("publisher.crashed", "ERROR", {"component": "publisher"}, True)
    assert logged(caplog, *LIFECYCLE) == [STARTED, crashed, STOPPED]


async def test_stop_timeout_is_logged_exactly(caplog: pytest.LogCaptureFixture) -> None:
    r = rig(claims=[make_task()], results=[hang])
    loop = asyncio.create_task(r.publisher.run())
    await r.broker.started.wait()
    async with asyncio.timeout(1):
        await r.publisher.stop(grace_seconds=0.01)
    assert loop.cancelled()
    assert logged(caplog, "publisher.stop_timeout") == [
        (
            "publisher.stop_timeout",
            "WARNING",
            {"component": "publisher", "state": "cancelled"},
            False,
        )
    ]


async def test_heartbeat_failure_is_logged_exactly(caplog: pytest.LogCaptureFixture) -> None:
    def broken() -> None:
        raise OSError("read-only file system")

    r = rig(heartbeat=broken)
    r.wakeup.on_wait = lambda _n: r.publisher.request_stop()
    await r.publisher.run()
    entry = ("publisher.heartbeat_failed", "ERROR", {"component": "publisher"}, True)
    # Once in the first drain and once after the wake-up.
    assert logged(caplog, "publisher.heartbeat_failed") == [entry, entry]


async def test_successful_heal_is_logged_once_and_ends_the_suspicion(
    caplog: pytest.LogCaptureFixture,
) -> None:
    returned = PublishFailed(PublishErrorCode.RETURNED)
    r = rig(claims=[make_task() for _ in range(3)], results=[returned])
    assert await r.publisher.step() is Outcome.FAILED
    assert await r.publisher.step() is Outcome.PUBLISHED
    r.clock.now += TOPOLOGY_HEAL_INTERVAL_SECONDS
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert r.healer.calls == 1
    assert logged(caplog, "publisher.topology_declared") == [
        ("publisher.topology_declared", "INFO", {"component": "topology"}, False)
    ]


async def test_release_failure_on_cancellation_is_logged_exactly(
    caplog: pytest.LogCaptureFixture,
) -> None:
    task = make_task()
    r = rig(claims=[task], results=[hang])
    r.store.release_result = OSError("gone")
    loop = asyncio.create_task(r.publisher.run())
    await r.broker.started.wait()
    async with asyncio.timeout(1):
        await r.publisher.stop(grace_seconds=0.01)
    assert loop.cancelled()
    assert logged(caplog, "publisher.release_failed") == [
        (
            "publisher.release_failed",
            "WARNING",
            {"message_id": task.outbox_id, "error_code": "OSError"},
            False,
        )
    ]


# --- exact row entries --------------------------------------------------------------------


def ids_of(task: ClaimedTask) -> dict[str, Any]:
    """§7.3: the correlation fields every row event carries."""
    return {
        "message_id": task.outbox_id,
        "payment_id": task.payment_id,
        "request_id": task.request_id,
        "kind": task.kind.value,
        "attempt": task.attempt,
        "publish_attempts": task.lease.publish_attempts,
    }


async def test_unroutable_kind_names_the_row(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def no_route(kind: TaskKind) -> Route:
        raise KeyError(kind)

    monkeypatch.setattr(publisher_module, "route_for", no_route)
    task = make_task(publish_attempts=2)
    r = rig(claims=[task])
    await r.publisher.step()
    assert logged(caplog, "publisher.unroutable_kind") == [
        ("publisher.unroutable_kind", "ERROR", ids_of(task), False)
    ]


async def test_invalid_task_names_the_row(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def oversize(*_args: object) -> aio_pika.Message:
        raise ValueError("envelope exceeds the message size limit")

    monkeypatch.setattr(publisher_module, "task_message", oversize)
    task = make_task()
    r = rig(claims=[task])
    await r.publisher.step()
    assert logged(caplog, "publisher.invalid_task") == [
        ("publisher.invalid_task", "ERROR", ids_of(task), False)
    ]


async def test_transport_cancellation_is_logged_with_the_row(
    caplog: pytest.LogCaptureFixture,
) -> None:
    task = make_task()
    r = rig(claims=[task], results=[asyncio.CancelledError()])
    await r.publisher.step()
    assert logged(caplog, "publisher.publish_error") == [
        (
            "publisher.publish_error",
            "WARNING",
            ids_of(task) | {"error_code": "CancelledError"},
            False,
        )
    ]


async def test_unexpected_publish_error_is_logged_with_the_row_and_frames(
    caplog: pytest.LogCaptureFixture,
) -> None:
    task = make_task()
    r = rig(claims=[task], results=[RuntimeError("boom")])
    await r.publisher.step()
    assert logged(caplog, "publisher.publish_error") == [
        ("publisher.publish_error", "ERROR", ids_of(task), True)
    ]


async def test_lost_leases_are_logged_with_the_row(caplog: pytest.LogCaptureFixture) -> None:
    first, second = make_task(), make_task()
    r = rig(claims=[first, second], results=[None, PublishFailed(PublishErrorCode.NACKED)])
    r.store.mark_results = [False]
    r.store.failure_results = [None]
    assert await r.publisher.step() is Outcome.LEASE_LOST
    assert await r.publisher.step() is Outcome.LEASE_LOST
    assert logged(caplog, "publisher.lease_lost") == [
        ("publisher.lease_lost", "WARNING", ids_of(first) | {"reason": "mark_published"}, False),
        ("publisher.lease_lost", "WARNING", ids_of(second) | {"reason": "record_failure"}, False),
    ]


async def test_storage_lost_while_marking_is_logged_exactly(
    caplog: pytest.LogCaptureFixture,
) -> None:
    r = rig(claims=[make_task()], backoff=0.01)
    r.store.mark_results = [storage_error()]
    assert await r.publisher.step() is Outcome.STORAGE_DOWN
    assert r.backoffs == [1]
    assert logged(caplog, "publisher.storage_unavailable") == [
        (
            "publisher.storage_unavailable",
            "WARNING",
            {
                "component": "publisher",
                "error_code": "db_connection",
                "reason": "mark_published",
                "count": 1,
                "delay_seconds": 0.01,
            },
            False,
        )
    ]


@pytest.mark.parametrize(
    ("code", "level"),
    [
        (StorageErrorCode.SERVER_FAULT, "ERROR"),  # 58000, 58030
        (StorageErrorCode.TRANSIENT, "WARNING"),
        (StorageErrorCode.COMPLETION_UNKNOWN, "WARNING"),  # 40003
        (StorageErrorCode.CONNECTION, "WARNING"),
        (StorageErrorCode.ERROR, "WARNING"),
    ],
)
async def test_a_fault_of_the_server_itself_is_an_error_any_other_outage_a_warning(
    code: StorageErrorCode, level: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Backed off alike; only the level differs, as in the API and the worker's storage."""
    r = rig(claims=[OutboxStorageError(code)], backoff=0.01)
    assert await r.publisher.step() is Outcome.STORAGE_DOWN
    assert r.backoffs == [1]
    assert logged(caplog, "publisher.storage_unavailable") == [
        (
            "publisher.storage_unavailable",
            level,
            {
                "component": "publisher",
                "error_code": code.value,
                "reason": "claim",
                "count": 1,
                "delay_seconds": 0.01,
            },
            False,
        )
    ]


async def test_released_row_is_logged_exactly(caplog: pytest.LogCaptureFixture) -> None:
    task = make_task(publish_attempts=3)
    r = rig(claims=[task], results=[hang])
    loop = asyncio.create_task(r.publisher.run())
    await r.broker.started.wait()
    async with asyncio.timeout(1):
        await r.publisher.stop(grace_seconds=0.01)
    assert loop.cancelled()
    assert logged(caplog, "publisher.released") == [
        (
            "publisher.released",
            "INFO",
            {"message_id": task.outbox_id, "publish_attempts": 3, "state": "released"},
            False,
        )
    ]


async def test_publish_duration_is_logged_in_milliseconds(
    caplog: pytest.LogCaptureFixture,
) -> None:
    task = make_task()
    r = rig(claims=[task])

    async def slow_confirm() -> None:
        r.clock.now += 0.0123456

    r.broker.results = [slow_confirm]
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert logged(caplog, "publisher.published") == [
        ("publisher.published", "INFO", ids_of(task) | {"duration_ms": 12.346}, False)
    ]


async def test_confirm_slower_than_the_timeout_is_still_within_the_grace() -> None:
    """The own deadline is ``publish_timeout`` plus a grace for the adapter's own timeout."""

    async def slow_confirm() -> None:
        await asyncio.sleep(0.1)

    task = make_task()
    r = rig(claims=[task], results=[slow_confirm], timeout=0.05)
    assert await r.publisher.step() is Outcome.PUBLISHED
    assert r.store.published == [task.lease]


def test_invalid_settings_are_refused_with_exact_messages() -> None:
    with pytest.raises(ValueError, match=r"^failures starts at 1$"):
        storage_backoff_seconds(0)
    with pytest.raises(ValueError, match=r"^publish_timeout must be positive$"):
        rig(timeout=0)
    store = FakeStore()
    with pytest.raises(
        ValueError, match=r"^the store's lease_seconds must be >= publish_timeout \+ 10$"
    ):
        Publisher(store, FakeBroker(), FakeWakeup(), publish_timeout=store.lease_seconds)


async def test_second_run_is_refused_with_an_exact_message() -> None:
    r = rig()
    started = asyncio.Event()
    r.wakeup.on_wait = lambda _n: started.set()
    loop = asyncio.create_task(r.publisher.run())
    await started.wait()
    with pytest.raises(RuntimeError, match=r"^the publisher is already running$"):
        await r.publisher.run()
    await r.publisher.stop(grace_seconds=1)
    await loop
