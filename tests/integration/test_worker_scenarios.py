"""Handler scenarios against the in-memory fake and the PostgreSQL adapter (spec §4.3, §6.1).

The same stages, gateway and scripted receiver run over both storages; every assertion holds
for both, so the fake cannot be more permissive than the database and the adapter cannot
drift from what the unit tests prove. Timestamps are compared with each other, never with a
Python clock: in PostgreSQL they all come from ``now()`` of the committing transaction.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Mapping
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID, uuid7

import pytest
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

from payments.adapters.http_transport import DeliveryResult
from payments.adapters.signing import event_body
from payments.application.ports import GatewayRequest
from payments.application.tasks import Disposition, TaskOutcome
from payments.domain.constants import (
    DeliveryError,
    FailureCode,
    GatewayFailureMode,
    PaymentStatus,
    QuarantineReason,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import GatewayUnavailableBeforeExecution
from payments.domain.messages import build_envelope
from payments.domain.transitions import TaskVerdict
from tests.fakes import OutboxRecord, ScriptedSender
from tests.integration import pg
from tests.integration.outbox_pg import OutboxDatabase
from tests.integration.worker_pg import (
    FakeHarness,
    Harness,
    PgHarness,
    Worker,
    last_row,
    make_worker,
    pg_harness,
    worker_database,
)

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]

SCHEMAS = Path(__file__).resolve().parents[2] / "contracts" / "messages"


def schema_errors(name: str, payload: dict[str, Any]) -> list[Any]:
    schema = json.loads((SCHEMAS / f"{name}.json").read_text(encoding="utf-8"))
    return list(Draft202012Validator(schema).iter_errors(payload))


@pytest.fixture(scope="module")
async def worker_db(pg_server: pg.PgServer) -> AsyncIterator[OutboxDatabase]:
    async with worker_database(pg_server) as db:
        yield db


@pytest.fixture(params=["fake", "pg"])
async def harness(
    request: pytest.FixtureRequest, worker_db: OutboxDatabase
) -> AsyncIterator[Harness]:
    if request.param == "fake":
        yield FakeHarness()
        return
    async with pg_harness(worker_db) as pg:
        yield pg
        # Every scenario ran through the adapter without a single constraint error: the
        # adapter never relies on a CHECK, UNIQUE or FK to reject what it writes.
        assert [s for s in pg.log.sqlstates if s.startswith(("22", "23"))] == []
        assert not [s for s in pg.log.statements if s.lstrip().upper().startswith("DELETE")]


def fail_attempts(worker: Worker, *attempts: int) -> None:
    async def hook(request: GatewayRequest) -> None:
        if request.attempt in attempts:
            raise GatewayUnavailableBeforeExecution("down")

    worker.gateway.before_charge = hook


async def single_first_delivery(harness: Harness, row: OutboxRecord) -> OutboxRecord:
    """``webhook.send`` №1 exists once and every timestamp of T2 is the same ``now()``."""
    payment = await harness.payment(row.payment_id)
    [send] = await harness.rows(row.payment_id, TaskKind.WEBHOOK_SEND)
    source = await harness.row(row.message_id)
    assert send.attempt == 1
    assert send.payload["event_id"] == str(payment.event_id)
    assert send.request_id == row.request_id
    assert source.handled_at == payment.processed_at
    if payment.webhook_status is WebhookStatus.SCHEDULED:
        assert send.available_at == payment.processed_at == payment.next_attempt_at
    assert schema_errors("webhook.send", send.payload) == []
    return send


async def processed(worker: Worker, **kwargs: Any) -> OutboxRecord:
    row = await worker.harness.add_payment(**kwargs)
    assert (await worker.run(row)).disposition is Disposition.ACK
    return await last_row(worker.harness, row.payment_id, TaskKind.WEBHOOK_SEND)


async def deliver_all(worker: Worker, send: OutboxRecord) -> list[TaskOutcome]:
    outcomes = []
    row: OutboxRecord | None = send
    while row is not None:
        await worker.wait_for(row)
        worker.clock.now += 1
        outcomes.append(await worker.run(row))
        rest = [
            r
            for r in await worker.harness.rows(send.payment_id, TaskKind.WEBHOOK_SEND)
            if r.handled_at is None
        ]
        row = rest[0] if rest else None
    return outcomes


# --- payment.process --------------------------------------------------------------------


@pytest.mark.case("PAY-03")
async def test_success_commits_outcome_and_one_delivery(harness: Harness) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment(amount=Decimal("1500.00"), currency="EUR")
    assert await worker.run(row) == TaskOutcome.ack("processed", row.message_id)
    assert worker.gateway.requests == [
        GatewayRequest(row.payment_id, 1, Decimal("1500.00"), "EUR", simulate_decline=False)
    ]
    payment = await harness.payment(row.payment_id)
    assert payment.status is PaymentStatus.SUCCEEDED
    assert payment.failure_code is None
    assert payment.process_attempts == 1
    assert payment.webhook_status is WebhookStatus.SCHEDULED
    assert payment.event_id is not None
    assert payment.event_id.version == 7
    assert payment.amount == Decimal("1500.00")
    await single_first_delivery(harness, row)
    assert await harness.notifications() == 1
    assert harness.write_count() == 1


@pytest.mark.case("PAY-04")
async def test_decline_is_final_and_notified(harness: Harness) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment(simulate_decline=True)
    await worker.run(row)
    payment = await harness.payment(row.payment_id)
    assert (payment.status, payment.failure_code) == (PaymentStatus.FAILED, FailureCode.DECLINED)
    await single_first_delivery(harness, row)
    assert await harness.rows(row.payment_id, TaskKind.PAYMENT_DEAD) == []
    await worker.drain()
    assert len(worker.gateway.requests) == 1
    body = json.loads(worker.sender.sent[0].body)
    assert body["event_type"] == "payment.failed"
    assert body["data"]["failure_code"] == "declined"


@pytest.mark.case("PAY-05", "RET-01", "RET-02")
async def test_two_technical_errors_then_success(harness: Harness) -> None:
    worker = make_worker(harness)
    fail_attempts(worker, 1, 2)
    row = await harness.add_payment()

    await worker.run(row)
    payment = await harness.payment(row.payment_id)
    assert (payment.status, payment.process_attempts) == (PaymentStatus.PENDING, 1)
    assert payment.webhook_status is WebhookStatus.NOT_READY
    assert (payment.event_id, payment.processed_at, payment.next_attempt_at) == (None, None, None)
    first = await harness.row(row.message_id)
    second = await last_row(harness, row.payment_id, TaskKind.PAYMENT_PROCESS)
    assert second.attempt == 2
    # Measured by the database clock: now() of the transaction that recorded attempt 1.
    assert second.available_at - first.handled_at == timedelta(seconds=2)  # type: ignore[operator]
    assert await harness.notifications() == 0  # nothing is ready yet

    await worker.wait_for(second)
    await worker.run(second)
    second = await harness.row(second.message_id)
    third = await last_row(harness, row.payment_id, TaskKind.PAYMENT_PROCESS)
    assert third.attempt == 3
    assert third.available_at - second.handled_at == timedelta(seconds=4)  # type: ignore[operator]

    await worker.wait_for(third)
    await worker.run(third)
    payment = await harness.payment(row.payment_id)
    assert (payment.status, payment.process_attempts) == (PaymentStatus.SUCCEEDED, 3)
    await single_first_delivery(harness, third)
    assert await harness.rows(row.payment_id, TaskKind.PAYMENT_DEAD) == []
    assert [r.attempt for r in worker.gateway.requests] == [1, 2, 3]


@pytest.mark.case("PAY-06", "PAY-09", "RET-01")
async def test_three_technical_errors_exhaust_the_stage(harness: Harness) -> None:
    worker = make_worker(harness, mode=GatewayFailureMode.TRANSIENT)
    row = await harness.add_payment(simulate_decline=True)
    outcomes = await worker.drain()
    assert {o.disposition for o in outcomes} == {Disposition.ACK}
    payment = await harness.payment(row.payment_id)
    assert payment.status is PaymentStatus.FAILED
    assert payment.failure_code is FailureCode.PROCESSING_EXHAUSTED
    assert payment.process_attempts == 3
    assert payment.webhook_status is WebhookStatus.DELIVERED
    processes = await harness.rows(row.payment_id, TaskKind.PAYMENT_PROCESS)
    assert [r.attempt for r in processes] == [1, 2, 3]
    [dead] = await harness.rows(row.payment_id, TaskKind.PAYMENT_DEAD)
    assert dead.attempt == 3
    assert dead.payload["reason"] == "processing_exhausted"
    assert dead.payload["source_message_id"] == str(processes[-1].message_id)
    assert dead.available_at == payment.processed_at == processes[-1].handled_at
    assert dead.handled_at is None
    assert schema_errors("payment.dead", dead.payload) == []
    [send] = await harness.rows(row.payment_id, TaskKind.WEBHOOK_SEND)
    assert send.available_at == payment.processed_at
    body = json.loads(worker.sender.sent[0].body)
    assert body["data"]["failure_code"] == "processing_exhausted"


# --- duplicates, recovery and concurrency -----------------------------------------------


@pytest.mark.case("MQ-03", "PAY-07")
async def test_handled_duplicate_is_acked_without_side_effects(harness: Harness) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment()
    await worker.run(row)
    writes, after = harness.write_count(), await harness.payment(row.payment_id)
    outcome = await worker.run(row)
    assert outcome == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, row.message_id)
    assert len(worker.gateway.requests) == 1
    assert harness.write_count() == writes
    assert await harness.payment(row.payment_id) == after
    assert len(await harness.rows(row.payment_id, TaskKind.WEBHOOK_SEND)) == 1


@pytest.mark.case("PAY-07")
async def test_unhandled_row_behind_the_counter_is_stale(harness: Harness) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment()
    await worker.run(row)
    await harness.clear_handled(row.message_id)
    outcome = await worker.run(row)
    assert outcome == TaskOutcome.ack(TaskVerdict.STALE.value, row.message_id)
    assert len(worker.gateway.requests) == 1


@pytest.mark.case("ST-05")
async def test_concurrent_result_of_the_same_task_commits_once(harness: Harness) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment()
    inner: list[TaskOutcome] = []

    async def duplicate_delivery(_: GatewayRequest) -> None:
        worker.gateway.before_charge = None
        inner.append(await worker.run(row))

    worker.gateway.before_charge = duplicate_delivery
    outer = await worker.run(row)
    assert inner == [TaskOutcome.ack("processed", row.message_id)]
    assert outer == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, row.message_id)
    assert harness.write_count() == 1
    await single_first_delivery(harness, row)


@pytest.mark.case("ST-04", "FLT-04")
async def test_failed_commit_leaves_the_old_task_and_redelivery_reuses_the_outcome(
    harness: Harness,
) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment(simulate_decline=True)
    harness.break_next_commit("fail")
    assert (await worker.run(row)).disposition is Disposition.RETRY
    payment = await harness.payment(row.payment_id)
    assert (payment.status, payment.process_attempts) == (PaymentStatus.PENDING, 0)
    assert (payment.event_id, payment.processed_at) == (None, None)
    assert await harness.rows(row.payment_id) == [await harness.row(row.message_id)]
    assert (await harness.row(row.message_id)).handled_at is None
    assert await harness.notifications() == 0

    assert (await worker.run(row)).disposition is Disposition.ACK
    assert (await harness.payment(row.payment_id)).failure_code is FailureCode.DECLINED
    assert worker.gateway.requests[0] == worker.gateway.requests[1]
    await single_first_delivery(harness, row)


@pytest.mark.case("PAY-07", "FLT-09")
async def test_lost_commit_confirmation_is_not_acked_and_the_repeat_skips_the_gateway(
    harness: Harness,
) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment()
    harness.break_next_commit("lost_ack")
    assert (await worker.run(row)).disposition is Disposition.RETRY
    committed = await harness.payment(row.payment_id)
    assert committed.status is PaymentStatus.SUCCEEDED

    outcome = await worker.run(row)
    assert outcome == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, row.message_id)
    assert len(worker.gateway.requests) == 1
    assert await harness.payment(row.payment_id) == committed
    await single_first_delivery(harness, row)


@pytest.mark.case("MQ-08")
async def test_database_down_on_read_is_retry_not_quarantine(harness: Harness) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment()
    harness.outage(True)
    outcome = await worker.run(row)
    assert outcome == TaskOutcome(Disposition.RETRY, "storage_unavailable", row.message_id)
    assert outcome.quarantine is None
    assert worker.gateway.requests == []
    harness.outage(False)
    assert (await worker.run(row)).disposition is Disposition.ACK


@pytest.mark.case("MQ-08")
async def test_database_down_at_commit_is_retry(harness: Harness) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment()

    async def outage(_: object) -> None:
        harness.outage(True)

    worker.gateway.before_charge = outage
    assert (await worker.run(row)).disposition is Disposition.RETRY
    harness.outage(False)
    payment = await harness.payment(row.payment_id)
    assert (payment.status, payment.process_attempts) == (PaymentStatus.PENDING, 0)
    worker.gateway.before_charge = None
    assert (await worker.run(row)).disposition is Disposition.ACK


# --- step 2 checks against stored rows --------------------------------------------------


@pytest.mark.case("MQ-05")
async def test_unknown_row_is_quarantined_without_external_call(harness: Harness) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment()
    ghost = replace(row, message_id=uuid7())
    ghost = replace(ghost, payload={**row.payload, "message_id": str(ghost.message_id)})
    outcome = await worker.run(ghost)
    assert outcome.disposition is Disposition.QUARANTINE
    assert outcome.reason == QuarantineReason.UNKNOWN_MESSAGE.value
    assert worker.gateway.requests == []


@pytest.mark.case("MQ-05")
async def test_attempt_ahead_of_the_counter_is_inconsistent(harness: Harness) -> None:
    worker = make_worker(harness)
    first = await harness.add_payment()
    message_id = uuid7()
    payload = build_envelope(
        kind=TaskKind.PAYMENT_PROCESS,
        message_id=str(message_id),
        payment_id=str(first.payment_id),
        attempt=2,
    ).model_dump(mode="json")
    skipped = replace(first, message_id=message_id, attempt=2, payload=payload)
    await harness.insert(skipped)
    before = await harness.payment(first.payment_id)
    outcome = await worker.run(skipped)
    assert outcome.reason == QuarantineReason.INCONSISTENT_STATE.value
    assert worker.gateway.requests == []
    assert await harness.payment(first.payment_id) == before


@pytest.mark.case("RET-02")
async def test_premature_task_is_inconsistent_until_due(harness: Harness) -> None:
    worker = make_worker(harness)
    row = await harness.add_payment()
    await harness.postpone(row.message_id, 3)
    early = await harness.row(row.message_id)
    outcome = await worker.run(early)
    assert outcome.reason == QuarantineReason.INCONSISTENT_STATE.value
    assert worker.gateway.requests == []
    await worker.wait_for(early)
    assert (await worker.run(early)).disposition is Disposition.ACK


# --- webhook.send -----------------------------------------------------------------------


@pytest.mark.case("WH-08", "ST-03", "ST-04")
async def test_2xx_is_delivered_without_touching_the_outcome(harness: Harness) -> None:
    worker = make_worker(harness, 204)
    send = await processed(worker)
    before = await harness.payment(send.payment_id)
    await worker.wait_for(send)
    assert await worker.run(send) == TaskOutcome.ack("delivered", send.message_id)
    payment = await harness.payment(send.payment_id)
    handled = await harness.row(send.message_id)
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.DELIVERED, 1)
    assert payment.delivered_at is not None
    assert payment.delivered_at == handled.handled_at
    assert payment.next_attempt_at is None
    assert await harness.last_error(send.payment_id) is None
    for name in ("amount", "currency", "status", "failure_code", "event_id", "processed_at"):
        assert getattr(payment, name) == getattr(before, name)
    assert len(await harness.rows(send.payment_id)) == 2
    assert worker.sender.sent[0].body == event_body(payment.event())


@pytest.mark.case("WH-09")
@pytest.mark.parametrize(
    ("status", "code"), [(301, DeliveryError.HTTP_3XX), (503, DeliveryError.HTTP_5XX)]
)
async def test_non_2xx_schedules_a_delayed_retry(
    harness: Harness, status: int, code: DeliveryError
) -> None:
    worker = make_worker(harness, status)
    send = await processed(worker)
    assert await worker.run(send) == TaskOutcome.ack("retry", send.message_id)
    payment = await harness.payment(send.payment_id)
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.RETRY, 1)
    assert payment.delivered_at is None
    assert await harness.last_error(send.payment_id) == code.value
    handled = await harness.row(send.message_id)
    second = await last_row(harness, send.payment_id, TaskKind.WEBHOOK_SEND)
    assert second.attempt == 2
    assert second.payload["event_id"] == send.payload["event_id"]
    assert second.available_at - handled.handled_at == timedelta(seconds=2)  # type: ignore[operator]
    assert payment.next_attempt_at == second.available_at
    assert (await worker.run(second)).reason == QuarantineReason.INCONSISTENT_STATE.value
    assert len(worker.sender.sent) == 1


@pytest.mark.case("RET-04", "RET-01", "ST-03")
async def test_three_failures_end_in_one_dead_letter(harness: Harness) -> None:
    worker = make_worker(harness, 500, DeliveryError.TIMEOUT, 404)
    send = await processed(worker)
    outcomes = await deliver_all(worker, send)
    assert [o.reason for o in outcomes] == ["retry", "retry", "dead_letter"]
    payment = await harness.payment(send.payment_id)
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.DEAD_LETTER, 3)
    assert (payment.next_attempt_at, payment.delivered_at) == (None, None)
    assert payment.status is PaymentStatus.SUCCEEDED
    sends = await harness.rows(send.payment_id, TaskKind.WEBHOOK_SEND)
    assert [r.attempt for r in sends] == [1, 2, 3]
    assert sends[1].available_at - sends[0].handled_at == timedelta(seconds=2)  # type: ignore[operator]
    assert sends[2].available_at - sends[1].handled_at == timedelta(seconds=4)  # type: ignore[operator]
    [dead] = await harness.rows(send.payment_id, TaskKind.WEBHOOK_DEAD)
    assert dead.attempt == 3
    assert dead.payload["reason"] == "http_4xx"
    assert dead.payload["source_message_id"] == str(sends[2].message_id)
    assert dead.payload["event_id"] == str(payment.event_id)
    assert dead.available_at == sends[2].handled_at
    assert schema_errors("webhook.dead", dead.payload) == []
    assert await harness.last_error(send.payment_id) == "http_4xx"


@pytest.mark.case("RET-05")
async def test_third_attempt_succeeds(harness: Harness) -> None:
    worker = make_worker(harness, DeliveryError.NETWORK_ERROR, 503, 200)
    send = await processed(worker)
    outcomes = await deliver_all(worker, send)
    assert [o.reason for o in outcomes] == ["retry", "retry", "delivered"]
    payment = await harness.payment(send.payment_id)
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.DELIVERED, 3)
    assert await harness.rows(send.payment_id, TaskKind.WEBHOOK_DEAD) == []
    assert await harness.last_error(send.payment_id) is None


@pytest.mark.case("RET-06")
async def test_both_stages_exhausted_keep_separate_budgets(harness: Harness) -> None:
    worker = make_worker(harness, 500, 500, 500, mode=GatewayFailureMode.TRANSIENT)
    row = await harness.add_payment(simulate_decline=True)
    await worker.drain()
    payment = await harness.payment(row.payment_id)
    assert (payment.process_attempts, payment.webhook_attempts) == (3, 3)
    [payment_dead] = await harness.rows(row.payment_id, TaskKind.PAYMENT_DEAD)
    [webhook_dead] = await harness.rows(row.payment_id, TaskKind.WEBHOOK_DEAD)
    assert payment_dead.message_id != webhook_dead.message_id
    assert payment_dead.payload["reason"] == "processing_exhausted"
    assert webhook_dead.payload["reason"] == "http_5xx"


@pytest.mark.case("RET-08")
async def test_repeat_of_the_finished_third_attempt_changes_nothing(harness: Harness) -> None:
    worker = make_worker(harness, 500, 500, 500)
    send = await processed(worker)
    await deliver_all(worker, send)
    third = await last_row(harness, send.payment_id, TaskKind.WEBHOOK_SEND)
    before = (await harness.rows(send.payment_id), await harness.payment(send.payment_id))
    outcome = await worker.run(third)
    assert outcome == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, third.message_id)
    assert len(worker.sender.sent) == 3
    assert (await harness.rows(send.payment_id), await harness.payment(send.payment_id)) == before


@pytest.mark.case("FLT-07", "FLT-06", "WH-07")
async def test_2xx_lost_before_t3_repeats_the_same_attempt(harness: Harness) -> None:
    worker = make_worker(harness, 200, 200)
    send = await processed(worker)
    harness.break_next_commit("fail")
    assert (await worker.run(send)).disposition is Disposition.RETRY
    payment = await harness.payment(send.payment_id)
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.SCHEDULED, 0)
    worker.clock.now += 7
    assert (await worker.run(send)).reason == "delivered"
    first, second = worker.sender.sent
    assert first.body == second.body
    assert first.headers["X-Webhook-Attempt"] == second.headers["X-Webhook-Attempt"] == "1"
    payment = await harness.payment(send.payment_id)
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.DELIVERED, 1)


@pytest.mark.case("MQ-03", "FLT-08")
async def test_lost_t3_confirmation_is_acked_on_repeat_without_a_call(harness: Harness) -> None:
    worker = make_worker(harness, 500)
    send = await processed(worker)
    harness.break_next_commit("lost_ack")
    assert (await worker.run(send)).disposition is Disposition.RETRY
    outcome = await worker.run(send)
    assert outcome == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, send.message_id)
    assert len(worker.sender.sent) == 1
    assert len(await harness.rows(send.payment_id, TaskKind.WEBHOOK_SEND)) == 2


class DuplicateSender(ScriptedSender):
    """While the first call is in flight, the same message is handled to the end once."""

    def __init__(self) -> None:
        super().__init__()
        self.worker: Worker | None = None
        self.message: OutboxRecord | None = None
        self.inner: list[TaskOutcome] = []

    async def deliver(self, url: str, body: bytes, headers: Mapping[str, str]) -> DeliveryResult:
        worker, message = self.worker, self.message
        self.worker = None
        if worker is not None and message is not None:
            self.inner.append(await worker.run(message))
        return await super().deliver(url, body, headers)


@pytest.mark.case("ST-05")
async def test_concurrent_delivery_result_is_not_applied_twice(harness: Harness) -> None:
    sender = DuplicateSender()
    worker = make_worker(harness, sender=sender)
    send = await processed(worker)
    sender.worker, sender.message = worker, send
    outer = await worker.run(send)
    assert sender.inner == [TaskOutcome.ack("delivered", send.message_id)]
    assert outer == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, send.message_id)
    payment = await harness.payment(send.payment_id)
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.DELIVERED, 1)
    assert len(await harness.rows(send.payment_id)) == 2


async def test_pg_harness_reads_back_what_the_fake_would(worker_db: OutboxDatabase) -> None:
    """The PG harness itself: a seeded row is due now and its payload is the envelope."""
    async with pg_harness(worker_db) as pg:
        assert isinstance(pg, PgHarness)
        row = await pg.add_payment()
        assert await pg.lag(row) <= 0
        assert row.payload["message_id"] == str(row.message_id)
        assert UUID(row.payload["payment_id"]) == row.payment_id
        assert await pg.pending_work() == [row]
