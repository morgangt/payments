"""Stage payment.process: gateway outside the transaction, then T2 (spec §6.1–§6.3, §4.3)."""

from __future__ import annotations

import io
import json
import logging
from collections.abc import Iterator
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

from payments.application.ports import GatewayRequest
from payments.application.tasks import Disposition, TaskOutcome
from payments.domain.constants import (
    FailureCode,
    GatewayFailureMode,
    PaymentStatus,
    QuarantineReason,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import GatewayUnavailableBeforeExecution
from payments.domain.transitions import TaskVerdict
from payments.observability import JsonFormatter
from tests.fakes import OutboxRecord
from tests.worker_support import Worker, make_worker

pytestmark = pytest.mark.unit

SCHEMAS = Path(__file__).resolve().parents[2] / "contracts" / "messages"


def schema_errors(name: str, payload: dict[str, Any]) -> list[Any]:
    schema = json.loads((SCHEMAS / f"{name}.json").read_text(encoding="utf-8"))
    return list(Draft202012Validator(schema).iter_errors(payload))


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


def actions(buffer: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in buffer.getvalue().splitlines()]


def fail_attempts(worker: Worker, *attempts: int) -> None:
    """The gateway reports "not executed" on the given attempts and works otherwise."""

    async def hook(request: GatewayRequest) -> None:
        if request.attempt in attempts:
            raise GatewayUnavailableBeforeExecution("down")

    worker.gateway.before_charge = hook


def assert_single_first_delivery(worker: Worker, row: OutboxRecord) -> OutboxRecord:
    payment = worker.storage.payments[row.payment_id]
    [send] = worker.storage.rows(row.payment_id, TaskKind.WEBHOOK_SEND)
    assert send.attempt == 1
    assert send.payload["event_id"] == str(payment.event_id)
    assert send.available_at == payment.processed_at == payment.next_attempt_at
    assert send.request_id == row.request_id
    assert schema_errors("webhook.send", send.payload) == []
    return send


@pytest.mark.case("PAY-03")
async def test_success_commits_outcome_and_one_delivery(stream: io.StringIO) -> None:
    worker = make_worker()
    row = worker.storage.add_payment(amount=Decimal("1500.00"), currency="EUR")
    outcome = await worker.run(row)
    assert outcome == TaskOutcome.ack("processed", row.message_id)
    assert worker.gateway.requests == [
        GatewayRequest(row.payment_id, 1, Decimal("1500.00"), "EUR", simulate_decline=False)
    ]
    payment = worker.storage.payments[row.payment_id]
    assert payment.status is PaymentStatus.SUCCEEDED
    assert payment.failure_code is None
    assert payment.process_attempts == 1
    assert payment.webhook_status is WebhookStatus.SCHEDULED
    assert payment.processed_at == worker.storage.now
    assert payment.event_id is not None
    assert payment.event_id.version == 7
    assert worker.storage.outbox[row.message_id].handled_at == worker.storage.now
    assert_single_first_delivery(worker, row)
    assert worker.storage.notifications == 1
    assert worker.storage.lock_log == [("payments", row.payment_id), ("outbox", row.message_id)]
    [entry] = [e for e in actions(stream) if e["action"] == "payment.succeeded"]
    assert entry["level"] == "INFO"
    assert entry["event_id"] == str(payment.event_id)
    assert entry["request_id"] == str(row.request_id)


@pytest.mark.case("PAY-04")
async def test_decline_is_final_and_notified(stream: io.StringIO) -> None:
    worker = make_worker()
    row = worker.storage.add_payment(simulate_decline=True)
    await worker.run(row)
    payment = worker.storage.payments[row.payment_id]
    assert payment.status is PaymentStatus.FAILED
    assert payment.failure_code is FailureCode.DECLINED
    assert payment.process_attempts == 1
    assert_single_first_delivery(worker, row)
    assert worker.storage.rows(row.payment_id, TaskKind.PAYMENT_DEAD) == []
    assert worker.storage.rows(row.payment_id, TaskKind.PAYMENT_PROCESS) == [
        worker.storage.outbox[row.message_id]
    ]
    await worker.drain()
    assert len(worker.gateway.requests) == 1
    body = json.loads(worker.sender.sent[0].body)
    assert body["event_type"] == "payment.failed"
    assert body["data"]["failure_code"] == "declined"
    assert any(e["action"] == "payment.declined" for e in actions(stream))


@pytest.mark.case("PAY-05", "RET-01", "RET-02")
async def test_two_technical_errors_then_success(stream: io.StringIO) -> None:
    worker = make_worker()
    fail_attempts(worker, 1, 2)
    row = worker.storage.add_payment()
    t0 = worker.storage.now

    await worker.run(row)
    payment = worker.storage.payments[row.payment_id]
    assert (payment.status, payment.process_attempts) == (PaymentStatus.PENDING, 1)
    assert payment.webhook_status is WebhookStatus.NOT_READY
    assert payment.event_id is None
    second = worker.storage.last_row(row.payment_id, TaskKind.PAYMENT_PROCESS)
    assert second.attempt == 2
    assert second.available_at == t0 + timedelta(seconds=2)
    assert worker.storage.notifications == 0  # nothing is ready yet

    worker.wait_for(second)
    t1 = worker.storage.now
    await worker.run(second)
    third = worker.storage.last_row(row.payment_id, TaskKind.PAYMENT_PROCESS)
    assert third.attempt == 3
    assert third.available_at == t1 + timedelta(seconds=4)

    worker.wait_for(third)
    await worker.run(third)
    payment = worker.storage.payments[row.payment_id]
    assert payment.status is PaymentStatus.SUCCEEDED
    assert payment.process_attempts == 3
    assert_single_first_delivery(worker, row)
    assert worker.storage.rows(row.payment_id, TaskKind.PAYMENT_DEAD) == []
    assert [r.attempt for r in worker.gateway.requests] == [1, 2, 3]
    retries = [e for e in actions(stream) if e["action"] == "payment.retry_scheduled"]
    assert [(e["level"], e["delay_seconds"]) for e in retries] == [("WARNING", 2), ("WARNING", 4)]


@pytest.mark.case("PAY-06", "PAY-09", "RET-01")
async def test_three_technical_errors_exhaust_the_stage(stream: io.StringIO) -> None:
    worker = make_worker(mode=GatewayFailureMode.TRANSIENT)
    row = worker.storage.add_payment(simulate_decline=True)
    outcomes = await worker.drain()
    assert {o.disposition for o in outcomes} == {Disposition.ACK}

    payment = worker.storage.payments[row.payment_id]
    assert payment.status is PaymentStatus.FAILED
    assert payment.failure_code is FailureCode.PROCESSING_EXHAUSTED
    assert payment.process_attempts == 3
    assert payment.webhook_status is WebhookStatus.DELIVERED
    processes = worker.storage.rows(row.payment_id, TaskKind.PAYMENT_PROCESS)
    assert [r.attempt for r in processes] == [1, 2, 3]
    assert [r.attempt for r in worker.gateway.requests] == [1, 2, 3]
    [dead] = worker.storage.rows(row.payment_id, TaskKind.PAYMENT_DEAD)
    assert dead.attempt == 3
    assert dead.payload["reason"] == "processing_exhausted"
    assert dead.payload["source_message_id"] == str(processes[-1].message_id)
    assert dead.available_at == payment.processed_at
    assert schema_errors("payment.dead", dead.payload) == []
    [send] = worker.storage.rows(row.payment_id, TaskKind.WEBHOOK_SEND)
    assert send.available_at == payment.processed_at
    body = json.loads(worker.sender.sent[0].body)
    assert body["event_type"] == "payment.failed"
    assert body["data"]["failure_code"] == "processing_exhausted"
    [entry] = [e for e in actions(stream) if e["action"] == "payment.exhausted"]
    assert entry["level"] == "ERROR"
    assert entry["reason"] == "processing_exhausted"


# --- recovery and concurrency -------------------------------------------------------------


@pytest.mark.case("ST-05")
async def test_concurrent_result_of_the_same_task_commits_once() -> None:
    worker = make_worker()
    row = worker.storage.add_payment()
    inner: list[TaskOutcome] = []

    async def duplicate_delivery(_: GatewayRequest) -> None:
        # The duplicate arrives while the first delivery waits for the gateway.
        worker.gateway.before_charge = None
        inner.append(await worker.run(row))

    worker.gateway.before_charge = duplicate_delivery
    outer = await worker.run(row)
    assert inner == [TaskOutcome.ack("processed", row.message_id)]
    assert outer == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, row.message_id)
    assert worker.storage.commits == 1
    assert_single_first_delivery(worker, row)


@pytest.mark.case("ST-04")
async def test_failed_commit_leaves_the_old_task_and_redelivery_reuses_the_outcome() -> None:
    worker = make_worker()
    row = worker.storage.add_payment(simulate_decline=True)
    worker.storage.commit_fault = "fail"
    outcome = await worker.run(row)
    assert outcome.disposition is Disposition.RETRY
    payment = worker.storage.payments[row.payment_id]
    assert payment.status is PaymentStatus.PENDING
    assert worker.storage.rows(row.payment_id) == [worker.storage.outbox[row.message_id]]
    assert worker.storage.outbox[row.message_id].handled_at is None

    assert (await worker.run(row)).disposition is Disposition.ACK
    assert worker.storage.payments[row.payment_id].failure_code is FailureCode.DECLINED
    assert len(worker.gateway.requests) == 2
    assert worker.gateway.requests[0] == worker.gateway.requests[1]
    assert_single_first_delivery(worker, row)


@pytest.mark.case("PAY-07")
async def test_lost_commit_confirmation_is_not_acked_and_the_repeat_skips_the_gateway() -> None:
    worker = make_worker()
    row = worker.storage.add_payment()
    worker.storage.commit_fault = "lost_ack"
    assert (await worker.run(row)).disposition is Disposition.RETRY
    committed = worker.storage.payments[row.payment_id]
    assert committed.status is PaymentStatus.SUCCEEDED

    outcome = await worker.run(row)
    assert outcome == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, row.message_id)
    assert len(worker.gateway.requests) == 1
    assert worker.storage.payments[row.payment_id] == committed
    assert_single_first_delivery(worker, row)


async def test_row_gone_after_the_gateway_is_quarantined() -> None:
    worker = make_worker()
    row = worker.storage.add_payment()

    async def vanish(_: GatewayRequest) -> None:
        del worker.storage.outbox[row.message_id]

    worker.gateway.before_charge = vanish
    outcome = await worker.run(row)
    assert outcome.disposition is Disposition.QUARANTINE
    assert outcome.reason == QuarantineReason.UNKNOWN_MESSAGE.value
    assert worker.storage.commits == 0
    assert worker.storage.payments[row.payment_id].status is PaymentStatus.PENDING


async def test_counter_moved_under_the_action_is_stale() -> None:
    worker = make_worker()
    row = worker.storage.add_payment()

    async def advance_counter(_: GatewayRequest) -> None:
        payment = worker.storage.payments[row.payment_id]
        worker.storage.payments[row.payment_id] = replace(payment, process_attempts=2)

    worker.gateway.before_charge = advance_counter
    outcome = await worker.run(row)
    # The counter moved past this attempt while the gateway ran: stale, nothing written.
    assert outcome == TaskOutcome.ack(TaskVerdict.STALE.value, row.message_id)
    assert worker.storage.commits == 0


async def test_unknown_gateway_failure_decides_nothing() -> None:
    worker = make_worker()
    row = worker.storage.add_payment()
    worker.gateway.error = TimeoutError()
    outcome = await worker.run(row)
    assert outcome.disposition is Disposition.HANDLER_ERROR
    payment = worker.storage.payments[row.payment_id]
    assert (payment.status, payment.process_attempts) == (PaymentStatus.PENDING, 0)
    assert worker.storage.rows(row.payment_id) == [worker.storage.outbox[row.message_id]]


@pytest.mark.case("PAY-08")
async def test_gateway_request_holds_no_client_text() -> None:
    worker = make_worker()
    row = worker.storage.add_payment(webhook_url="https://hooks.example.com/p?q=1")
    await worker.run(row)
    [request] = worker.gateway.requests
    assert set(request.__dataclass_fields__) == {
        "payment_id",
        "attempt",
        "amount",
        "currency",
        "simulate_decline",
    }
    assert isinstance(request.payment_id, UUID)


# --- exact entries (§8.4: the operator correlates a payment by these ids) -----------------


def stage_entries(buffer: io.StringIO) -> list[dict[str, Any]]:
    """This stage's entries without the fields that change on every run."""
    found = []
    for entry in actions(buffer):
        if entry.pop("logger") != "payments.application.process_payment":
            continue
        del entry["ts"], entry["service"]
        found.append(entry)
    return found


def ids(row: OutboxRecord) -> dict[str, Any]:
    return {
        "request_id": str(row.request_id),
        "payment_id": str(row.payment_id),
        "message_id": str(row.message_id),
        "attempt": row.attempt,
    }


async def test_final_outcome_is_logged_with_every_id(stream: io.StringIO) -> None:
    worker = make_worker()
    row = worker.storage.add_payment()
    await worker.run(row)
    payment = worker.storage.payments[row.payment_id]
    assert stage_entries(stream) == [
        {
            "level": "INFO",
            "action": "payment.succeeded",
            "status": "succeeded",
            "event_id": str(payment.event_id),
        }
        | ids(row)
    ]


async def test_retry_and_exhaustion_are_logged_with_every_id(stream: io.StringIO) -> None:
    worker = make_worker(mode=GatewayFailureMode.TRANSIENT)
    row = worker.storage.add_payment(simulate_decline=True)
    await worker.drain()
    payment = worker.storage.payments[row.payment_id]
    first, second, third = worker.storage.rows(row.payment_id, TaskKind.PAYMENT_PROCESS)
    retry = {"level": "WARNING", "action": "payment.retry_scheduled"}
    assert stage_entries(stream) == [
        retry | {"delay_seconds": 2} | ids(first),
        retry | {"delay_seconds": 4} | ids(second),
        {
            "level": "ERROR",
            "action": "payment.exhausted",
            "reason": "processing_exhausted",
            "event_id": str(payment.event_id),
        }
        | ids(third),
    ]
