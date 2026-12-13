"""Stage webhook.send: signed POST, then T3 (spec §7.1, §7.2, §6.3, §4.3)."""

from __future__ import annotations

import io
import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

from payments.adapters.http_transport import DeliveryResult, WebhookTransport
from payments.adapters.signing import event_body, verify
from payments.adapters.urlpolicy import UrlPolicy
from payments.application.ports import WebhookSender
from payments.application.process_payment import ProcessPaymentStage
from payments.application.process_task import ProcessTask
from payments.application.send_webhook import SendWebhookStage
from payments.application.tasks import Disposition, TaskOutcome
from payments.domain.constants import (
    AppEnv,
    DeliveryError,
    GatewayFailureMode,
    PaymentStatus,
    QuarantineReason,
    TaskKind,
    WebhookStatus,
    WebhookUrlPolicy,
)
from payments.domain.transitions import TaskVerdict
from payments.observability import JsonFormatter
from tests.fakes import FakeWorkerStorage, OutboxRecord, ScriptedSender
from tests.worker_support import SECRET, Worker, make_worker

pytestmark = pytest.mark.unit

SCHEMAS = Path(__file__).resolve().parents[2] / "contracts" / "messages"
HEADERS = {
    "Content-Type",
    "X-Webhook-Id",
    "X-Webhook-Timestamp",
    "X-Webhook-Attempt",
    "X-Webhook-Signature",
}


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


def use_sender(worker: Worker, sender: WebhookSender) -> None:
    """Rewire the handler of ``worker`` to deliver through ``sender``."""
    stage = SendWebhookStage(worker.storage, sender, SECRET, clock=worker.clock)
    payment_stage = ProcessPaymentStage(worker.storage, worker.gateway)
    worker.handle = ProcessTask(worker.storage, payment_stage, stage)


async def processed(worker: Worker, **kwargs: Any) -> OutboxRecord:
    """Run ``payment.process`` №1 and return the ``webhook.send`` №1 it scheduled."""
    row = worker.storage.add_payment(**kwargs)
    await worker.run(row)
    return worker.storage.last_row(row.payment_id, TaskKind.WEBHOOK_SEND)


async def deliver_all(worker: Worker, send: OutboxRecord) -> list[TaskOutcome]:
    """Run the delivery chain of one payment, waiting for each scheduled attempt."""
    outcomes = []
    row: OutboxRecord | None = send
    while row is not None:
        worker.wait_for(row)
        worker.clock.now += 1  # a later second, so the timestamp must change
        outcomes.append(await worker.run(row))
        rest = [
            r
            for r in worker.storage.rows(send.payment_id, TaskKind.WEBHOOK_SEND)
            if r.handled_at is None
        ]
        row = rest[0] if rest else None
    return outcomes


# --- success ------------------------------------------------------------------------------


@pytest.mark.case("WH-08", "ST-03", "ST-04")
@pytest.mark.parametrize("status", [200, 201, 202, 204, 299])
async def test_any_2xx_is_delivered(status: int, stream: io.StringIO) -> None:
    worker = make_worker(status)
    send = await processed(worker)
    before = worker.storage.payments[send.payment_id]
    worker.storage.advance(1)
    outcome = await worker.run(send)
    assert outcome == TaskOutcome.ack("delivered", send.message_id)
    payment = worker.storage.payments[send.payment_id]
    assert payment.webhook_status is WebhookStatus.DELIVERED
    assert payment.webhook_attempts == 1
    assert payment.delivered_at == worker.storage.now
    assert payment.next_attempt_at is None
    assert worker.storage.last_errors[send.payment_id] is None
    # The delivery never touches the outcome (ST-04).
    for name in ("amount", "currency", "status", "failure_code", "event_id", "processed_at"):
        assert getattr(payment, name) == getattr(before, name)
    assert worker.storage.outbox[send.message_id].handled_at == worker.storage.now
    assert len(worker.storage.rows(send.payment_id)) == 2
    [entry] = [e for e in actions(stream) if e["action"] == "webhook.delivered"]
    assert entry["http_status"] == status
    assert entry["event_id"] == str(payment.event_id)


@pytest.mark.case("WH-01", "SEC-08")
async def test_request_is_the_signed_canonical_event(stream: io.StringIO) -> None:
    worker = make_worker()
    url = "https://hooks.example.com/payments?token=abc"
    send = await processed(worker, webhook_url=url)
    await worker.run(send)
    [sent] = worker.sender.sent
    payment = worker.storage.payments[send.payment_id]
    assert sent.url == url
    assert sent.body == event_body(payment.event())
    body = json.loads(sent.body)
    assert body["event_id"] == str(payment.event_id)
    assert body["event_type"] == "payment.succeeded"
    assert body["data"]["payment_id"] == str(payment.payment_id)
    assert body["data"]["amount"] == "1500.00"
    assert set(body) == {"event_id", "event_type", "api_version", "created_at", "data"}
    assert set(sent.headers) == HEADERS
    assert sent.headers["X-Webhook-Id"] == str(payment.event_id)
    assert sent.headers["X-Webhook-Attempt"] == "1"
    assert sent.headers["X-Webhook-Timestamp"] == str(int(worker.clock.now))
    assert verify(
        SECRET,
        timestamp_header=sent.headers["X-Webhook-Timestamp"],
        body=sent.body,
        signature_header=sent.headers["X-Webhook-Signature"],
        now=int(worker.clock.now),
    )
    log = stream.getvalue()
    for secret in ("hooks.example.com", "token=abc", sent.headers["X-Webhook-Signature"]):
        assert secret not in log
    assert sent.body.decode() not in log


# --- failures and retries -----------------------------------------------------------------


@pytest.mark.case("WH-09")
@pytest.mark.parametrize(
    ("status", "code"),
    [
        (301, DeliveryError.HTTP_3XX),
        (400, DeliveryError.HTTP_4XX),
        (408, DeliveryError.HTTP_4XX),
        (429, DeliveryError.HTTP_4XX),
        (500, DeliveryError.HTTP_5XX),
        (503, DeliveryError.HTTP_5XX),
    ],
)
async def test_non_2xx_schedules_a_delayed_retry(
    status: int, code: DeliveryError, stream: io.StringIO
) -> None:
    worker = make_worker(status)
    send = await processed(worker)
    outcome = await worker.run(send)
    assert outcome == TaskOutcome.ack("retry", send.message_id)
    payment = worker.storage.payments[send.payment_id]
    assert payment.webhook_status is WebhookStatus.RETRY
    assert payment.webhook_attempts == 1
    assert payment.delivered_at is None
    assert worker.storage.last_errors[send.payment_id] == code.value
    second = worker.storage.last_row(send.payment_id, TaskKind.WEBHOOK_SEND)
    assert second.attempt == 2
    assert second.payload["event_id"] == send.payload["event_id"]
    assert second.available_at == worker.storage.now + timedelta(seconds=2)
    assert payment.next_attempt_at == second.available_at
    # Not ready yet: delivering it now would be premature.
    assert (await worker.run(second)).reason == QuarantineReason.INCONSISTENT_STATE.value
    assert len(worker.sender.sent) == 1
    [entry] = [e for e in actions(stream) if e["action"] == "webhook.retry_scheduled"]
    assert (entry["error_code"], entry["delay_seconds"]) == (code.value, 2)


@pytest.mark.case("RET-04", "RET-01", "ST-03")
async def test_three_failures_end_in_one_dead_letter(stream: io.StringIO) -> None:
    worker = make_worker(500, DeliveryError.TIMEOUT, 404)
    send = await processed(worker)
    outcomes = await deliver_all(worker, send)
    assert [o.reason for o in outcomes] == ["retry", "retry", "dead_letter"]
    payment = worker.storage.payments[send.payment_id]
    assert payment.webhook_status is WebhookStatus.DEAD_LETTER
    assert payment.webhook_attempts == 3
    assert payment.next_attempt_at is None
    assert payment.delivered_at is None
    assert payment.status is PaymentStatus.SUCCEEDED
    sends = worker.storage.rows(send.payment_id, TaskKind.WEBHOOK_SEND)
    assert [r.attempt for r in sends] == [1, 2, 3]
    assert sends[1].available_at - sends[0].handled_at == timedelta(seconds=2)  # type: ignore[operator]
    assert sends[2].available_at - sends[1].handled_at == timedelta(seconds=4)  # type: ignore[operator]
    [dead] = worker.storage.rows(send.payment_id, TaskKind.WEBHOOK_DEAD)
    assert dead.attempt == 3
    assert dead.payload["reason"] == "http_4xx"
    assert dead.payload["source_message_id"] == str(sends[2].message_id)
    assert dead.payload["event_id"] == str(payment.event_id)
    assert schema_errors("webhook.dead", dead.payload) == []
    assert worker.storage.last_errors[send.payment_id] == "http_4xx"
    [entry] = [e for e in actions(stream) if e["action"] == "webhook.dead_letter"]
    assert (entry["level"], entry["error_code"], entry["attempt"]) == ("ERROR", "http_4xx", 3)


@pytest.mark.case("RET-05")
async def test_third_attempt_succeeds() -> None:
    worker = make_worker(DeliveryError.NETWORK_ERROR, 503, 200)
    send = await processed(worker)
    outcomes = await deliver_all(worker, send)
    assert [o.reason for o in outcomes] == ["retry", "retry", "delivered"]
    payment = worker.storage.payments[send.payment_id]
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.DELIVERED, 3)
    assert worker.storage.rows(send.payment_id, TaskKind.WEBHOOK_DEAD) == []
    assert worker.storage.last_errors[send.payment_id] is None


@pytest.mark.case("RET-06")
async def test_both_stages_exhausted_keep_separate_budgets() -> None:
    worker = make_worker(500, 500, 500, mode=GatewayFailureMode.TRANSIENT)
    row = worker.storage.add_payment(simulate_decline=True)
    await worker.drain()
    payment = worker.storage.payments[row.payment_id]
    assert (payment.process_attempts, payment.webhook_attempts) == (3, 3)
    [payment_dead] = worker.storage.rows(row.payment_id, TaskKind.PAYMENT_DEAD)
    [webhook_dead] = worker.storage.rows(row.payment_id, TaskKind.WEBHOOK_DEAD)
    assert payment_dead.message_id != webhook_dead.message_id
    assert payment_dead.payload["reason"] == "processing_exhausted"
    assert webhook_dead.payload["reason"] == "http_5xx"


@pytest.mark.case("RET-08")
async def test_repeat_of_the_finished_third_attempt_changes_nothing() -> None:
    worker = make_worker(500, 500, 500)
    send = await processed(worker)
    await deliver_all(worker, send)
    third = worker.storage.last_row(send.payment_id, TaskKind.WEBHOOK_SEND)
    before = (dict(worker.storage.outbox), worker.storage.payments[send.payment_id])
    outcome = await worker.run(third)
    assert outcome == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, third.message_id)
    assert len(worker.sender.sent) == 3
    assert (dict(worker.storage.outbox), worker.storage.payments[send.payment_id]) == before


@pytest.mark.case("WH-06")
async def test_retries_resend_the_same_event_with_a_fresh_signature() -> None:
    worker = make_worker(500, 500, 204)
    send = await processed(worker)
    await deliver_all(worker, send)
    sent = worker.sender.sent
    assert len(sent) == 3
    assert len({s.body for s in sent}) == 1
    assert {s.headers["X-Webhook-Id"] for s in sent} == {send.payload["event_id"]}
    assert [s.headers["X-Webhook-Attempt"] for s in sent] == ["1", "2", "3"]
    stamps = [int(s.headers["X-Webhook-Timestamp"]) for s in sent]
    assert stamps == sorted(stamps)
    assert len(set(stamps)) == 3
    assert len({s.headers["X-Webhook-Signature"] for s in sent}) == 3
    for s, stamp in zip(sent, stamps, strict=True):
        assert verify(
            SECRET,
            timestamp_header=str(stamp),
            body=s.body,
            signature_header=s.headers["X-Webhook-Signature"],
            now=stamp,
        )


@pytest.mark.case("SEC-06")
async def test_destination_removed_from_allowlist_fails_locally() -> None:
    async def no_dns(host: str, port: int) -> list[str]:
        raise AssertionError("no resolution for a forbidden destination")

    policy = UrlPolicy(
        WebhookUrlPolicy.ALLOWLIST, AppEnv.PRODUCTION, ["https://hooks.example.com/payments"]
    )
    transport: WebhookSender = WebhookTransport(policy, resolver=no_dns)
    worker = make_worker()
    use_sender(worker, transport)
    send = await processed(worker, webhook_url="https://hooks.example.com/old")
    outcomes = await deliver_all(worker, send)
    assert [o.reason for o in outcomes] == ["retry", "retry", "dead_letter"]
    assert worker.storage.last_errors[send.payment_id] == "destination_forbidden"
    [dead] = worker.storage.rows(send.payment_id, TaskKind.WEBHOOK_DEAD)
    assert dead.payload["reason"] == "destination_forbidden"


# --- crash points -------------------------------------------------------------------------


@pytest.mark.case("FLT-07", "FLT-06", "WH-07")
async def test_2xx_lost_before_t3_repeats_the_same_attempt() -> None:
    worker = make_worker(200, 200)
    send = await processed(worker)
    worker.storage.commit_fault = "fail"
    assert (await worker.run(send)).disposition is Disposition.RETRY
    payment = worker.storage.payments[send.payment_id]
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.SCHEDULED, 0)

    worker.clock.now += 7
    # The receiver already registered the event and answers 2xx again without a new effect.
    assert (await worker.run(send)).reason == "delivered"
    first, second = worker.sender.sent
    assert first.body == second.body
    assert first.headers["X-Webhook-Id"] == second.headers["X-Webhook-Id"]
    assert first.headers["X-Webhook-Attempt"] == second.headers["X-Webhook-Attempt"] == "1"
    assert first.headers["X-Webhook-Timestamp"] != second.headers["X-Webhook-Timestamp"]
    payment = worker.storage.payments[send.payment_id]
    assert (payment.webhook_status, payment.webhook_attempts) == (WebhookStatus.DELIVERED, 1)


@pytest.mark.case("MQ-03")
async def test_lost_t3_confirmation_is_acked_on_repeat_without_a_call() -> None:
    worker = make_worker(500)
    send = await processed(worker)
    worker.storage.commit_fault = "lost_ack"
    assert (await worker.run(send)).disposition is Disposition.RETRY
    outcome = await worker.run(send)
    assert outcome == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, send.message_id)
    assert len(worker.sender.sent) == 1
    assert len(worker.storage.rows(send.payment_id, TaskKind.WEBHOOK_SEND)) == 2


class HookedSender(ScriptedSender):
    """Runs ``action`` while the HTTP call is in flight, then answers 200."""

    def __init__(self) -> None:
        super().__init__()
        self.action: Callable[[], object] = lambda: None

    async def deliver(self, url: str, body: bytes, headers: Mapping[str, str]) -> DeliveryResult:
        self.action()
        return await super().deliver(url, body, headers)


async def test_row_gone_during_the_call_is_quarantined() -> None:
    worker = make_worker()
    send = await processed(worker)
    sender = HookedSender()
    sender.action = lambda: worker.storage.outbox.pop(send.message_id)
    use_sender(worker, sender)
    outcome = await worker.run(send)
    assert outcome.reason == QuarantineReason.UNKNOWN_MESSAGE.value
    assert worker.storage.payments[send.payment_id].webhook_attempts == 0


async def test_concurrent_delivery_result_is_not_applied_twice() -> None:
    worker = make_worker()
    send = await processed(worker)
    finished = replace(
        worker.storage.payments[send.payment_id],
        webhook_status=WebhookStatus.DELIVERED,
        webhook_attempts=1,
        next_attempt_at=None,
        delivered_at=worker.storage.now,
    )
    sender = HookedSender()

    def other_worker_won() -> None:
        worker.storage.payments[send.payment_id] = finished
        worker.storage.put(replace(send, handled_at=worker.storage.now))

    sender.action = other_worker_won
    use_sender(worker, sender)
    outcome = await worker.run(send)
    assert outcome == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, send.message_id)
    assert worker.storage.payments[send.payment_id] == finished


def test_secret_must_be_32_bytes() -> None:
    storage = FakeWorkerStorage()
    with pytest.raises(ValueError, match="32 bytes"):
        SendWebhookStage(storage, ScriptedSender(), SECRET[:31])
    with pytest.raises(ValueError, match="32 bytes"):
        SendWebhookStage(storage, ScriptedSender(), SECRET + b"\0")


# --- exact entries (§8.4: the operator correlates a delivery by these ids) ----------------


def stage_entries(buffer: io.StringIO) -> list[dict[str, Any]]:
    """This stage's entries without the fields that change on every run."""
    found = []
    for entry in actions(buffer):
        if entry.pop("logger") != "payments.application.send_webhook":
            continue
        del entry["ts"], entry["service"]
        found.append(entry)
    return found


def ids(row: OutboxRecord) -> dict[str, Any]:
    return {
        "request_id": str(row.request_id),
        "payment_id": str(row.payment_id),
        "message_id": str(row.message_id),
        "event_id": row.payload["event_id"],
        "attempt": row.attempt,
    }


async def test_every_delivery_result_is_logged_with_every_id(stream: io.StringIO) -> None:
    worker = make_worker(500, DeliveryError.TIMEOUT, 404)
    send = await processed(worker)
    await deliver_all(worker, send)
    first, second, third = worker.storage.rows(send.payment_id, TaskKind.WEBHOOK_SEND)
    retry = {"level": "WARNING", "action": "webhook.retry_scheduled"}
    assert stage_entries(stream) == [
        retry | {"error_code": "http_5xx", "delay_seconds": 2} | ids(first),
        retry | {"error_code": "timeout", "delay_seconds": 4} | ids(second),
        {"level": "ERROR", "action": "webhook.dead_letter", "error_code": "http_4xx"} | ids(third),
    ]


async def test_delivery_is_logged_with_every_id(stream: io.StringIO) -> None:
    worker = make_worker(204)
    send = await processed(worker)
    await worker.run(send)
    assert stage_entries(stream) == [
        {"level": "INFO", "action": "webhook.delivered", "http_status": 204} | ids(send)
    ]


def test_short_secret_is_refused_exactly() -> None:
    with pytest.raises(ValueError, match=r"^webhook secret must be 32 bytes$"):
        SendWebhookStage(FakeWorkerStorage(), ScriptedSender(), SECRET[:31])
