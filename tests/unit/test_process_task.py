"""ProcessTask, steps 1–2 of the handler: envelope, identity and task checks (spec §6.1)."""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import logging
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import UUID, uuid7

import pytest
from hypothesis import given
from hypothesis import strategies as st
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

from payments.application import process_task as module
from payments.application.ports import StoredPayment
from payments.application.process_task import IncomingMessage
from payments.application.tasks import Disposition, TaskOutcome, settle
from payments.domain.canonical import canonical_bytes
from payments.domain.constants import (
    MAX_ENVELOPE_BYTES,
    FailureCode,
    PaymentStatus,
    QuarantineReason,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import InvalidTransition
from payments.domain.messages import PaymentProcessEnvelope, build_envelope
from payments.domain.transitions import TaskVerdict
from payments.observability import JsonFormatter
from tests.fakes import OutboxRecord, message_for
from tests.worker_support import Worker, make_worker

pytestmark = pytest.mark.unit

SCHEMAS = Path(__file__).resolve().parents[2] / "contracts" / "messages"


def invalid_message_schema() -> Draft202012Validator:
    schema = json.loads((SCHEMAS / "invalid.message.json").read_text(encoding="utf-8"))
    return Draft202012Validator(schema)


def sha(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


@pytest.fixture
def worker() -> Worker:
    return make_worker()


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


def assert_untouched(worker: Worker, row: OutboxRecord, before: StoredPayment) -> None:
    """No external call and no write: the decision is left to the operator."""
    assert worker.gateway.requests == []
    assert worker.sender.sent == []
    assert worker.storage.commits == 0
    assert worker.storage.payments[row.payment_id] == before


def assert_quarantined(
    outcome: TaskOutcome, reason: QuarantineReason, body: bytes, source: UUID | None
) -> None:
    assert outcome.disposition is Disposition.QUARANTINE
    assert outcome.reason == reason.value
    assert outcome.message_id == source
    diagnostics = outcome.quarantine
    assert diagnostics is not None
    assert diagnostics.reason == reason.value
    assert diagnostics.body_sha256 == sha(body)
    assert diagnostics.amqp_message_id == "sha256:" + sha(body)
    assert diagnostics.source_message_id == (None if source is None else str(source))
    data = json.loads(diagnostics.to_bytes())
    assert list(invalid_message_schema().iter_errors(data)) == []


# --- step 1: the body and the AMQP properties ------------------------------------------


def _valid_body() -> dict[str, Any]:
    return {
        "version": 1,
        "message_id": str(uuid7()),
        "payment_id": str(uuid7()),
        "kind": "payment.process",
        "attempt": 1,
    }


def _bad_bodies() -> list[tuple[bytes, QuarantineReason]]:
    body = _valid_body()
    return [
        (b"x" * (MAX_ENVELOPE_BYTES + 1), QuarantineReason.OVERSIZE),
        (b"{not json", QuarantineReason.INVALID_ENVELOPE),
        (b"[]", QuarantineReason.INVALID_ENVELOPE),
        (canonical_bytes({**body, "version": 2}), QuarantineReason.UNSUPPORTED_VERSION),
        (canonical_bytes({**body, "kind": "payment.dead"}), QuarantineReason.INVALID_ENVELOPE),
        (canonical_bytes({**body, "attempt": 4}), QuarantineReason.INVALID_ENVELOPE),
        (canonical_bytes({**body, "extra": 1}), QuarantineReason.INVALID_ENVELOPE),
        (canonical_bytes({**body, "kind": "webhook.send"}), QuarantineReason.INVALID_ENVELOPE),
    ]


@pytest.mark.case("MQ-04")
@pytest.mark.parametrize(("body", "reason"), _bad_bodies())
async def test_unreadable_body_is_quarantined_by_hash(
    worker: Worker, body: bytes, reason: QuarantineReason
) -> None:
    outcome = await worker.handle(
        IncomingMessage(body, str(uuid7()), str(uuid7()), "payment.process", "application/json")
    )
    assert_quarantined(outcome, reason, body, None)
    assert worker.storage.loads == 0
    assert worker.gateway.requests == []


@pytest.mark.case("MQ-04")
@pytest.mark.parametrize(
    "change",
    [
        {"message_id": None},
        {"message_id": "019b1a2c-3d50-7a1b-8c2d-3e4f5a6b7c8d"},
        {"correlation_id": None},
        {"correlation_id": "019b1a2c-3d50-7a1b-8c2d-3e4f5a6b7c8d"},
        {"type": None},
        {"type": "webhook.send"},
        {"content_type": None},
        {"content_type": "text/plain"},
        {"content_type": "application/json; charset=latin-1"},
    ],
)
async def test_properties_must_match_the_body(worker: Worker, change: dict[str, Any]) -> None:
    row = worker.storage.add_payment()
    before = worker.storage.payments[row.payment_id]
    message = replace(message_for(row), **change)
    outcome = await worker.handle(message)
    assert_quarantined(outcome, QuarantineReason.INVALID_ENVELOPE, message.body, None)
    assert worker.storage.loads == 0
    assert_untouched(worker, row, before)


# --- step 1: the message is the stored task ---------------------------------------------


@pytest.mark.case("MQ-05")
async def test_unknown_row_is_quarantined_without_external_call(worker: Worker) -> None:
    body = _valid_body()
    raw = canonical_bytes(body)
    message = IncomingMessage(
        raw, body["message_id"], body["payment_id"], "payment.process", "application/json"
    )
    outcome = await worker.handle(message)
    assert_quarantined(outcome, QuarantineReason.UNKNOWN_MESSAGE, raw, None)
    assert worker.storage.loads == 1
    assert worker.gateway.requests == []


def _forged(row: OutboxRecord, **changes: Any) -> IncomingMessage:
    """A well-formed message that carries the stored id but differs from the stored row."""
    payload = {**row.payload, **changes}
    return IncomingMessage(
        canonical_bytes(payload),
        payload["message_id"],
        payload["payment_id"],
        payload["kind"],
        "application/json",
    )


@pytest.mark.case("MQ-05")
@pytest.mark.parametrize(
    "changes",
    [
        {"payment_id": "019b1a2c-3d50-7a1b-8c2d-3e4f5a6b7c8d"},
        {"attempt": 2},
        {"kind": "webhook.send", "event_id": "019b1a2c-3d50-7a1b-8c2d-3e4f5a6b7c8d"},
    ],
)
async def test_changed_payload_is_inconsistent(worker: Worker, changes: dict[str, Any]) -> None:
    row = worker.storage.add_payment()
    before = worker.storage.payments[row.payment_id]
    message = _forged(row, **changes)
    outcome = await worker.handle(message)
    assert_quarantined(outcome, QuarantineReason.INCONSISTENT_STATE, message.body, row.message_id)
    assert_untouched(worker, row, before)


@pytest.mark.case("MQ-05")
async def test_stored_row_of_another_payment_is_inconsistent(worker: Worker) -> None:
    row = worker.storage.add_payment()
    other = worker.storage.add_payment()
    # The row points at a payment the snapshot does not belong to: a corrupted join.
    worker.storage.payments[row.payment_id] = worker.storage.payments[other.payment_id]
    outcome = await worker.run(row)
    assert outcome.reason == QuarantineReason.INCONSISTENT_STATE.value
    assert worker.gateway.requests == []


@pytest.mark.case("MQ-05")
async def test_attempt_ahead_of_the_counter_is_inconsistent(worker: Worker) -> None:
    first = worker.storage.add_payment()
    payload = build_envelope(
        kind=TaskKind.PAYMENT_PROCESS,
        message_id=str(uuid7()),
        payment_id=str(first.payment_id),
        attempt=2,
    ).model_dump(mode="json")
    skipped = replace(first, message_id=UUID(payload["message_id"]), attempt=2, payload=payload)
    worker.storage.put(skipped)
    before = worker.storage.payments[first.payment_id]
    outcome = await worker.run(skipped)
    assert_quarantined(
        outcome,
        QuarantineReason.INCONSISTENT_STATE,
        message_for(skipped).body,
        skipped.message_id,
    )
    assert_untouched(worker, first, before)


@pytest.mark.case("RET-02")
async def test_premature_task_is_inconsistent(worker: Worker) -> None:
    row = worker.storage.add_payment()
    early = replace(row, available_at=worker.storage.now.replace(second=1))
    worker.storage.put(early)
    outcome = await worker.run(early)
    assert outcome.disposition is Disposition.QUARANTINE
    assert outcome.reason == QuarantineReason.INCONSISTENT_STATE.value
    assert worker.gateway.requests == []
    # Once due, the very same row runs normally.
    worker.wait_for(early)
    assert (await worker.run(early)).disposition is Disposition.ACK


async def _final(worker: Worker, **kwargs: Any) -> OutboxRecord:
    """Process the payment to its outcome and return the scheduled ``webhook.send`` №1."""
    row = worker.storage.add_payment(**kwargs)
    await worker.run(row)
    return worker.storage.last_row(row.payment_id, TaskKind.WEBHOOK_SEND)


async def test_delivery_for_pending_payment_is_inconsistent(worker: Worker) -> None:
    row = worker.storage.add_payment()
    payload = build_envelope(
        kind=TaskKind.WEBHOOK_SEND,
        message_id=str(uuid7()),
        payment_id=str(row.payment_id),
        attempt=1,
        event_id=str(uuid7()),
    ).model_dump(mode="json")
    send = OutboxRecord(
        UUID(payload["message_id"]),
        row.payment_id,
        TaskKind.WEBHOOK_SEND,
        1,
        payload,
        row.request_id,
        worker.storage.now,
    )
    worker.storage.put(send)
    outcome = await worker.run(send)
    assert outcome.reason == QuarantineReason.INCONSISTENT_STATE.value
    assert worker.sender.sent == []


async def test_foreign_event_is_inconsistent(worker: Worker) -> None:
    send = await _final(worker)
    payload = {**send.payload, "event_id": str(uuid7())}
    forged = replace(send, payload=payload)
    worker.storage.put(forged)
    outcome = await worker.run(forged)
    assert outcome.reason == QuarantineReason.INCONSISTENT_STATE.value
    assert worker.sender.sent == []


@pytest.mark.case("ST-02")
async def test_impossible_stored_state_is_inconsistent(worker: Worker) -> None:
    row = worker.storage.add_payment()
    broken = replace(
        worker.storage.payments[row.payment_id],
        status=PaymentStatus.FAILED,
        failure_code=None,
    )
    worker.storage.payments[row.payment_id] = broken
    outcome = await worker.run(row)
    assert outcome.reason == QuarantineReason.INCONSISTENT_STATE.value
    assert worker.gateway.requests == []


# --- step 2: duplicates -------------------------------------------------------------------


@pytest.mark.case("MQ-03", "PAY-07")
async def test_handled_duplicate_is_acked_without_side_effects(worker: Worker) -> None:
    row = worker.storage.add_payment()
    await worker.run(row)
    commits = worker.storage.commits
    after = worker.storage.payments[row.payment_id]
    outcome = await worker.run(row)
    assert outcome == TaskOutcome.ack(TaskVerdict.ALREADY_HANDLED.value, row.message_id)
    assert len(worker.gateway.requests) == 1
    assert worker.storage.commits == commits
    assert worker.storage.payments[row.payment_id] == after
    assert len(worker.storage.rows(row.payment_id, TaskKind.WEBHOOK_SEND)) == 1


@pytest.mark.case("PAY-07")
async def test_unhandled_row_behind_the_counter_is_stale(worker: Worker) -> None:
    row = worker.storage.add_payment()
    await worker.run(row)
    # The row lost its handled mark (e.g. restored from an old backup); the counter has moved.
    worker.storage.put(replace(worker.storage.outbox[row.message_id], handled_at=None))
    outcome = await worker.run(row)
    assert outcome == TaskOutcome.ack(TaskVerdict.STALE.value, row.message_id)
    assert len(worker.gateway.requests) == 1


# --- infrastructure and unexpected errors ---------------------------------------------


@pytest.mark.case("MQ-08")
async def test_database_down_on_read_is_retry_not_quarantine(worker: Worker) -> None:
    row = worker.storage.add_payment()
    worker.storage.unavailable = True
    outcome = await worker.run(row)
    assert outcome == TaskOutcome(Disposition.RETRY, "storage_unavailable", row.message_id)
    assert outcome.quarantine is None
    assert worker.gateway.requests == []
    worker.storage.unavailable = False
    assert (await worker.run(row)).disposition is Disposition.ACK


@pytest.mark.case("MQ-08")
async def test_database_down_at_commit_is_retry(worker: Worker) -> None:
    row = worker.storage.add_payment()

    async def outage(_: object) -> None:
        worker.storage.unavailable = True

    worker.gateway.before_charge = outage
    outcome = await worker.run(row)
    assert outcome.disposition is Disposition.RETRY
    assert worker.storage.payments[row.payment_id].status is PaymentStatus.PENDING


async def test_unexpected_error_is_a_handler_error(worker: Worker, stream: io.StringIO) -> None:
    row = worker.storage.add_payment()
    before = worker.storage.payments[row.payment_id]
    worker.gateway.error = RuntimeError("secret detail http://internal.example/x")
    outcome = await worker.run(row)
    assert outcome.disposition is Disposition.HANDLER_ERROR
    assert outcome.message_id == row.message_id
    diagnostics = outcome.quarantine
    assert diagnostics is not None
    assert diagnostics.reason == QuarantineReason.HANDLER_ERROR.value
    assert diagnostics.source_message_id == str(row.message_id)
    assert diagnostics.body_sha256 == sha(message_for(row).body)
    assert worker.storage.payments[row.payment_id] == before
    assert worker.storage.commits == 0
    [entry] = [e for e in entries(stream) if e["action"] == "task.handler_error"]
    assert entry["level"] == "ERROR"
    assert entry["error_type"] == "RuntimeError"
    assert "secret detail" not in stream.getvalue()
    assert "internal.example" not in stream.getvalue()


@pytest.mark.case("MQ-04")
@pytest.mark.parametrize(
    "kind", [[], {}, ["payment.process"], {"payment.process": 1}, 1, 1.5, True, None]
)
async def test_non_string_kind_is_quarantined_by_hash(worker: Worker, kind: object) -> None:
    body = canonical_bytes({**_valid_body(), "kind": kind})
    outcome = await worker.handle(
        IncomingMessage(body, None, None, "payment.process", "application/json")
    )
    assert_quarantined(outcome, QuarantineReason.INVALID_ENVELOPE, body, None)
    assert worker.storage.loads == 0


@pytest.mark.case("MQ-04")
@pytest.mark.parametrize("body", [b'{"version":1,"kind":[]}', b'{"version":1,"kind":{}}'])
async def test_minimal_forged_bodies_are_quarantined(worker: Worker, body: bytes) -> None:
    outcome = await worker.handle(IncomingMessage(body, None, None, None, None))
    assert_quarantined(outcome, QuarantineReason.INVALID_ENVELOPE, body, None)


@pytest.mark.case("MQ-04", "MQ-10")
async def test_validation_crash_is_quarantined_not_retried(
    worker: Worker, monkeypatch: pytest.MonkeyPatch, stream: io.StringIO
) -> None:
    """Defence in depth: a validator bug must not leave a poison message without a key."""

    def explode(_: bytes) -> PaymentProcessEnvelope:
        raise RecursionError

    monkeypatch.setattr(module, "parse_work_envelope", explode)
    row = worker.storage.add_payment()
    outcome = await worker.run(row)
    assert_quarantined(outcome, QuarantineReason.INVALID_ENVELOPE, message_for(row).body, None)
    assert worker.storage.loads == 0
    [entry] = [e for e in entries(stream) if e["action"] == "task.validation_error"]
    assert (entry["level"], entry["error_type"]) == ("ERROR", "RecursionError")


json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.text(max_size=20),
    lambda children: (
        st.lists(children, max_size=3) | st.dictionaries(st.text(max_size=12), children, max_size=3)
    ),
    max_leaves=10,
)
envelope_like = st.fixed_dictionaries(
    {},
    optional={
        "version": st.one_of(st.just(1), json_values),
        "message_id": st.one_of(st.uuids().map(str), json_values),
        "payment_id": st.one_of(st.uuids().map(str), json_values),
        "kind": st.one_of(st.sampled_from(["payment.process", "webhook.send"]), json_values),
        "attempt": st.one_of(st.integers(0, 4), json_values),
        "event_id": st.one_of(st.uuids().map(str), json_values),
    },
)


@pytest.mark.case("MQ-04")
@given(st.one_of(json_values, envelope_like), st.booleans())
def test_arbitrary_json_never_yields_an_unkeyed_handler_error(
    value: object, with_properties: bool
) -> None:
    body = json.dumps(value).encode()
    keys = value if isinstance(value, dict) else {}

    def prop(name: str) -> str | None:
        item = keys.get(name)
        return item if with_properties and isinstance(item, str) else None

    message = IncomingMessage(
        body, prop("message_id"), prop("payment_id"), prop("kind"), "application/json"
    )
    outcome = asyncio.run(make_worker().handle(message))
    assert not (outcome.disposition is Disposition.HANDLER_ERROR and outcome.message_id is None)
    assert outcome.disposition in {Disposition.QUARANTINE, Disposition.ACK}
    if outcome.message_id is None:
        assert outcome.disposition is Disposition.QUARANTINE
        assert outcome.quarantine is not None
        assert outcome.quarantine.body_sha256 == sha(body)


# --- outcomes -----------------------------------------------------------------------------


def test_settle_refuses_a_task_that_may_proceed() -> None:
    envelope = build_envelope(
        kind=TaskKind.PAYMENT_PROCESS,
        message_id=str(uuid7()),
        payment_id=str(uuid7()),
        attempt=1,
    )
    assert isinstance(envelope, PaymentProcessEnvelope)
    with pytest.raises(ValueError, match="proceed"):
        settle(TaskVerdict.PROCEED, envelope, "0" * 64)


def test_quarantine_never_names_an_unverified_message() -> None:
    outcome = TaskOutcome.quarantined(QuarantineReason.INVALID_ENVELOPE, "a" * 64)
    assert outcome.message_id is None
    assert outcome.quarantine is not None
    assert outcome.quarantine.to_bytes() == canonical_bytes(
        {"body_sha256": "a" * 64, "reason": "invalid_envelope", "version": 1}
    )


def test_stored_payment_hides_the_destination() -> None:
    storage = make_worker().storage
    row = storage.add_payment(webhook_url="https://hooks.example.com/secret-path")
    text = repr(storage.payments[row.payment_id])
    assert "secret-path" not in text
    assert "simulate_decline" not in text


@pytest.mark.parametrize(
    ("status", "failure_code"),
    [(PaymentStatus.PENDING, None), (PaymentStatus.SUCCEEDED, None)],
)
def test_event_needs_a_final_outcome(status: PaymentStatus, failure_code: FailureCode) -> None:
    storage = make_worker().storage
    row = storage.add_payment()
    payment = replace(
        storage.payments[row.payment_id],
        status=status,
        failure_code=failure_code,
        webhook_status=WebhookStatus.SCHEDULED,
    )
    with pytest.raises(InvalidTransition, match="final outcome"):
        payment.event()


# --- what the handler logs (§8.4: action, reason and ids, never the body) ----------------


def logged(buffer: io.StringIO) -> list[dict[str, Any]]:
    """Log entries without the fields that change on every run."""
    return [
        {k: v for k, v in entry.items() if k not in {"ts", "service", "logger"}}
        for entry in entries(buffer)
    ]


def _process_envelope(attempt: int = 2) -> PaymentProcessEnvelope:
    envelope = build_envelope(
        kind=TaskKind.PAYMENT_PROCESS,
        message_id=str(uuid7()),
        payment_id=str(uuid7()),
        attempt=attempt,
    )
    assert isinstance(envelope, PaymentProcessEnvelope)
    return envelope


def _task_fields(envelope: PaymentProcessEnvelope) -> dict[str, Any]:
    return {
        "message_id": envelope.message_id,
        "payment_id": envelope.payment_id,
        "kind": "payment.process",
        "attempt": envelope.attempt,
    }


@pytest.mark.parametrize(
    "reason", [QuarantineReason.INCONSISTENT_STATE, QuarantineReason.UNKNOWN_MESSAGE]
)
def test_settled_quarantine_is_logged_with_the_task(
    stream: io.StringIO, reason: QuarantineReason
) -> None:
    envelope = _process_envelope()
    settle(reason, envelope, "0" * 64)
    assert logged(stream) == [
        {"level": "ERROR", "action": "task.quarantined", "reason": reason.value}
        | _task_fields(envelope)
    ]


@pytest.mark.parametrize("verdict", [TaskVerdict.ALREADY_HANDLED, TaskVerdict.STALE])
def test_settled_duplicate_is_logged_with_the_task(
    stream: io.StringIO, verdict: TaskVerdict
) -> None:
    envelope = _process_envelope()
    outcome = settle(verdict, envelope, "0" * 64)
    assert outcome == TaskOutcome(Disposition.ACK, verdict.value, UUID(envelope.message_id))
    assert logged(stream) == [
        {"level": "INFO", "action": "task.duplicate", "reason": verdict.value}
        | _task_fields(envelope)
    ]


def test_settle_names_the_refused_verdict_exactly() -> None:
    with pytest.raises(ValueError, match=r"^a task that may proceed is not settled$"):
        settle(TaskVerdict.PROCEED, _process_envelope(), "0" * 64)


async def test_rejected_properties_log_only_the_reason(worker: Worker, stream: io.StringIO) -> None:
    row = worker.storage.add_payment()
    await worker.handle(replace(message_for(row), type="webhook.send"))
    assert logged(stream) == [
        {"level": "ERROR", "action": "task.quarantined", "reason": "invalid_envelope"}
    ]


async def test_storage_outage_is_logged_with_the_message_id(
    worker: Worker, stream: io.StringIO
) -> None:
    row = worker.storage.add_payment()
    worker.storage.unavailable = True
    await worker.run(row)
    assert logged(stream) == [
        {
            "level": "WARNING",
            "action": "task.storage_unavailable",
            "message_id": str(row.message_id),
        }
    ]


async def test_handler_error_outcome_and_log_name_the_message(
    worker: Worker, stream: io.StringIO
) -> None:
    row = worker.storage.add_payment()
    worker.gateway.error = RuntimeError("boom")
    outcome = await worker.run(row)
    assert (outcome.reason, outcome.message_id) == ("handler_error", row.message_id)
    [entry] = [e for e in logged(stream) if e["action"] == "task.handler_error"]
    assert entry.pop("frames")  # exc=True: where it failed, never the message
    assert entry == {
        "level": "ERROR",
        "action": "task.handler_error",
        "message_id": str(row.message_id),
        "error_type": "RuntimeError",
    }
