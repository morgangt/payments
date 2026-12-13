from __future__ import annotations

import json
from decimal import Decimal
from uuid import uuid7

import pytest

from payments.domain import messages as messages_module
from payments.domain.constants import MAX_ENVELOPE_BYTES, QuarantineReason, TaskKind
from payments.domain.jsonparse import JsonValue
from payments.domain.messages import (
    EnvelopeRejected,
    InvalidMessageEnvelope,
    PaymentProcessEnvelope,
    WebhookSendEnvelope,
    body_sha256,
    build_envelope,
    parse_work_envelope,
)

pytestmark = pytest.mark.unit

MID, PID, EID = str(uuid7()), str(uuid7()), str(uuid7())


def _raw(**overrides: object) -> bytes:
    data: dict[str, object] = {
        "version": 1,
        "message_id": MID,
        "payment_id": PID,
        "kind": "payment.process",
        "attempt": 1,
    }
    data.update(overrides)
    return json.dumps({k: v for k, v in data.items() if v is not ...}).encode()


def _rejected(raw: bytes) -> QuarantineReason:
    with pytest.raises(EnvelopeRejected) as exc:
        parse_work_envelope(raw)
    return exc.value.reason


def test_valid_process_envelope() -> None:
    envelope = parse_work_envelope(_raw())
    assert isinstance(envelope, PaymentProcessEnvelope)
    assert (envelope.message_id, envelope.payment_id, envelope.attempt) == (MID, PID, 1)


def test_valid_webhook_envelope() -> None:
    envelope = parse_work_envelope(_raw(kind="webhook.send", attempt=3, event_id=EID))
    assert isinstance(envelope, WebhookSendEnvelope)
    assert envelope.event_id == EID


def test_round_trip_through_canonical_bytes() -> None:
    built = build_envelope(
        kind=TaskKind.WEBHOOK_SEND, message_id=MID, payment_id=PID, attempt=2, event_id=EID
    )
    assert parse_work_envelope(built.to_bytes()) == built


@pytest.mark.case("MQ-04")
@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        (b"not json", QuarantineReason.INVALID_ENVELOPE),
        (b"[]", QuarantineReason.INVALID_ENVELOPE),
        (b'{"version": 1, "version": 1}', QuarantineReason.INVALID_ENVELOPE),
        (b"\xff\xfe", QuarantineReason.INVALID_ENVELOPE),
        (_raw(version=2), QuarantineReason.UNSUPPORTED_VERSION),
        (_raw(version=0), QuarantineReason.UNSUPPORTED_VERSION),
        (_raw(version="1"), QuarantineReason.INVALID_ENVELOPE),
        (_raw(version=True), QuarantineReason.INVALID_ENVELOPE),
        (_raw(version=1.5), QuarantineReason.INVALID_ENVELOPE),
        (_raw(version=...), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind="payment.dead"), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind="unknown"), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind=...), QuarantineReason.INVALID_ENVELOPE),
        # Unhashable or non-string kinds must not reach the dict lookup.
        (_raw(kind=[]), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind={}), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind={"payment.process": 1}), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind=["payment.process"]), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind=1), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind=True), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind=None), QuarantineReason.INVALID_ENVELOPE),
        (b'{"version":1,"kind":[]}', QuarantineReason.INVALID_ENVELOPE),
        (b'{"version":1,"kind":{}}', QuarantineReason.INVALID_ENVELOPE),
        (_raw(attempt=0), QuarantineReason.INVALID_ENVELOPE),
        (_raw(attempt=4), QuarantineReason.INVALID_ENVELOPE),
        (_raw(attempt="1"), QuarantineReason.INVALID_ENVELOPE),
        (_raw(attempt=True), QuarantineReason.INVALID_ENVELOPE),
        (_raw(attempt=1.0), QuarantineReason.INVALID_ENVELOPE),
        (_raw(message_id="not-a-uuid"), QuarantineReason.INVALID_ENVELOPE),
        (_raw(message_id=MID.upper()), QuarantineReason.INVALID_ENVELOPE),
        (_raw(payment_id="{" + PID + "}"), QuarantineReason.INVALID_ENVELOPE),
        (_raw(extra="field"), QuarantineReason.INVALID_ENVELOPE),
        (_raw(kind="webhook.send"), QuarantineReason.INVALID_ENVELOPE),
        (_raw(event_id=EID), QuarantineReason.INVALID_ENVELOPE),
        (b" " * (MAX_ENVELOPE_BYTES + 1), QuarantineReason.OVERSIZE),
        (_raw(pad="x" * MAX_ENVELOPE_BYTES), QuarantineReason.OVERSIZE),
    ],
)
def test_rejections(raw: bytes, reason: QuarantineReason) -> None:
    assert _rejected(raw) is reason


def test_dead_envelopes_are_built_and_validated() -> None:
    dead = build_envelope(
        kind=TaskKind.PAYMENT_DEAD,
        message_id=MID,
        payment_id=PID,
        attempt=3,
        reason="processing_exhausted",
        source_message_id=EID,
    )
    assert json.loads(dead.to_bytes())["reason"] == "processing_exhausted"
    wdead = build_envelope(
        kind=TaskKind.WEBHOOK_DEAD,
        message_id=MID,
        payment_id=PID,
        attempt=3,
        event_id=EID,
        reason="http_5xx",
        source_message_id=MID,
    )
    assert json.loads(wdead.to_bytes())["event_id"] == EID
    with pytest.raises(ValueError):
        build_envelope(
            kind=TaskKind.WEBHOOK_DEAD,
            message_id=MID,
            payment_id=PID,
            attempt=2,
            event_id=EID,
            reason="http_5xx",
            source_message_id=MID,
        )


@pytest.mark.case("MQ-04")
def test_invalid_message_envelope_carries_only_hash() -> None:
    raw = b'{"secret":"card 4111111111111111"}'
    envelope = InvalidMessageEnvelope(
        version=1, reason="invalid_envelope", body_sha256=body_sha256(raw)
    )
    encoded = envelope.to_bytes()
    assert b"4111" not in encoded
    assert b"secret" not in encoded
    assert json.loads(encoded) == {
        "version": 1,
        "reason": "invalid_envelope",
        "body_sha256": body_sha256(raw),
    }
    assert envelope.amqp_message_id == "sha256:" + body_sha256(raw)
    assert len(envelope.body_sha256) == 64


def test_envelope_of_exactly_the_size_limit_is_read() -> None:
    raw = _raw()
    padded = raw + b" " * (MAX_ENVELOPE_BYTES - len(raw))
    assert len(padded) == MAX_ENVELOPE_BYTES
    assert parse_work_envelope(padded) == parse_work_envelope(raw)


@pytest.mark.parametrize("reason", list(QuarantineReason))
def test_rejection_is_described_by_its_reason(reason: QuarantineReason) -> None:
    assert str(EnvelopeRejected(reason)) == reason.value


def test_integral_numbers_become_int_at_any_depth() -> None:
    value: JsonValue = {"a": [Decimal(1), [Decimal("2.5"), Decimal(3)]], "b": Decimal(4)}
    assert messages_module._plain(value) == {"a": [1, [Decimal("2.5"), 3]], "b": 4}
