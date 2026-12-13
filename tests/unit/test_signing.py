from __future__ import annotations

import hashlib
import hmac
import json
from datetime import UTC, datetime
from uuid import UUID

import pytest

from payments.adapters.signing import (
    PaymentEvent,
    decode_secret,
    event_body,
    sign,
    verify,
    webhook_headers,
)
from payments.domain.constants import FailureCode, PaymentStatus
from tests.vectors import APPENDIX_B

pytestmark = pytest.mark.unit

B2 = APPENDIX_B["b2"]
SECRET = decode_secret(B2["secret"])
BODY = B2["body"].encode("utf-8")
TS = B2["timestamp"]


def _event(status: PaymentStatus, failure: FailureCode | None) -> PaymentEvent:
    data = B2["event"]
    return PaymentEvent(
        event_id=UUID(data["event_id"]),
        payment_id=UUID(data["payment_id"]),
        amount=data["amount"],
        currency=data["currency"],
        status=status,
        failure_code=failure,
        processed_at=datetime(2026, 12, 11, 12, 0, 3, 200000, tzinfo=UTC),
    )


@pytest.mark.case("WH-02")
def test_appendix_b2_vector_byte_for_byte() -> None:
    body = event_body(_event(PaymentStatus.SUCCEEDED, None))
    assert body == BODY
    assert len(body) == B2["body_length"]
    assert hashlib.sha256(body).hexdigest() == B2["body_sha256"]
    assert sign(SECRET, TS, body) == B2["signature"]
    assert not body.endswith(b"\n")
    assert not body.startswith(b"\xef\xbb\xbf")


@pytest.mark.case("WH-01")
@pytest.mark.parametrize(
    ("status", "failure", "event_type"),
    [
        (PaymentStatus.SUCCEEDED, None, "payment.succeeded"),
        (PaymentStatus.FAILED, FailureCode.DECLINED, "payment.failed"),
        (PaymentStatus.FAILED, FailureCode.PROCESSING_EXHAUSTED, "payment.failed"),
    ],
)
def test_event_bodies_contain_only_contract_fields(
    status: PaymentStatus, failure: FailureCode | None, event_type: str
) -> None:
    body = json.loads(event_body(_event(status, failure)))
    assert set(body) == {"event_id", "event_type", "api_version", "created_at", "data"}
    assert set(body["data"]) == {
        "payment_id",
        "amount",
        "currency",
        "status",
        "failure_code",
        "processed_at",
    }
    assert body["event_type"] == event_type
    assert body["data"]["failure_code"] == (failure.value if failure else None)
    assert body["created_at"] == body["data"]["processed_at"]
    raw = event_body(_event(status, failure)).decode()
    for forbidden in ("description", "metadata", "webhook_url", "api_key", "idempotency"):
        assert forbidden not in raw


def test_pending_payment_has_no_event() -> None:
    with pytest.raises(ValueError, match=r"^event requires a final outcome$"):
        event_body(_event(PaymentStatus.PENDING, None))


@pytest.mark.case("WH-03")
def test_signature_verifies() -> None:
    assert verify(
        SECRET, timestamp_header=str(TS), body=BODY, signature_header=B2["signature"], now=TS
    )


@pytest.mark.case("WH-03")
@pytest.mark.parametrize("index", [0, 100, 328])
def test_any_changed_body_byte_breaks_signature(index: int) -> None:
    tampered = bytearray(BODY)
    tampered[index] ^= 0x01
    assert not verify(
        SECRET,
        timestamp_header=str(TS),
        body=bytes(tampered),
        signature_header=B2["signature"],
        now=TS,
    )


@pytest.mark.case("WH-03")
def test_changed_timestamp_or_key_breaks_signature() -> None:
    assert not verify(
        SECRET, timestamp_header=str(TS + 1), body=BODY, signature_header=B2["signature"], now=TS
    )
    other_key = bytes(32)
    assert not verify(
        other_key, timestamp_header=str(TS), body=BODY, signature_header=B2["signature"], now=TS
    )
    flipped = B2["signature"][:-1] + ("0" if B2["signature"][-1] != "0" else "1")
    assert not verify(SECRET, timestamp_header=str(TS), body=BODY, signature_header=flipped, now=TS)


@pytest.mark.case("WH-03")
@pytest.mark.parametrize(
    ("ts", "sig"),
    [
        ("", "v1=" + "0" * 64),
        ("-1", "v1=" + "0" * 64),
        ("1.5", "v1=" + "0" * 64),
        (" 1796990403", "v1=" + "0" * 64),
        ("1796990403", "v2=" + "0" * 64),
        ("1796990403", "V1=" + "0" * 64),
        ("1796990403", "v1=" + "A" * 64),
        ("1796990403", "v1=abc"),
        ("1796990403", ""),
    ],
)
def test_malformed_headers_are_rejected(ts: str, sig: str) -> None:
    assert not verify(SECRET, timestamp_header=ts, body=BODY, signature_header=sig, now=TS)


@pytest.mark.case("WH-04")
@pytest.mark.parametrize(
    ("skew", "accepted"),
    [(0, True), (300, True), (-300, True), (301, False), (-301, False), (10**6, False)],
)
def test_timestamp_window_is_inclusive(skew: int, accepted: bool) -> None:
    signature = sign(SECRET, TS, BODY)
    assert (
        verify(
            SECRET, timestamp_header=str(TS), body=BODY, signature_header=signature, now=TS + skew
        )
        is accepted
    )


@pytest.mark.parametrize("text", ["", "0f1e", "zz" * 32, B2["secret"] + "00", " " + B2["secret"]])
def test_secret_must_be_64_hex(text: str) -> None:
    with pytest.raises(ValueError, match=r"^webhook secret must be 64 hex characters$"):
        decode_secret(text)


@pytest.mark.case("SEC-09")
def test_secret_trailing_newline_is_trimmed() -> None:
    assert decode_secret(B2["secret"] + "\n") == SECRET
    assert len(SECRET) == 32


def test_negative_timestamp_cannot_be_signed() -> None:
    with pytest.raises(ValueError, match=r"^timestamp must be non-negative$"):
        sign(SECRET, -1, BODY)


def test_epoch_itself_can_be_signed() -> None:
    expected = hmac.new(SECRET, b"0." + BODY, hashlib.sha256).hexdigest()
    assert sign(SECRET, 0, BODY) == "v1=" + expected


@pytest.mark.case("WH-01")
def test_headers_never_carry_client_secrets() -> None:
    headers = webhook_headers(
        event_id=UUID(B2["event"]["event_id"]), attempt=2, timestamp=TS, signature=B2["signature"]
    )
    assert headers == {
        "Content-Type": "application/json",
        "X-Webhook-Id": B2["event"]["event_id"],
        "X-Webhook-Timestamp": str(TS),
        "X-Webhook-Attempt": "2",
        "X-Webhook-Signature": B2["signature"],
    }
