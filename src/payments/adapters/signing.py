"""Webhook event serialization and HMAC-SHA256 signatures (spec §7.1, Appendix B.2)."""

from __future__ import annotations

import hashlib
import hmac
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Final
from uuid import UUID

from payments.domain.canonical import canonical_bytes
from payments.domain.constants import (
    WEBHOOK_API_VERSION,
    WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS,
    FailureCode,
    PaymentStatus,
)
from payments.domain.timefmt import format_timestamp

SIGNATURE_PREFIX: Final = "v1="
_SECRET_RE: Final = re.compile(r"[0-9a-fA-F]{64}")
_TIMESTAMP_RE: Final = re.compile(r"[0-9]{1,12}")
_SIGNATURE_RE: Final = re.compile(r"v1=[0-9a-f]{64}")


def decode_secret(text: str) -> bytes:
    """64 hex characters → 32 key bytes. Trailing whitespace (a stray newline) is ignored."""
    stripped = text.rstrip()
    if _SECRET_RE.fullmatch(stripped) is None:
        raise ValueError("webhook secret must be 64 hex characters")
    return bytes.fromhex(stripped)


@dataclass(frozen=True, slots=True)
class PaymentEvent:
    """Immutable facts the event is built from; all of them come from the database."""

    event_id: UUID
    payment_id: UUID
    amount: str
    currency: str
    status: PaymentStatus
    failure_code: FailureCode | None
    processed_at: datetime


def event_body(event: PaymentEvent) -> bytes:
    """Canonical (RFC 8785) UTF-8 body. Identical for every retry of the same event.

    Description, metadata and the destination URL are deliberately not part of the event.
    """
    if event.status is PaymentStatus.PENDING:
        raise ValueError("event requires a final outcome")
    processed_at = format_timestamp(event.processed_at)
    return canonical_bytes(
        {
            "event_id": str(event.event_id),
            "event_type": f"payment.{event.status.value}",
            "api_version": WEBHOOK_API_VERSION,
            "created_at": processed_at,
            "data": {
                "payment_id": str(event.payment_id),
                "amount": event.amount,
                "currency": event.currency,
                "status": event.status.value,
                "failure_code": None if event.failure_code is None else event.failure_code.value,
                "processed_at": processed_at,
            },
        }
    )


def sign(secret: bytes, timestamp: int, body: bytes) -> str:
    """``"v1=" + hex(HMAC_SHA256(secret, ascii(timestamp) + b"." + body))``."""
    if timestamp < 0:
        raise ValueError("timestamp must be non-negative")
    signed = str(timestamp).encode("ascii") + b"." + body
    return SIGNATURE_PREFIX + hmac.new(secret, signed, hashlib.sha256).hexdigest()


def verify(
    secret: bytes,
    *,
    timestamp_header: str,
    body: bytes,
    signature_header: str,
    now: int,
    tolerance: int = WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS,
) -> bool:
    """Receiver-side check: time window ±tolerance inclusive, constant-time comparison."""
    if _TIMESTAMP_RE.fullmatch(timestamp_header) is None:
        return False
    if _SIGNATURE_RE.fullmatch(signature_header) is None:
        return False
    timestamp = int(timestamp_header)
    if abs(now - timestamp) > tolerance:
        return False
    expected = sign(secret, timestamp, body)
    return hmac.compare_digest(expected.encode("ascii"), signature_header.encode("ascii"))


def webhook_headers(
    *, event_id: UUID, attempt: int, timestamp: int, signature: str
) -> dict[str, str]:
    """Exactly the documented headers; never the API key or the idempotency key."""
    return {
        "Content-Type": "application/json",
        "X-Webhook-Id": str(event_id),
        "X-Webhook-Timestamp": str(timestamp),
        "X-Webhook-Attempt": str(attempt),
        "X-Webhook-Signature": signature,
    }
