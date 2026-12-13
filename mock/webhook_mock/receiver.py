"""Receiver-side checks of the webhook contract (spec §7.1) as a pure function.

No I/O, no clock and no storage here: the caller passes the raw header pairs, the raw body,
the decoded secret and the current Unix time. The order of the checks is deliberate: the
body is parsed only after the signature over its raw bytes has been verified.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Final
from uuid import UUID

from payments.adapters.signing import verify
from payments.domain.constants import (
    MAX_ATTEMPTS,
    WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS,
    PaymentStatus,
)
from payments.domain.errors import InvalidJson
from payments.domain.jsonparse import loads

HEADER_ID: Final = "x-webhook-id"
HEADER_TIMESTAMP: Final = "x-webhook-timestamp"
HEADER_ATTEMPT: Final = "x-webhook-attempt"
HEADER_SIGNATURE: Final = "x-webhook-signature"
REQUIRED_HEADERS: Final = (HEADER_ID, HEADER_TIMESTAMP, HEADER_ATTEMPT, HEADER_SIGNATURE)

_JSON_PARAMETERS: Final = frozenset({"", "charset=utf-8"})
_TIMESTAMP_RE: Final = re.compile(r"[0-9]{1,12}")
_ATTEMPT_RE: Final = re.compile(r"[1-9][0-9]{0,2}")
_EVENT_TYPES: Final = {
    "payment.succeeded": PaymentStatus.SUCCEEDED.value,
    "payment.failed": PaymentStatus.FAILED.value,
}


class Reason(StrEnum):
    """Safe reason codes of a rejected call. They are logged and counted, never echoed data."""

    UNSUPPORTED_MEDIA_TYPE = "unsupported_media_type"
    BODY_TOO_LARGE = "body_too_large"
    MISSING_HEADER = "missing_header"
    DUPLICATE_HEADER = "duplicate_header"
    INVALID_HEADER = "invalid_header"
    STALE_TIMESTAMP = "stale_timestamp"
    BAD_SIGNATURE = "bad_signature"
    MALFORMED_BODY = "malformed_body"
    ID_MISMATCH = "id_mismatch"
    EVENT_CONFLICT = "event_conflict"


_STATUS: Final = {
    Reason.UNSUPPORTED_MEDIA_TYPE: 415,
    Reason.BODY_TOO_LARGE: 413,
    Reason.MISSING_HEADER: 400,
    Reason.DUPLICATE_HEADER: 400,
    Reason.INVALID_HEADER: 400,
    Reason.STALE_TIMESTAMP: 401,
    Reason.BAD_SIGNATURE: 401,
    Reason.MALFORMED_BODY: 400,
    Reason.ID_MISMATCH: 400,
    Reason.EVENT_CONFLICT: 409,
}


class Rejected(Exception):
    """The call does not satisfy §7.1; ``reason`` is a fixed code, safe to log and return."""

    def __init__(self, reason: Reason) -> None:
        super().__init__(reason.value)
        self.reason = reason

    @property
    def status_code(self) -> int:
        return _STATUS[self.reason]


@dataclass(frozen=True, slots=True)
class Delivery:
    """An authentic call: signature, time window and ID equality have been verified."""

    event_id: str
    payment_id: str
    event_type: str
    status: str
    attempt: int
    body_sha256: str


def is_canonical_uuid(value: str) -> bool:
    """Lowercase hyphenated form only, exactly as the sender writes it."""
    try:
        return str(UUID(value)) == value
    except ValueError:
        return False


def _single(headers: Sequence[tuple[str, str]], name: str) -> str:
    values = [value for key, value in headers if key.lower() == name]
    if not values:
        raise Rejected(Reason.MISSING_HEADER)
    if len(values) > 1:
        raise Rejected(Reason.DUPLICATE_HEADER)
    return values[0]


def _check_content_type(headers: Sequence[tuple[str, str]]) -> None:
    values = [value for key, value in headers if key.lower() == "content-type"]
    if len(values) != 1:
        raise Rejected(Reason.UNSUPPORTED_MEDIA_TYPE)
    media_type, _, parameters = values[0].partition(";")
    if media_type.strip().lower() != "application/json":
        raise Rejected(Reason.UNSUPPORTED_MEDIA_TYPE)
    if parameters.replace(" ", "").lower() not in _JSON_PARAMETERS:
        raise Rejected(Reason.UNSUPPORTED_MEDIA_TYPE)


def _check_window(timestamp: str, now: int, tolerance: int) -> None:
    if _TIMESTAMP_RE.fullmatch(timestamp) is None or abs(now - int(timestamp)) > tolerance:
        raise Rejected(Reason.STALE_TIMESTAMP)


def _parse_attempt(value: str) -> int:
    if _ATTEMPT_RE.fullmatch(value) is None or int(value) > MAX_ATTEMPTS:
        raise Rejected(Reason.INVALID_HEADER)
    return int(value)


def _parse_body(body: bytes, header_id: str) -> tuple[str, str, str]:
    """``(payment_id, event_type, status)``; the event ID must equal the header (WH-05)."""
    try:
        document = loads(body)
    except InvalidJson:
        raise Rejected(Reason.MALFORMED_BODY) from None
    if not isinstance(document, dict) or not isinstance(document.get("event_id"), str):
        raise Rejected(Reason.MALFORMED_BODY)
    if document["event_id"] != header_id:
        raise Rejected(Reason.ID_MISMATCH)
    event_type = document.get("event_type")
    data = document.get("data")
    if not isinstance(event_type, str) or event_type not in _EVENT_TYPES:
        raise Rejected(Reason.MALFORMED_BODY)
    if not isinstance(data, dict):
        raise Rejected(Reason.MALFORMED_BODY)
    payment_id = data.get("payment_id")
    status = data.get("status")
    if not isinstance(payment_id, str) or not is_canonical_uuid(payment_id):
        raise Rejected(Reason.MALFORMED_BODY)
    if status != _EVENT_TYPES[event_type]:
        raise Rejected(Reason.MALFORMED_BODY)
    return payment_id, event_type, _EVENT_TYPES[event_type]


def check_delivery(
    headers: Sequence[tuple[str, str]],
    body: bytes,
    *,
    secret: bytes,
    now: int,
    tolerance: int = WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS,
) -> Delivery:
    """Apply every §7.1 receiver check in order; raise :class:`Rejected` on the first failure.

    1. ``Content-Type: application/json`` (an explicit ``charset=utf-8`` is tolerated);
    2. each ``X-Webhook-*`` header present exactly once;
    3. ``X-Webhook-Id`` is a canonical UUID, ``X-Webhook-Attempt`` is 1…3;
    4. timestamp within ±``tolerance`` seconds, inclusive (WH-04);
    5. HMAC over the raw bytes, compared in constant time (Appendix B.2);
    6. only then the body is parsed: ``event_id`` must equal ``X-Webhook-Id`` (WH-05).
    """
    _check_content_type(headers)
    event_id, timestamp, attempt, signature = (_single(headers, name) for name in REQUIRED_HEADERS)
    if not is_canonical_uuid(event_id):
        raise Rejected(Reason.INVALID_HEADER)
    attempt_number = _parse_attempt(attempt)
    _check_window(timestamp, now, tolerance)
    if not verify(
        secret,
        timestamp_header=timestamp,
        body=body,
        signature_header=signature,
        now=now,
        tolerance=tolerance,
    ):
        raise Rejected(Reason.BAD_SIGNATURE)
    payment_id, event_type, status = _parse_body(body, event_id)
    return Delivery(
        event_id=event_id,
        payment_id=payment_id,
        event_type=event_type,
        status=status,
        attempt=attempt_number,
        body_sha256=hashlib.sha256(body).hexdigest(),
    )
