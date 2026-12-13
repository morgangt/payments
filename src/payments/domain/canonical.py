"""RFC 8785 canonicalization of ``metadata`` and of the idempotency fingerprint.

``metadata`` follows the I-JSON profile: integers only in ±(2^53 − 1), fractional numbers
must be finite and survive the round trip through the canonical serialization. The database
stores the canonical form (spec §3.2), so ``1.0`` is returned as ``1``.
"""

from __future__ import annotations

import hashlib
import json
import math
from decimal import Decimal
from typing import Any, Final

import rfc8785

from payments.domain.constants import MAX_METADATA_BYTES, MAX_METADATA_DEPTH, SAFE_INTEGER_MAX
from payments.domain.errors import ValidationFailed
from payments.domain.jsonparse import BadNumber, JsonValue

type CanonicalValue = (
    dict[str, CanonicalValue] | list[CanonicalValue] | str | int | float | bool | None
)

_FIELD: Final = "metadata"


def _number(value: Decimal) -> int | float:
    if value == value.to_integral_value():
        integer = int(value)
        if abs(integer) > SAFE_INTEGER_MAX:
            raise ValidationFailed(_FIELD, "number_out_of_range")
        return integer
    as_float = float(value)
    if not math.isfinite(as_float) or Decimal(repr(as_float)) != value:
        raise ValidationFailed(_FIELD, "number_not_representable")
    return as_float


def _to_ijson(value: JsonValue, depth: int) -> CanonicalValue:
    if isinstance(value, dict):
        if depth >= MAX_METADATA_DEPTH:
            raise ValidationFailed(_FIELD, "too_deep")
        return {key: _to_ijson(child, depth + 1) for key, child in value.items()}
    if isinstance(value, list):
        if depth >= MAX_METADATA_DEPTH:
            raise ValidationFailed(_FIELD, "too_deep")
        return [_to_ijson(child, depth + 1) for child in value]
    if isinstance(value, BadNumber):
        raise ValidationFailed(_FIELD, "number_out_of_range")
    if isinstance(value, Decimal):
        return _number(value)
    return value


def canonical_bytes(value: CanonicalValue | dict[str, Any]) -> bytes:
    """RFC 8785 serialization, UTF-8, no trailing newline."""
    return rfc8785.dumps(value)


def normalize_metadata(value: JsonValue) -> dict[str, CanonicalValue]:
    """Validate ``metadata`` and return the parsed canonical form that is stored.

    The root must be an object; it counts as the first of at most five container levels.
    The canonical serialization must not exceed 4096 bytes.
    """
    if not isinstance(value, dict):
        raise ValidationFailed(_FIELD, "must_be_object")
    converted = _to_ijson(value, depth=0)
    encoded = canonical_bytes(converted)
    if len(encoded) > MAX_METADATA_BYTES:
        raise ValidationFailed(_FIELD, "too_large")
    result: dict[str, CanonicalValue] = json.loads(encoded)
    return result


def request_fingerprint(
    *,
    amount: str,
    currency: str,
    description: str,
    metadata: dict[str, CanonicalValue],
    webhook_url: str,
) -> bytes:
    """Canonical JSON of the five business fields (spec §3.3, Appendix B.1)."""
    return canonical_bytes(
        {
            "amount": amount,
            "currency": currency,
            "description": description,
            "metadata": metadata,
            "webhook_url": webhook_url,
        }
    )


def request_hash(**fields: Any) -> bytes:
    """SHA-256 of :func:`request_fingerprint`; 32 raw bytes as stored in ``request_hash``."""
    return hashlib.sha256(request_fingerprint(**fields)).digest()
