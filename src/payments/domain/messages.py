"""AMQP message envelopes (spec §5.2, §6.1), kept in sync with ``contracts/messages``."""

from __future__ import annotations

import hashlib
from decimal import Decimal
from typing import Annotated, Any, Final, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError

from payments.domain import jsonparse
from payments.domain.canonical import canonical_bytes
from payments.domain.constants import (
    ENVELOPE_VERSION,
    MAX_ATTEMPTS,
    MAX_ENVELOPE_BYTES,
    QuarantineReason,
    TaskKind,
)
from payments.domain.errors import InvalidJson

UUID_PATTERN: Final = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
SHA256_PATTERN: Final = r"^[0-9a-f]{64}$"

type UuidStr = Annotated[str, StringConstraints(pattern=UUID_PATTERN)]
type Attempt = Annotated[int, Field(ge=1, le=MAX_ATTEMPTS)]

_DEAD_PAYMENT_REASONS = Literal["processing_exhausted"]
_DEAD_WEBHOOK_REASONS = Literal[
    "http_3xx",
    "http_4xx",
    "http_5xx",
    "timeout",
    "network_error",
    "destination_forbidden",
    "protocol_error",
]


class _Envelope(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)

    version: Literal[1]
    message_id: UuidStr
    payment_id: UuidStr

    def to_bytes(self) -> bytes:
        return canonical_bytes(self.model_dump(mode="json"))


class PaymentProcessEnvelope(_Envelope):
    kind: Literal["payment.process"]
    attempt: Attempt


class WebhookSendEnvelope(_Envelope):
    kind: Literal["webhook.send"]
    attempt: Attempt
    event_id: UuidStr


class PaymentDeadEnvelope(_Envelope):
    kind: Literal["payment.dead"]
    attempt: Literal[3]
    reason: _DEAD_PAYMENT_REASONS
    source_message_id: UuidStr


class WebhookDeadEnvelope(_Envelope):
    kind: Literal["webhook.dead"]
    attempt: Literal[3]
    event_id: UuidStr
    reason: _DEAD_WEBHOOK_REASONS
    source_message_id: UuidStr


class InvalidMessageEnvelope(BaseModel):
    """Quarantine diagnostics: never contains the original bytes or headers."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)

    version: Literal[1]
    reason: Literal[
        "invalid_envelope",
        "unsupported_version",
        "unknown_message",
        "inconsistent_state",
        "oversize",
        "handler_error",
    ]
    body_sha256: Annotated[str, StringConstraints(pattern=SHA256_PATTERN)]
    source_message_id: UuidStr | None = None

    def to_bytes(self) -> bytes:
        return canonical_bytes(self.model_dump(mode="json", exclude_none=True))

    @property
    def amqp_message_id(self) -> str:
        return "sha256:" + self.body_sha256


type WorkEnvelope = PaymentProcessEnvelope | WebhookSendEnvelope
type AnyEnvelope = WorkEnvelope | PaymentDeadEnvelope | WebhookDeadEnvelope

_WORK_MODELS: Final[dict[str, type[PaymentProcessEnvelope] | type[WebhookSendEnvelope]]] = {
    TaskKind.PAYMENT_PROCESS.value: PaymentProcessEnvelope,
    TaskKind.WEBHOOK_SEND.value: WebhookSendEnvelope,
}
_ALL_MODELS: Final[dict[str, type[_Envelope]]] = {
    **_WORK_MODELS,
    TaskKind.PAYMENT_DEAD.value: PaymentDeadEnvelope,
    TaskKind.WEBHOOK_DEAD.value: WebhookDeadEnvelope,
}


class EnvelopeRejected(Exception):
    """The message cannot be trusted; it goes to quarantine with ``reason``."""

    def __init__(self, reason: QuarantineReason) -> None:
        super().__init__(reason.value)
        self.reason = reason


def body_sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _plain(value: jsonparse.JsonValue) -> Any:
    """Integral decimals become ``int`` so strict models accept them; nothing else changes."""
    if isinstance(value, dict):
        return {key: _plain(child) for key, child in value.items()}
    if isinstance(value, list):
        return [_plain(child) for child in value]
    if isinstance(value, Decimal) and value == value.to_integral_value() and "." not in str(value):
        return int(value)
    return value


def parse_work_envelope(raw: bytes) -> WorkEnvelope:
    """Validate a message from ``payments.new``: size, JSON, version, schema."""
    if len(raw) > MAX_ENVELOPE_BYTES:
        raise EnvelopeRejected(QuarantineReason.OVERSIZE)
    try:
        data = _plain(jsonparse.loads(raw))
    except InvalidJson:
        raise EnvelopeRejected(QuarantineReason.INVALID_ENVELOPE) from None
    if not isinstance(data, dict):
        raise EnvelopeRejected(QuarantineReason.INVALID_ENVELOPE)
    version = data.get("version")
    if type(version) is not int:
        raise EnvelopeRejected(QuarantineReason.INVALID_ENVELOPE)
    if version != ENVELOPE_VERSION:
        raise EnvelopeRejected(QuarantineReason.UNSUPPORTED_VERSION)
    kind = data.get("kind")
    # A list or an object is unhashable: check the type before the lookup, not after.
    model = _WORK_MODELS.get(kind) if isinstance(kind, str) else None
    if model is None:
        raise EnvelopeRejected(QuarantineReason.INVALID_ENVELOPE)
    try:
        return model.model_validate(data)
    except ValidationError:
        raise EnvelopeRejected(QuarantineReason.INVALID_ENVELOPE) from None


def build_envelope(
    *,
    kind: TaskKind,
    message_id: str,
    payment_id: str,
    attempt: int,
    event_id: str | None = None,
    reason: str | None = None,
    source_message_id: str | None = None,
) -> AnyEnvelope:
    """Construct and validate the immutable payload stored in ``outbox.payload``."""
    fields: dict[str, Any] = {
        "version": ENVELOPE_VERSION,
        "message_id": message_id,
        "payment_id": payment_id,
        "kind": kind.value,
        "attempt": attempt,
    }
    if event_id is not None:
        fields["event_id"] = event_id
    if reason is not None:
        fields["reason"] = reason
    if source_message_id is not None:
        fields["source_message_id"] = source_message_id
    model = _ALL_MODELS[kind.value]
    return model.model_validate(fields)  # type: ignore[return-value]
