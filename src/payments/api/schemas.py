"""Request validation and response models.

Input is validated by hand from the strict parser's output, so nothing is coerced and no
client value ever appears in an error. Pydantic models describe the responses and feed the
OpenAPI document.
"""

from __future__ import annotations

from typing import Annotated, Any, Final, Literal, cast

from pydantic import BaseModel, ConfigDict, Field

from payments.api.errors import FieldError, ProblemError
from payments.application.create_payment import PaymentInput
from payments.application.ports import PaymentRecord
from payments.domain.canonical import normalize_metadata
from payments.domain.constants import (
    MAX_DESCRIPTION_CODE_POINTS,
    MAX_WEBHOOK_URL_LENGTH,
    Currency,
    WebhookStatus,
)
from payments.domain.errors import ValidationFailed
from payments.domain.jsonparse import JsonValue
from payments.domain.money import format_amount, parse_amount
from payments.domain.timefmt import format_optional, format_timestamp

_FIELDS: Final = ("amount", "currency", "description", "metadata", "webhook_url")
_REQUIRED: Final = ("amount", "currency", "webhook_url")
_CURRENCIES: Final = frozenset(c.value for c in Currency)


def _validation(errors: list[FieldError]) -> ProblemError:
    return ProblemError(422, "validation_error", errors=errors)


def parse_payment_input(data: JsonValue) -> PaymentInput:
    """Validate all fields, collecting every error. Raises 422 ``validation_error``."""
    if not isinstance(data, dict):
        raise _validation([FieldError("body", "must_be_object")])
    errors: list[FieldError] = []
    if any(key not in _FIELDS for key in data):
        errors.append(FieldError("body", "unknown_field"))
    errors.extend(FieldError(name, "required") for name in _REQUIRED if name not in data)
    errors.extend(
        FieldError(name, "null_not_allowed")
        for name in _FIELDS
        if name in data and data[name] is None
    )
    failed = {e.field for e in errors}

    amount = None
    if "amount" not in failed:
        try:
            amount = parse_amount(data["amount"])
        except ValidationFailed as exc:
            errors.append(FieldError("amount", exc.reason))

    currency = data.get("currency")
    if "currency" not in failed and (not isinstance(currency, str) or currency not in _CURRENCIES):
        errors.append(FieldError("currency", "unsupported_currency"))

    description = data.get("description", "")
    if "description" not in failed:
        if not isinstance(description, str):
            errors.append(FieldError("description", "invalid_type"))
        elif len(description) > MAX_DESCRIPTION_CODE_POINTS:
            errors.append(FieldError("description", "too_long"))

    metadata: dict[str, Any] = {}
    if "metadata" not in failed:
        try:
            metadata = normalize_metadata(data.get("metadata", {}))
        except ValidationFailed as exc:
            errors.append(FieldError("metadata", exc.reason))

    url = data.get("webhook_url")
    if "webhook_url" not in failed:
        if not isinstance(url, str):
            errors.append(FieldError("webhook_url", "invalid_type"))
        elif not url or len(url) > MAX_WEBHOOK_URL_LENGTH:
            errors.append(FieldError("webhook_url", "invalid_length"))

    if errors or amount is None:
        raise _validation(errors)
    return PaymentInput(
        amount, cast("str", currency), cast("str", description), metadata, cast("str", url)
    )


# --- response models (also the OpenAPI source) ----------------------------------------------

type Uuid = Annotated[str, Field(json_schema_extra={"format": "uuid"})]
type Timestamp = Annotated[
    str,
    Field(
        pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$",
        json_schema_extra={"format": "date-time", "examples": ["2026-12-11T12:00:00.000000Z"]},
    ),
]
type PaymentStatusLiteral = Literal["pending", "succeeded", "failed"]
type Amount = Annotated[
    str,
    Field(pattern=r"^(0|[1-9][0-9]{0,11})\.[0-9]{2}$", json_schema_extra={"examples": ["1500.00"]}),
]


def _no_default(schema: dict[str, Any]) -> None:
    # "absent" rather than "null by default": the key is omitted when there is nothing to say.
    schema.pop("default", None)


class _Out(BaseModel):
    model_config = ConfigDict(extra="forbid")


class PaymentAccepted(_Out):
    payment_id: Uuid
    status: PaymentStatusLiteral
    created_at: Timestamp


class WebhookState(_Out):
    event_id: Uuid | None
    status: Literal["not_ready", "scheduled", "retry", "delivered", "dead_letter"]
    attempts: int = Field(ge=0, le=3)
    next_attempt_at: Timestamp | None
    delivered_at: Timestamp | None


class Payment(_Out):
    payment_id: Uuid
    amount: Amount
    currency: Literal["RUB", "USD", "EUR"]
    description: str = Field(max_length=MAX_DESCRIPTION_CODE_POINTS)
    metadata: dict[str, Any]
    webhook_url: str = Field(max_length=MAX_WEBHOOK_URL_LENGTH)
    status: PaymentStatusLiteral
    failure_code: Literal["declined", "processing_exhausted"] | None
    created_at: Timestamp
    processed_at: Timestamp | None
    webhook: WebhookState


class Health(_Out):
    status: Literal["ok"]


class ProblemFieldError(_Out):
    field: str
    reason: str


class Problem(_Out):
    type: str = Field(pattern=r"^urn:payments:error:[a-z_]+$")
    title: str
    status: int = Field(ge=400, le=599)
    code: str
    request_id: Uuid
    errors: list[ProblemFieldError] | None = Field(default=None, json_schema_extra=_no_default)


def payment_view(record: PaymentRecord) -> Payment:
    return Payment(
        payment_id=str(record.payment_id),
        amount=format_amount(record.amount),
        currency=record.currency,  # type: ignore[arg-type]
        description=record.description,
        metadata=record.metadata,
        webhook_url=record.webhook_url,
        status=record.status.value,
        failure_code=None if record.failure_code is None else record.failure_code.value,
        created_at=format_timestamp(record.created_at),
        processed_at=format_optional(record.processed_at),
        webhook=WebhookState(
            event_id=None if record.event_id is None else str(record.event_id),
            status=WebhookStatus(record.webhook_status).value,
            attempts=record.webhook_attempts,
            next_attempt_at=format_optional(record.next_attempt_at),
            delivered_at=format_optional(record.delivered_at),
        ),
    )
