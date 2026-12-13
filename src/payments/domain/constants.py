"""Domain constants.

These are *not* runtime settings: they are part of the business contract and can only be
replaced through explicit dependency injection in tests (spec §8.2).
"""

from __future__ import annotations

import re
from decimal import Decimal
from enum import StrEnum
from typing import Final


class AppEnv(StrEnum):
    LOCAL = "local"
    TEST = "test"
    PRODUCTION = "production"


class GatewayFailureMode(StrEnum):
    """What the negative 10% outcome of the emulator means (spec §6.2)."""

    DECLINED = "declined"
    TRANSIENT = "transient"


class WebhookUrlPolicy(StrEnum):
    ANY_PUBLIC = "any_public"
    ALLOWLIST = "allowlist"


class PaymentStatus(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class FailureCode(StrEnum):
    DECLINED = "declined"
    PROCESSING_EXHAUSTED = "processing_exhausted"


class WebhookStatus(StrEnum):
    NOT_READY = "not_ready"
    SCHEDULED = "scheduled"
    RETRY = "retry"
    DELIVERED = "delivered"
    DEAD_LETTER = "dead_letter"


class TaskKind(StrEnum):
    PAYMENT_PROCESS = "payment.process"
    WEBHOOK_SEND = "webhook.send"
    PAYMENT_DEAD = "payment.dead"
    WEBHOOK_DEAD = "webhook.dead"


class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class DeliveryError(StrEnum):
    """Safe, enumerable reasons of a failed webhook attempt (spec §7.2)."""

    HTTP_3XX = "http_3xx"
    HTTP_4XX = "http_4xx"
    HTTP_5XX = "http_5xx"
    TIMEOUT = "timeout"
    NETWORK_ERROR = "network_error"
    DESTINATION_FORBIDDEN = "destination_forbidden"
    PROTOCOL_ERROR = "protocol_error"


class QuarantineReason(StrEnum):
    INVALID_ENVELOPE = "invalid_envelope"
    UNSUPPORTED_VERSION = "unsupported_version"
    UNKNOWN_MESSAGE = "unknown_message"
    INCONSISTENT_STATE = "inconsistent_state"
    OVERSIZE = "oversize"
    HANDLER_ERROR = "handler_error"


# --- attempts and retry -------------------------------------------------------------------
MAX_ATTEMPTS: Final = 3
RETRY_BASE_SECONDS: Final = 2
PREFETCH: Final = 1
QUARANTINE_THRESHOLD: Final = 5
GATEWAY_FAILURE_MODE: Final = GatewayFailureMode.DECLINED
GATEWAY_DECLINE_DRAW_RANGE: Final = 10
GATEWAY_MIN_DELAY_SECONDS: Final = 2.0
GATEWAY_MAX_DELAY_SECONDS: Final = 5.0

# publisher transport backoff: min(60, 2^min(n-1, 6)) + jitter[0, 250ms]
PUBLISH_BACKOFF_CAP_SECONDS: Final = 60
PUBLISH_BACKOFF_MAX_EXPONENT: Final = 6
PUBLISH_BACKOFF_JITTER_MS: Final = 250
PUBLISH_DELAY_WARNING_SECONDS: Final = 60

# --- HTTP input limits --------------------------------------------------------------------
MAX_BODY_BYTES: Final = 16_384
AMOUNT_MIN: Final = Decimal("0.01")
AMOUNT_MAX: Final = Decimal("999999999999.99")
MAX_DESCRIPTION_CODE_POINTS: Final = 500
MAX_METADATA_BYTES: Final = 4096
MAX_METADATA_DEPTH: Final = 5
MAX_WEBHOOK_URL_LENGTH: Final = 2048
MAX_JSON_NESTING: Final = 32
MAX_NUMBER_MANTISSA_DIGITS: Final = 20
MAX_NUMBER_EXPONENT: Final = 6
SAFE_INTEGER_MAX: Final = 2**53 - 1
IDEMPOTENCY_KEY_PATTERN: Final = re.compile(r"[A-Za-z0-9._:-]{1,128}")

# --- messages -----------------------------------------------------------------------------
ENVELOPE_VERSION: Final = 1
MAX_ENVELOPE_BYTES: Final = 4096

# --- webhook ------------------------------------------------------------------------------
WEBHOOK_API_VERSION: Final = "v1"
WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS: Final = 300
MOCK_WEBHOOK_URL: Final = "http://webhook-mock:8080/hooks/payments"


def url_policy_for(app_env: AppEnv) -> WebhookUrlPolicy:
    """``any_public`` for the demo/test environments, ``allowlist`` for production."""
    if app_env is AppEnv.PRODUCTION:
        return WebhookUrlPolicy.ALLOWLIST
    return WebhookUrlPolicy.ANY_PUBLIC
