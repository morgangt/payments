"""Appendix D row by row: writes that break exactly one CHECK (test plan DB-04).

Every case is a minimal pair: a valid row (or a valid transition of a committed row) plus the
few changes that break the named constraint and nothing else. The integration test proves the
"nothing else" part by repeating the write with that one constraint dropped. Each case names
the role that performs such a write in the running system: the API inserts a pending payment
and its first ``payment.process`` task (T1), the worker moves payments through T2/T3 and
writes the other tasks and the publisher's lease fields.

Values are SQL text literals, cast by the database with the column's input function, so a bad
value fails exactly as it would arrive from any client. ``tests/unit/test_check_cases.py``
holds the list against the spec, ``test_db_checks.py`` against the live catalog.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Final
from uuid import uuid7

from tests.integration.pg import API_ROLE, WORKER_ROLE


class Op(StrEnum):
    INSERT = "insert"
    UPDATE = "update"


class Fresh:
    """A new UUIDv7 per built row: ``event_id`` and ``lease_token`` are unique or random."""

    def __repr__(self) -> str:
        return "FRESH"


FRESH: Final = Fresh()


@dataclass(frozen=True, slots=True)
class Envelope:
    """``payload`` built from the written row's own ids, with ``overrides`` on top."""

    overrides: Mapping[str, object] = field(default_factory=dict)


Cell = str | None
Change = Cell | Fresh | Envelope

T0: Final = "2026-12-11T12:00:00.000000Z"
T_EARLIER: Final = "2026-12-11T11:59:59.999999Z"
HASH: Final = "\\x" + "ab" * 32
OTHER_UUID: Final = "019b1a2c-0000-7000-8000-000000000000"

# --- valid shapes (spec §4.3) -----------------------------------------------------------------

SUCCEEDED: Final[Mapping[str, Change]] = {
    "status": "succeeded",
    "process_attempts": "1",
    "processed_at": T0,
    "event_id": FRESH,
    "webhook_status": "scheduled",
    "next_attempt_at": T0,
}
FAILED: Final[Mapping[str, Change]] = {
    **SUCCEEDED,
    "status": "failed",
    "failure_code": "declined",
}
RETRY: Final[Mapping[str, Change]] = {
    **SUCCEEDED,
    "webhook_status": "retry",
    "webhook_attempts": "1",
    "last_webhook_error": "http_status",
}
DELIVERED: Final[Mapping[str, Change]] = {
    **SUCCEEDED,
    "webhook_status": "delivered",
    "webhook_attempts": "1",
    "next_attempt_at": None,
    "delivered_at": T0,
}
DEAD_LETTER: Final[Mapping[str, Change]] = {
    **SUCCEEDED,
    "webhook_status": "dead_letter",
    "webhook_attempts": "3",
    "next_attempt_at": None,
}

VALID_STATES: Final[Mapping[str, Mapping[str, Change]]] = {
    "succeeded": SUCCEEDED,
    "failed": FAILED,
    "retry": RETRY,
    "delivered": DELIVERED,
    "dead_letter": DEAD_LETTER,
}


def pending_payment(payment_id: str) -> dict[str, Change]:
    """The row T1 inserts: every column given, as the repository does."""
    return {
        "id": payment_id,
        "idempotency_key": f"db04-{payment_id}",
        "request_hash": HASH,
        "amount": "1500.00",
        "currency": "RUB",
        "description": "",
        "metadata": "{}",
        "webhook_url": "http://webhook-mock:8080/hooks/payments",
        "status": "pending",
        "simulate_decline": "false",
        "process_attempts": "0",
        "failure_code": None,
        "created_at": T0,
        "updated_at": T0,
        "processed_at": None,
        "event_id": None,
        "webhook_status": "not_ready",
        "webhook_attempts": "0",
        "next_attempt_at": None,
        "delivered_at": None,
        "last_webhook_error": None,
    }


def process_task(message_id: str, payment_id: str) -> dict[str, Change]:
    """The first ``payment.process`` row of T1, not yet leased or published."""
    return {
        "id": message_id,
        "payment_id": payment_id,
        "kind": "payment.process",
        "attempt": "1",
        "payload": Envelope(),
        "request_id": OTHER_UUID,
        "created_at": T0,
        "available_at": T0,
        "lease_token": None,
        "lease_until": None,
        "publish_attempts": "0",
        "publish_after": T0,
        "last_publish_error": None,
        "published_at": None,
        "handled_at": None,
    }


# --- cases ------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CheckCase:
    """``changes`` over ``state`` break ``constraint`` of ``table``; ``writer`` would write it.

    INSERT: the full row is the T1 shape with ``state`` and ``changes`` on top. UPDATE: a
    committed T1 row gets ``state`` and ``changes`` in one statement, as a T2/T3 would.
    """

    table: str
    constraint: str
    variant: str
    writer: str
    op: Op
    changes: Mapping[str, Change]
    state: Mapping[str, Change] = field(default_factory=dict)

    @property
    def id(self) -> str:
        return f"{self.table}.{self.constraint}:{self.variant}"


def _api_payment(constraint: str, variant: str, **changes: Change) -> CheckCase:
    return CheckCase("payments", constraint, variant, API_ROLE, Op.INSERT, changes)


def _worker_payment(
    constraint: str, variant: str, state: Mapping[str, Change], **changes: Change
) -> CheckCase:
    return CheckCase("payments", constraint, variant, WORKER_ROLE, Op.UPDATE, changes, state)


def _outbox(constraint: str, variant: str, writer: str, op: Op, **changes: Change) -> CheckCase:
    return CheckCase("outbox", constraint, variant, writer, op, changes)


CHECK_CASES: Final[tuple[CheckCase, ...]] = (
    # payments: values of T1, written by the API
    _api_payment("ck_amount", "zero", amount="0"),
    _api_payment("ck_amount", "negative", amount="-0.01"),
    _api_payment("ck_amount", "rounds-to-zero", amount="0.004"),
    _api_payment("ck_amount", "nan", amount="NaN"),
    _api_payment("ck_currency", "lowercase", currency="rub"),
    _api_payment("ck_currency", "unknown", currency="GBP"),
    _api_payment("ck_currency", "empty", currency=""),
    _api_payment("ck_metadata_obj", "array", metadata="[]"),
    _api_payment("ck_metadata_obj", "string", metadata='"text"'),
    _api_payment("ck_metadata_obj", "json-null", metadata="null"),
    _api_payment("ck_metadata_obj", "number", metadata="42"),
    _api_payment("ck_metadata_obj", "boolean", metadata="true"),
    _api_payment("ck_idempotency_key", "empty", idempotency_key=""),
    _api_payment("ck_idempotency_key", "space", idempotency_key="key 1"),
    _api_payment("ck_idempotency_key", "slash", idempotency_key="key/1"),
    _api_payment("ck_idempotency_key", "non-ascii", idempotency_key="ключ-1"),
    _api_payment("ck_idempotency_key", "newline", idempotency_key="key-1\n"),
    _api_payment("ck_request_hash", "31-bytes", request_hash="\\x" + "ab" * 31),
    _api_payment("ck_request_hash", "33-bytes", request_hash="\\x" + "ab" * 33),
    _api_payment("ck_request_hash", "empty", request_hash="\\x"),
    # payments: a pending row that T1 can never produce
    _api_payment("ck_failure_only_failed", "pending-with-code", failure_code="declined"),
    _api_payment("ck_process_attempts", "minus-one", process_attempts="-1"),
    _api_payment("ck_pending_attempts", "pending-third", process_attempts="3"),
    _api_payment("ck_final_fields", "pending-with-event", event_id=FRESH),
    _api_payment("ck_final_fields", "pending-processed", processed_at=T0),
    _api_payment(
        "ck_webhook_not_ready", "pending-scheduled", webhook_status="scheduled", next_attempt_at=T0
    ),
    _api_payment("ck_webhook_attempts", "four", webhook_attempts="4"),
    _api_payment("ck_webhook_attempts", "minus-one", webhook_attempts="-1"),
    # payments: transitions T2 and T3, written by the worker
    _worker_payment("ck_status", "unknown", SUCCEEDED, status="refunded"),
    _worker_payment("ck_status", "uppercase", SUCCEEDED, status="SUCCEEDED"),
    _worker_payment("ck_failure_code", "unknown", FAILED, failure_code="timeout"),
    _worker_payment(
        "ck_failure_only_failed", "succeeded-with-code", SUCCEEDED, failure_code="declined"
    ),
    _worker_payment("ck_failure_only_failed", "failed-without-code", FAILED, failure_code=None),
    _worker_payment("ck_process_attempts", "attempt-4", SUCCEEDED, process_attempts="4"),
    _worker_payment("ck_pending_attempts", "third-still-pending", {}, process_attempts="3"),
    _worker_payment("ck_final_attempts", "final-without-attempt", SUCCEEDED, process_attempts="0"),
    _worker_payment("ck_final_fields", "no-processed-at", SUCCEEDED, processed_at=None),
    _worker_payment("ck_final_fields", "no-event-id", FAILED, event_id=None),
    _worker_payment(
        "ck_webhook_status", "unknown", SUCCEEDED, webhook_status="sent", next_attempt_at=None
    ),
    _worker_payment(
        "ck_webhook_not_ready",
        "final-not-ready",
        SUCCEEDED,
        webhook_status="not_ready",
        next_attempt_at=None,
    ),
    _worker_payment("ck_webhook_scheduled", "after-attempt", SUCCEEDED, webhook_attempts="1"),
    _worker_payment("ck_webhook_retry", "no-attempt", RETRY, webhook_attempts="0"),
    _worker_payment("ck_webhook_retry", "third-attempt", RETRY, webhook_attempts="3"),
    _worker_payment("ck_webhook_dead", "second-attempt", DEAD_LETTER, webhook_attempts="2"),
    _worker_payment("ck_webhook_delivered", "no-attempt", DELIVERED, webhook_attempts="0"),
    _worker_payment("ck_next_attempt", "scheduled-without", SUCCEEDED, next_attempt_at=None),
    _worker_payment("ck_next_attempt", "retry-without", RETRY, next_attempt_at=None),
    _worker_payment("ck_next_attempt", "delivered-with", DELIVERED, next_attempt_at=T0),
    _worker_payment("ck_next_attempt", "dead-letter-with", DEAD_LETTER, next_attempt_at=T0),
    _worker_payment("ck_delivered_at", "delivered-without", DELIVERED, delivered_at=None),
    _worker_payment("ck_delivered_at", "retry-with", RETRY, delivered_at=T0),
    # outbox: rows and lease updates
    _outbox("ck_kind", "unknown", API_ROLE, Op.INSERT, kind="payment.refund"),
    _outbox("ck_kind", "uppercase", WORKER_ROLE, Op.INSERT, kind="WEBHOOK.SEND"),
    _outbox("ck_attempt", "zero", API_ROLE, Op.INSERT, attempt="0"),
    _outbox("ck_attempt", "process-attempt-4", WORKER_ROLE, Op.INSERT, attempt="4"),
    _outbox(
        "ck_attempt", "send-attempt-4", WORKER_ROLE, Op.INSERT, kind="webhook.send", attempt="4"
    ),
    _outbox(
        "ck_dead_attempt",
        "payment-dead-2",
        WORKER_ROLE,
        Op.INSERT,
        kind="payment.dead",
        attempt="2",
    ),
    _outbox(
        "ck_dead_attempt",
        "webhook-dead-1",
        WORKER_ROLE,
        Op.INSERT,
        kind="webhook.dead",
        attempt="1",
    ),
    _outbox("ck_lease_pair", "token-only", WORKER_ROLE, Op.UPDATE, lease_token=FRESH),
    _outbox("ck_lease_pair", "until-only", WORKER_ROLE, Op.UPDATE, lease_until=T0),
    _outbox("ck_publish_attempts", "insert-negative", API_ROLE, Op.INSERT, publish_attempts="-1"),
    _outbox(
        "ck_publish_attempts", "update-negative", WORKER_ROLE, Op.UPDATE, publish_attempts="-1"
    ),
    _outbox("ck_publish_after", "insert-before", API_ROLE, Op.INSERT, publish_after=T_EARLIER),
    _outbox("ck_publish_after", "update-before", WORKER_ROLE, Op.UPDATE, publish_after=T_EARLIER),
    _outbox("ck_payload_obj", "array", API_ROLE, Op.INSERT, payload="[]"),
    _outbox("ck_payload_obj", "string", API_ROLE, Op.INSERT, payload='"payment.process"'),
    _outbox("ck_payload_obj", "json-null", API_ROLE, Op.INSERT, payload="null"),
    _outbox(
        "ck_payload_ids",
        "message-id",
        API_ROLE,
        Op.INSERT,
        payload=Envelope({"message_id": OTHER_UUID}),
    ),
    _outbox(
        "ck_payload_ids",
        "payment-id",
        API_ROLE,
        Op.INSERT,
        payload=Envelope({"payment_id": OTHER_UUID}),
    ),
    _outbox(
        "ck_payload_ids", "kind", API_ROLE, Op.INSERT, payload=Envelope({"kind": "webhook.send"})
    ),
    _outbox("ck_payload_ids", "attempt", API_ROLE, Op.INSERT, payload=Envelope({"attempt": 2})),
    _outbox(
        "ck_payload_ids",
        "rewritten-kind",
        WORKER_ROLE,
        Op.UPDATE,
        payload=Envelope({"kind": "webhook.send"}),
    ),
    _outbox("ck_payload_ids", "rekinded-row", WORKER_ROLE, Op.UPDATE, kind="webhook.send"),
)


@dataclass(frozen=True, slots=True)
class TypeCase:
    """A value the column type itself refuses before any CHECK runs (API insert of T1)."""

    table: str
    column: str
    variant: str
    value: Change
    sqlstate: str

    @property
    def id(self) -> str:
        return f"{self.table}.{self.column}:{self.variant}"


NOT_NULL_VIOLATION: Final = "23502"
INVALID_TEXT: Final = "22P02"
OUT_OF_RANGE: Final = "22003"
TOO_LONG: Final = "22001"

TYPE_CASES: Final[tuple[TypeCase, ...]] = (
    TypeCase("payments", "amount", "null", None, NOT_NULL_VIOLATION),
    TypeCase("payments", "amount", "text", "abc", INVALID_TEXT),
    TypeCase("payments", "amount", "above-max", "1000000000000", OUT_OF_RANGE),
    TypeCase("payments", "amount", "rounds-above-max", "999999999999.995", OUT_OF_RANGE),
    TypeCase("payments", "amount", "infinity", "Infinity", OUT_OF_RANGE),
    TypeCase("payments", "amount", "minus-infinity", "-Infinity", OUT_OF_RANGE),
    TypeCase("payments", "currency", "null", None, NOT_NULL_VIOLATION),
    TypeCase("payments", "currency", "four-letters", "RUBL", TOO_LONG),
    TypeCase("payments", "metadata", "sql-null", None, NOT_NULL_VIOLATION),
    TypeCase("payments", "metadata", "broken-json", "{", INVALID_TEXT),
    TypeCase("payments", "metadata", "json-nan", '{"a": NaN}', INVALID_TEXT),
    TypeCase("payments", "status", "null", None, NOT_NULL_VIOLATION),
    TypeCase("payments", "process_attempts", "fraction", "0.5", INVALID_TEXT),
    TypeCase("payments", "process_attempts", "smallint-overflow", "32768", OUT_OF_RANGE),
    TypeCase("payments", "idempotency_key", "129-chars", "a" * 129, TOO_LONG),
    TypeCase("payments", "request_hash", "null", None, NOT_NULL_VIOLATION),
    TypeCase("outbox", "payload", "sql-null", None, NOT_NULL_VIOLATION),
    # ck_payload_ids casts the ids; a non-UUID fails in the cast inside the CHECK itself.
    TypeCase(
        "outbox", "payload", "message-id-not-uuid", Envelope({"message_id": "x"}), INVALID_TEXT
    ),
    TypeCase("outbox", "payload", "attempt-not-int", Envelope({"attempt": "one"}), INVALID_TEXT),
)


# --- building rows ----------------------------------------------------------------------------


def envelope(row: Mapping[str, Cell], overrides: Mapping[str, object]) -> dict[str, object]:
    """The ids part of the §5.2 envelope that ``ck_payload_ids`` compares with the row."""
    attempt = row["attempt"]
    payload: dict[str, object] = {
        "message_id": row["id"],
        "payment_id": row["payment_id"],
        "kind": row["kind"],
        "attempt": int(attempt) if attempt is not None else None,
    }
    payload.update(overrides)
    return payload


def resolve(
    values: Mapping[str, Change], context: Mapping[str, Cell] | None = None
) -> dict[str, Cell]:
    """Text values of ``values``: fresh UUIDs drawn, envelopes built from the merged row.

    ``context`` is the committed row an UPDATE applies to; an INSERT passes the full row.
    """
    plain: dict[str, Cell] = dict(context or {})
    for column, value in values.items():
        if isinstance(value, Fresh):
            plain[column] = str(uuid7())
        elif not isinstance(value, Envelope):
            plain[column] = value
    return {
        column: json.dumps(envelope(plain, value.overrides))
        if isinstance(value, Envelope)
        else plain[column]
        for column, value in values.items()
    }


def new_ids() -> tuple[str, str]:
    """A payment id and a task id for one case."""
    return str(uuid7()), str(uuid7())
