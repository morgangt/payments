"""Building blocks shared by the handler stages (spec §6.1, §4.3).

* :class:`TaskOutcome` — the explicit instruction for the subscriber: ack, quarantine, retry
  later or count a handler error. Business results are never exceptions.
* :func:`inspect_task` — steps 1–2 of §6.1 against the stored row: identity of the message and
  the task, then the ``handled_at`` / stale / inconsistent / premature classification. The same
  check runs again under the row locks of T2/T3 (step 4).
* :func:`settle` — the outcome of a task that must not run.
* :func:`new_row` — an outbox row for a :class:`~payments.domain.transitions.NewTask`.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from uuid import UUID

from payments.application.ports import NewOutboxRow, StoredTask, TaskSnapshot
from payments.domain.constants import ENVELOPE_VERSION, QuarantineReason, TaskKind
from payments.domain.errors import InvalidTransition
from payments.domain.messages import (
    InvalidMessageEnvelope,
    WebhookSendEnvelope,
    WorkEnvelope,
    build_envelope,
)
from payments.domain.transitions import NewTask, TaskVerdict, classify_task, validate_state
from payments.observability import get_logger

log = get_logger("payments.application.tasks")

_DEAD_KINDS = frozenset({TaskKind.PAYMENT_DEAD, TaskKind.WEBHOOK_DEAD})
_EVENT_KINDS = frozenset({TaskKind.WEBHOOK_SEND, TaskKind.WEBHOOK_DEAD})


class Disposition(StrEnum):
    """What the subscriber does with the AMQP message (spec §6.1)."""

    ACK = "ack"
    """The decision, or the fact that there is nothing to do, is durable: ack this message."""

    QUARANTINE = "quarantine"
    """Publish :attr:`TaskOutcome.quarantine` to ``payments.dlq``; ack only after a confirm
    without ``basic.return``, otherwise leave the message unacknowledged and back off."""

    RETRY = "retry"
    """The database is unavailable or the COMMIT is uncertain. Never ack and never quarantine:
    pause consumption (``basic.cancel``), return the message with ``basic.reject(requeue)`` —
    it comes back ``redelivered``, as after closing the channel (§6.1 step 6) — and resubscribe
    with backoff once the database answers."""

    HANDLER_ERROR = "handler_error"
    """Unexpected failure before COMMIT. Do not ack; count consecutive failures per
    :attr:`TaskOutcome.message_id` and on the ``QUARANTINE_THRESHOLD``-th publish
    :attr:`TaskOutcome.quarantine` (reason ``handler_error``), then ack after the confirm."""


@dataclass(frozen=True, slots=True)
class TaskOutcome:
    disposition: Disposition
    reason: str
    """Safe token for logs and metrics, never client data."""
    message_id: UUID | None = None
    """The validated ``message_id``; ``None`` when the body could not be trusted."""
    quarantine: InvalidMessageEnvelope | None = None
    """Diagnostics for ``QUARANTINE`` and ``HANDLER_ERROR``; never the original bytes."""

    @classmethod
    def ack(cls, reason: str, message_id: UUID) -> TaskOutcome:
        return cls(Disposition.ACK, reason, message_id)

    @classmethod
    def retry(cls, message_id: UUID) -> TaskOutcome:
        """Only a validated message reaches the database, so it always has its id."""
        return cls(Disposition.RETRY, "storage_unavailable", message_id)

    @classmethod
    def quarantined(
        cls, reason: QuarantineReason, body_sha256: str, source: UUID | None = None
    ) -> TaskOutcome:
        return cls(
            Disposition.QUARANTINE, reason.value, source, _diagnostics(reason, body_sha256, source)
        )

    @classmethod
    def handler_error(cls, body_sha256: str, message_id: UUID) -> TaskOutcome:
        reason = QuarantineReason.HANDLER_ERROR
        return cls(
            Disposition.HANDLER_ERROR,
            reason.value,
            message_id,
            _diagnostics(reason, body_sha256, message_id),
        )


def _diagnostics(
    reason: QuarantineReason, body_sha256: str, source: UUID | None
) -> InvalidMessageEnvelope:
    return InvalidMessageEnvelope.model_validate(
        {
            "version": ENVELOPE_VERSION,
            "reason": reason.value,
            "body_sha256": body_sha256,
            "source_message_id": None if source is None else str(source),
        }
    )


type Inspection = TaskVerdict | QuarantineReason


def _same_task(envelope: WorkEnvelope, snapshot: TaskSnapshot) -> bool:
    """The message is exactly the stored row (§4.2: ids, kind, attempt and the payload)."""
    task = snapshot.task
    return all(
        (
            str(task.message_id) == envelope.message_id,
            str(task.payment_id) == envelope.payment_id,
            snapshot.payment.payment_id == task.payment_id,
            task.kind.value == envelope.kind,
            task.attempt == envelope.attempt,
            dict(task.payload) == envelope.model_dump(mode="json"),
        )
    )


def inspect_task(envelope: WorkEnvelope, snapshot: TaskSnapshot | None) -> Inspection:
    """Whether the external action of this task may run now (spec §6.1 steps 1–3).

    A missing row is ``unknown_message``; a row that differs from the message, an impossible
    payment state, a skipped attempt, a premature task or a stage that does not match the
    payment is ``inconsistent_state``. ``ALREADY_HANDLED`` and ``STALE`` are acked as is.
    """
    if snapshot is None:
        return QuarantineReason.UNKNOWN_MESSAGE
    if not _same_task(envelope, snapshot):
        return QuarantineReason.INCONSISTENT_STATE
    payment = snapshot.payment
    state = payment.state
    try:
        validate_state(state)
    except InvalidTransition:
        return QuarantineReason.INCONSISTENT_STATE
    event_matches = not isinstance(envelope, WebhookSendEnvelope) or (
        str(payment.event_id) == envelope.event_id
    )
    verdict = classify_task(
        state,
        snapshot.task.kind,
        snapshot.task.attempt,
        handled=snapshot.task.handled,
        available_in_future=snapshot.task.available_in_future,
        event_matches=event_matches,
    )
    if verdict is TaskVerdict.INCONSISTENT:
        return QuarantineReason.INCONSISTENT_STATE
    return verdict


def settle(inspection: Inspection, envelope: WorkEnvelope, body_sha256: str) -> TaskOutcome:
    """Outcome for a task whose action must not run: a duplicate or a quarantine."""
    message_id = UUID(envelope.message_id)
    fields: dict[str, Any] = {
        "message_id": message_id,
        "payment_id": envelope.payment_id,
        "kind": envelope.kind,
        "attempt": envelope.attempt,
    }
    if isinstance(inspection, QuarantineReason):
        # Only a message that matched an existing row names it in the diagnostics.
        known = inspection is QuarantineReason.INCONSISTENT_STATE
        log.error("task.quarantined", reason=inspection, **fields)
        return TaskOutcome.quarantined(inspection, body_sha256, message_id if known else None)
    if inspection is TaskVerdict.PROCEED:
        raise ValueError("a task that may proceed is not settled")
    log.info("task.duplicate", reason=inspection, **fields)
    return TaskOutcome.ack(inspection.value, message_id)


def new_row(
    task: NewTask, *, source: StoredTask, event_id: UUID | None, row_id: UUID
) -> NewOutboxRow:
    """Outbox row for ``task``, caused by ``source``; the payload is a validated envelope.

    Dead rows name the last task as ``source_message_id``; delivery rows carry the event.
    """
    dead = task.kind in _DEAD_KINDS
    event = str(event_id) if task.kind in _EVENT_KINDS and event_id is not None else None
    envelope = build_envelope(
        kind=task.kind,
        message_id=str(row_id),
        payment_id=str(source.payment_id),
        attempt=task.attempt,
        event_id=event,
        reason=task.reason,
        source_message_id=str(source.message_id) if dead else None,
    )
    return NewOutboxRow(
        message_id=row_id,
        payment_id=source.payment_id,
        kind=task.kind,
        attempt=task.attempt,
        delay_seconds=task.delay_seconds,
        payload=envelope.model_dump(mode="json"),
        request_id=source.request_id,
    )
