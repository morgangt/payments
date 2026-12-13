"""Payment and delivery state machine as pure functions (spec §4.3).

Each decision describes the new state *and* the outbox rows to create in the same
transaction. The caller applies it with a conditional UPDATE; nothing here does I/O.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from payments.domain.constants import (
    MAX_ATTEMPTS,
    DeliveryError,
    FailureCode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import InvalidTransition
from payments.domain.retry import stage_retry_delay

_FINAL = frozenset({PaymentStatus.SUCCEEDED, PaymentStatus.FAILED})
_ACTIVE_DELIVERY = frozenset({WebhookStatus.SCHEDULED, WebhookStatus.RETRY})


@dataclass(frozen=True, slots=True)
class PaymentState:
    status: PaymentStatus
    failure_code: FailureCode | None
    process_attempts: int
    webhook_status: WebhookStatus
    webhook_attempts: int
    has_event: bool
    has_schedule: bool = False
    is_delivered: bool = False

    @property
    def is_final(self) -> bool:
        return self.status in _FINAL


def validate_state(state: PaymentState) -> None:
    """Mirror of the Appendix D CHECK constraints; raises on an impossible combination."""
    final = state.is_final
    rules = (
        (state.status is PaymentStatus.FAILED) == (state.failure_code is not None),
        0 <= state.process_attempts <= MAX_ATTEMPTS,
        final or state.process_attempts <= MAX_ATTEMPTS - 1,
        not final or state.process_attempts >= 1,
        final == state.has_event,
        (not final) == (state.webhook_status is WebhookStatus.NOT_READY),
        0 <= state.webhook_attempts <= MAX_ATTEMPTS,
        state.webhook_status is not WebhookStatus.NOT_READY or state.webhook_attempts == 0,
        state.webhook_status is not WebhookStatus.SCHEDULED or state.webhook_attempts == 0,
        state.webhook_status is not WebhookStatus.RETRY or state.webhook_attempts in {1, 2},
        state.webhook_status is not WebhookStatus.DEAD_LETTER
        or state.webhook_attempts == MAX_ATTEMPTS,
        state.webhook_status is not WebhookStatus.DELIVERED
        or 1 <= state.webhook_attempts <= MAX_ATTEMPTS,
        (state.webhook_status in _ACTIVE_DELIVERY) == state.has_schedule,
        (state.webhook_status is WebhookStatus.DELIVERED) == state.is_delivered,
    )
    if not all(rules):
        raise InvalidTransition("state violates invariants")


@dataclass(frozen=True, slots=True)
class NewTask:
    """An outbox row to insert: ``available_at = now() + delay_seconds``."""

    kind: TaskKind
    attempt: int
    delay_seconds: int = 0
    reason: str | None = None


class ProcessOutcome(StrEnum):
    SUCCEEDED = "succeeded"
    DECLINED = "declined"
    TRANSIENT_ERROR = "transient_error"


@dataclass(frozen=True, slots=True)
class ProcessDecision:
    status: PaymentStatus
    failure_code: FailureCode | None
    process_attempts: int
    webhook_status: WebhookStatus
    creates_event: bool
    tasks: tuple[NewTask, ...]


def decide_process(state: PaymentState, attempt: int, outcome: ProcessOutcome) -> ProcessDecision:
    """Result of attempt ``attempt`` of the ``payment.process`` stage."""
    if state.status is not PaymentStatus.PENDING:
        raise InvalidTransition("payment outcome is immutable")
    if attempt != state.process_attempts + 1 or not 1 <= attempt <= MAX_ATTEMPTS:
        raise InvalidTransition("unexpected process attempt")
    first_delivery = NewTask(TaskKind.WEBHOOK_SEND, 1)
    match outcome:
        case ProcessOutcome.SUCCEEDED:
            return ProcessDecision(
                PaymentStatus.SUCCEEDED,
                None,
                attempt,
                WebhookStatus.SCHEDULED,
                True,
                (first_delivery,),
            )
        case ProcessOutcome.DECLINED:
            return ProcessDecision(
                PaymentStatus.FAILED,
                FailureCode.DECLINED,
                attempt,
                WebhookStatus.SCHEDULED,
                True,
                (first_delivery,),
            )
        case ProcessOutcome.TRANSIENT_ERROR:
            delay = stage_retry_delay(attempt)
            if delay is not None:
                return ProcessDecision(
                    PaymentStatus.PENDING,
                    None,
                    attempt,
                    WebhookStatus.NOT_READY,
                    False,
                    (NewTask(TaskKind.PAYMENT_PROCESS, attempt + 1, delay),),
                )
            return ProcessDecision(
                PaymentStatus.FAILED,
                FailureCode.PROCESSING_EXHAUSTED,
                attempt,
                WebhookStatus.SCHEDULED,
                True,
                (
                    NewTask(TaskKind.PAYMENT_DEAD, attempt, reason="processing_exhausted"),
                    first_delivery,
                ),
            )


@dataclass(frozen=True, slots=True)
class DeliveryDecision:
    webhook_status: WebhookStatus
    webhook_attempts: int
    delivered: bool
    last_error: DeliveryError | None
    tasks: tuple[NewTask, ...]

    @property
    def keeps_schedule(self) -> bool:
        return self.webhook_status is WebhookStatus.RETRY


def decide_delivery(
    state: PaymentState, attempt: int, error: DeliveryError | None
) -> DeliveryDecision:
    """Result of attempt ``attempt`` of ``webhook.send``; ``error is None`` means HTTP 2xx."""
    if not state.is_final:
        raise InvalidTransition("delivery before outcome")
    if state.webhook_status not in _ACTIVE_DELIVERY:
        raise InvalidTransition("delivery already finished")
    if attempt != state.webhook_attempts + 1 or not 1 <= attempt <= MAX_ATTEMPTS:
        raise InvalidTransition("unexpected delivery attempt")
    if error is None:
        return DeliveryDecision(WebhookStatus.DELIVERED, attempt, True, None, ())
    delay = stage_retry_delay(attempt)
    if delay is not None:
        return DeliveryDecision(
            WebhookStatus.RETRY,
            attempt,
            False,
            error,
            (NewTask(TaskKind.WEBHOOK_SEND, attempt + 1, delay),),
        )
    return DeliveryDecision(
        WebhookStatus.DEAD_LETTER,
        attempt,
        False,
        error,
        (NewTask(TaskKind.WEBHOOK_DEAD, attempt, reason=error.value),),
    )


class TaskVerdict(StrEnum):
    PROCEED = "proceed"
    ALREADY_HANDLED = "already_handled"
    STALE = "stale"
    INCONSISTENT = "inconsistent"


def classify_task(
    state: PaymentState,
    kind: TaskKind,
    attempt: int,
    *,
    handled: bool,
    available_in_future: bool,
    event_matches: bool = True,
) -> TaskVerdict:
    """Step 2 of the handler (spec §6.1): decide whether the external action may run."""
    if handled:
        return TaskVerdict.ALREADY_HANDLED
    if kind is TaskKind.PAYMENT_PROCESS:
        expected = state.process_attempts + 1
        stage_open = state.status is PaymentStatus.PENDING
    elif kind is TaskKind.WEBHOOK_SEND:
        expected = state.webhook_attempts + 1
        stage_open = state.is_final and state.webhook_status in _ACTIVE_DELIVERY
        if not event_matches:
            return TaskVerdict.INCONSISTENT
    else:
        return TaskVerdict.INCONSISTENT
    if attempt < expected:
        return TaskVerdict.STALE
    if attempt > expected or available_in_future or not stage_open:
        return TaskVerdict.INCONSISTENT
    return TaskVerdict.PROCEED
