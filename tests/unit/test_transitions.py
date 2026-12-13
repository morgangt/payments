from __future__ import annotations

from dataclasses import replace

import pytest

from payments.domain.constants import (
    DeliveryError,
    FailureCode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import InvalidTransition
from payments.domain.transitions import (
    NewTask,
    PaymentState,
    ProcessOutcome,
    TaskVerdict,
    classify_task,
    decide_delivery,
    decide_process,
    validate_state,
)

pytestmark = pytest.mark.unit

PENDING = PaymentState(PaymentStatus.PENDING, None, 0, WebhookStatus.NOT_READY, 0, has_event=False)
SUCCEEDED = PaymentState(
    PaymentStatus.SUCCEEDED,
    None,
    1,
    WebhookStatus.SCHEDULED,
    0,
    has_event=True,
    has_schedule=True,
)


def test_success_creates_event_and_first_delivery() -> None:
    decision = decide_process(PENDING, 1, ProcessOutcome.SUCCEEDED)
    assert decision.status is PaymentStatus.SUCCEEDED
    assert decision.failure_code is None
    assert decision.process_attempts == 1
    assert decision.webhook_status is WebhookStatus.SCHEDULED
    assert decision.creates_event
    assert decision.tasks == (NewTask(TaskKind.WEBHOOK_SEND, 1, 0),)


def test_decline_is_final_and_notifies() -> None:
    decision = decide_process(PENDING, 1, ProcessOutcome.DECLINED)
    assert (decision.status, decision.failure_code) == (PaymentStatus.FAILED, FailureCode.DECLINED)
    assert decision.tasks == (NewTask(TaskKind.WEBHOOK_SEND, 1),)


@pytest.mark.case("RET-01")
def test_transient_errors_schedule_2_and_4_seconds_then_dead() -> None:
    first = decide_process(PENDING, 1, ProcessOutcome.TRANSIENT_ERROR)
    assert first.status is PaymentStatus.PENDING
    assert first.webhook_status is WebhookStatus.NOT_READY
    assert not first.creates_event
    assert first.tasks == (NewTask(TaskKind.PAYMENT_PROCESS, 2, 2),)

    second = decide_process(replace(PENDING, process_attempts=1), 2, ProcessOutcome.TRANSIENT_ERROR)
    assert second.tasks == (NewTask(TaskKind.PAYMENT_PROCESS, 3, 4),)

    third = decide_process(replace(PENDING, process_attempts=2), 3, ProcessOutcome.TRANSIENT_ERROR)
    assert third.status is PaymentStatus.FAILED
    assert third.failure_code is FailureCode.PROCESSING_EXHAUSTED
    assert third.process_attempts == 3
    assert third.creates_event
    assert third.tasks == (
        NewTask(TaskKind.PAYMENT_DEAD, 3, 0, "processing_exhausted"),
        NewTask(TaskKind.WEBHOOK_SEND, 1, 0),
    )
    # no fourth payment.process anywhere (I6)
    assert all(task.kind is not TaskKind.PAYMENT_PROCESS for task in third.tasks)


@pytest.mark.case("ST-01")
@pytest.mark.parametrize("outcome", list(ProcessOutcome))
def test_final_outcome_is_immutable(outcome: ProcessOutcome) -> None:
    with pytest.raises(InvalidTransition, match=r"^payment outcome is immutable$"):
        decide_process(SUCCEEDED, 2, outcome)


@pytest.mark.parametrize(("done", "attempt"), [(0, 2), (0, 0), (1, 1), (2, 4), (0, 4)])
def test_process_attempt_must_be_next(done: int, attempt: int) -> None:
    with pytest.raises(InvalidTransition, match=r"^unexpected process attempt$"):
        decide_process(replace(PENDING, process_attempts=done), attempt, ProcessOutcome.SUCCEEDED)


@pytest.mark.case("ST-03")
def test_delivery_success_clears_schedule() -> None:
    decision = decide_delivery(SUCCEEDED, 1, None)
    assert decision.webhook_status is WebhookStatus.DELIVERED
    assert decision.webhook_attempts == 1
    assert decision.delivered
    assert not decision.keeps_schedule
    assert decision.last_error is None
    assert decision.tasks == ()


@pytest.mark.case("RET-01")
def test_delivery_retries_then_dead_letter() -> None:
    first = decide_delivery(SUCCEEDED, 1, DeliveryError.HTTP_5XX)
    assert first.webhook_status is WebhookStatus.RETRY
    assert first.keeps_schedule
    assert first.tasks == (NewTask(TaskKind.WEBHOOK_SEND, 2, 2),)
    retry1 = replace(SUCCEEDED, webhook_status=WebhookStatus.RETRY, webhook_attempts=1)
    second = decide_delivery(retry1, 2, DeliveryError.TIMEOUT)
    assert second.tasks == (NewTask(TaskKind.WEBHOOK_SEND, 3, 4),)
    retry2 = replace(retry1, webhook_attempts=2)
    third = decide_delivery(retry2, 3, DeliveryError.HTTP_4XX)
    assert third.webhook_status is WebhookStatus.DEAD_LETTER
    assert third.webhook_attempts == 3
    assert not third.keeps_schedule
    assert not third.delivered
    assert third.tasks == (NewTask(TaskKind.WEBHOOK_DEAD, 3, 0, "http_4xx"),)


@pytest.mark.case("ST-03")
def test_third_attempt_success_is_delivered() -> None:
    retry2 = replace(SUCCEEDED, webhook_status=WebhookStatus.RETRY, webhook_attempts=2)
    decision = decide_delivery(retry2, 3, None)
    assert decision.webhook_status is WebhookStatus.DELIVERED
    assert decision.webhook_attempts == 3


@pytest.mark.parametrize(
    "state",
    [
        PENDING,
        replace(SUCCEEDED, webhook_status=WebhookStatus.DELIVERED, webhook_attempts=1),
        replace(SUCCEEDED, webhook_status=WebhookStatus.DEAD_LETTER, webhook_attempts=3),
    ],
)
def test_delivery_requires_active_schedule(state: PaymentState) -> None:
    reason = "delivery already finished" if state.is_final else "delivery before outcome"
    with pytest.raises(InvalidTransition, match=f"^{reason}$"):
        decide_delivery(state, state.webhook_attempts + 1, None)


@pytest.mark.parametrize("attempt", [0, 2, 4])
def test_delivery_attempt_must_be_next(attempt: int) -> None:
    with pytest.raises(InvalidTransition, match=r"^unexpected delivery attempt$"):
        decide_delivery(SUCCEEDED, attempt, None)


class TestClassify:
    @pytest.mark.parametrize("status", [WebhookStatus.DELIVERED, WebhookStatus.DEAD_LETTER])
    def test_delivery_of_a_finished_schedule_is_inconsistent(self, status: WebhookStatus) -> None:
        state = replace(SUCCEEDED, webhook_status=status, webhook_attempts=1)
        verdict = classify_task(
            state, TaskKind.WEBHOOK_SEND, 2, handled=False, available_in_future=False
        )
        assert verdict is TaskVerdict.INCONSISTENT

    def test_handled_row_is_acked(self) -> None:
        verdict = classify_task(
            PENDING, TaskKind.PAYMENT_PROCESS, 1, handled=True, available_in_future=False
        )
        assert verdict is TaskVerdict.ALREADY_HANDLED

    @pytest.mark.case("PAY-07")
    def test_duplicate_process_after_final_is_stale(self) -> None:
        verdict = classify_task(
            SUCCEEDED, TaskKind.PAYMENT_PROCESS, 1, handled=False, available_in_future=False
        )
        assert verdict is TaskVerdict.STALE

    def test_expected_process_attempt_proceeds(self) -> None:
        verdict = classify_task(
            PENDING, TaskKind.PAYMENT_PROCESS, 1, handled=False, available_in_future=False
        )
        assert verdict is TaskVerdict.PROCEED

    @pytest.mark.case("RET-08")
    def test_finished_third_delivery_is_stale(self) -> None:
        dead = replace(SUCCEEDED, webhook_status=WebhookStatus.DEAD_LETTER, webhook_attempts=3)
        verdict = classify_task(
            dead, TaskKind.WEBHOOK_SEND, 3, handled=False, available_in_future=False
        )
        assert verdict is TaskVerdict.STALE

    @pytest.mark.parametrize(
        ("state", "kind", "attempt", "future", "event_ok"),
        [
            (PENDING, TaskKind.PAYMENT_PROCESS, 2, False, True),  # skipped ahead
            (PENDING, TaskKind.PAYMENT_PROCESS, 1, True, True),  # premature
            (SUCCEEDED, TaskKind.PAYMENT_PROCESS, 2, False, True),  # stage closed
            (PENDING, TaskKind.WEBHOOK_SEND, 1, False, True),  # no outcome yet
            (SUCCEEDED, TaskKind.WEBHOOK_SEND, 1, False, False),  # foreign event
            (SUCCEEDED, TaskKind.WEBHOOK_SEND, 2, False, True),  # skipped ahead
            (SUCCEEDED, TaskKind.PAYMENT_DEAD, 3, False, True),  # dead on work queue
            (SUCCEEDED, TaskKind.WEBHOOK_DEAD, 3, False, True),
        ],
    )
    def test_inconsistent(
        self, state: PaymentState, kind: TaskKind, attempt: int, future: bool, event_ok: bool
    ) -> None:
        verdict = classify_task(
            state, kind, attempt, handled=False, available_in_future=future, event_matches=event_ok
        )
        assert verdict is TaskVerdict.INCONSISTENT

    def test_delivery_proceeds(self) -> None:
        verdict = classify_task(
            SUCCEEDED, TaskKind.WEBHOOK_SEND, 1, handled=False, available_in_future=False
        )
        assert verdict is TaskVerdict.PROCEED


class TestValidateState:
    @pytest.mark.parametrize(
        "state",
        [
            PENDING,
            replace(PENDING, process_attempts=2),
            SUCCEEDED,
            replace(SUCCEEDED, status=PaymentStatus.FAILED, failure_code=FailureCode.DECLINED),
            replace(SUCCEEDED, webhook_status=WebhookStatus.RETRY, webhook_attempts=2),
            replace(
                SUCCEEDED,
                webhook_status=WebhookStatus.DELIVERED,
                webhook_attempts=3,
                has_schedule=False,
                is_delivered=True,
            ),
            replace(
                SUCCEEDED,
                webhook_status=WebhookStatus.DEAD_LETTER,
                webhook_attempts=3,
                has_schedule=False,
            ),
        ],
    )
    def test_valid(self, state: PaymentState) -> None:
        validate_state(state)

    @pytest.mark.case("ST-02")
    @pytest.mark.parametrize(
        "state",
        [
            replace(PENDING, process_attempts=3),
            replace(PENDING, has_event=True),
            replace(PENDING, webhook_status=WebhookStatus.SCHEDULED, has_schedule=True),
            replace(PENDING, failure_code=FailureCode.DECLINED),
            replace(SUCCEEDED, process_attempts=0),
            replace(SUCCEEDED, failure_code=FailureCode.DECLINED),
            replace(SUCCEEDED, status=PaymentStatus.FAILED),
            replace(SUCCEEDED, webhook_status=WebhookStatus.NOT_READY, has_schedule=False),
            replace(SUCCEEDED, webhook_attempts=1),
            replace(SUCCEEDED, webhook_status=WebhookStatus.RETRY, webhook_attempts=3),
            replace(
                SUCCEEDED,
                webhook_status=WebhookStatus.DEAD_LETTER,
                webhook_attempts=2,
                has_schedule=False,
            ),
            replace(
                SUCCEEDED,
                webhook_status=WebhookStatus.DELIVERED,
                webhook_attempts=0,
                has_schedule=False,
                is_delivered=True,
            ),
            replace(SUCCEEDED, has_schedule=False),
            replace(
                SUCCEEDED,
                webhook_status=WebhookStatus.DELIVERED,
                webhook_attempts=1,
                has_schedule=True,
                is_delivered=True,
            ),
            replace(
                SUCCEEDED,
                webhook_status=WebhookStatus.DELIVERED,
                webhook_attempts=1,
                has_schedule=False,
                is_delivered=False,
            ),
            replace(SUCCEEDED, process_attempts=4),
            replace(SUCCEEDED, webhook_attempts=-1),
        ],
    )
    def test_invalid(self, state: PaymentState) -> None:
        with pytest.raises(InvalidTransition, match=r"^state violates invariants$"):
            validate_state(state)
