from __future__ import annotations

from dataclasses import replace

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.domain.constants import (
    MAX_ATTEMPTS,
    DeliveryError,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import InvalidTransition
from payments.domain.retry import publish_backoff_seconds, stage_retry_delay
from payments.domain.transitions import (
    PaymentState,
    ProcessOutcome,
    decide_delivery,
    decide_process,
    validate_state,
)

pytestmark = pytest.mark.property

INITIAL = PaymentState(PaymentStatus.PENDING, None, 0, WebhookStatus.NOT_READY, 0, False)
outcomes = st.lists(st.sampled_from(list(ProcessOutcome)), min_size=1, max_size=8)
deliveries = st.lists(
    st.one_of(st.none(), st.sampled_from(list(DeliveryError))), min_size=1, max_size=8
)


def _run(process: list[ProcessOutcome], delivery: list[DeliveryError | None]) -> list[PaymentState]:
    """Drive the machine with arbitrary (also invalid) events, including duplicates."""
    state = INITIAL
    history = [state]
    for outcome in process:
        try:
            decision = decide_process(state, state.process_attempts + 1, outcome)
        except InvalidTransition:
            continue
        state = replace(
            state,
            status=decision.status,
            failure_code=decision.failure_code,
            process_attempts=decision.process_attempts,
            webhook_status=decision.webhook_status,
            has_event=state.has_event or decision.creates_event,
            has_schedule=decision.webhook_status is WebhookStatus.SCHEDULED,
        )
        history.append(state)
    for result in delivery:
        try:
            d = decide_delivery(state, state.webhook_attempts + 1, result)
        except InvalidTransition:
            continue
        state = replace(
            state,
            webhook_status=d.webhook_status,
            webhook_attempts=d.webhook_attempts,
            has_schedule=d.keeps_schedule,
            is_delivered=d.delivered,
        )
        history.append(state)
    return history


@pytest.mark.case("ST-01")
@given(outcomes, deliveries)
def test_terminal_outcome_never_changes(
    process: list[ProcessOutcome], delivery: list[DeliveryError | None]
) -> None:
    history = _run(process, delivery)
    finals = [(s.status, s.failure_code) for s in history if s.is_final]
    assert len(set(finals)) <= 1


@pytest.mark.case("ST-02")
@given(outcomes, deliveries)
def test_every_reachable_state_satisfies_invariants(
    process: list[ProcessOutcome], delivery: list[DeliveryError | None]
) -> None:
    for state in _run(process, delivery):
        validate_state(state)
        assert state.process_attempts <= MAX_ATTEMPTS
        assert state.webhook_attempts <= MAX_ATTEMPTS


@pytest.mark.case("RET-01")
@given(st.integers(1, MAX_ATTEMPTS), st.sampled_from(["process", "delivery"]))
def test_retry_schedule_per_stage(attempt: int, stage: str) -> None:
    delay = stage_retry_delay(attempt)
    expected = {1: 2, 2: 4, 3: None}[attempt]
    assert delay == expected
    if stage == "process":
        state = replace(INITIAL, process_attempts=attempt - 1)
        tasks = decide_process(state, attempt, ProcessOutcome.TRANSIENT_ERROR).tasks
        nxt = [t for t in tasks if t.kind is TaskKind.PAYMENT_PROCESS]
    else:
        state = PaymentState(
            PaymentStatus.SUCCEEDED,
            None,
            1,
            WebhookStatus.SCHEDULED if attempt == 1 else WebhookStatus.RETRY,
            attempt - 1,
            True,
            True,
        )
        tasks = decide_delivery(state, attempt, DeliveryError.HTTP_5XX).tasks
        nxt = [t for t in tasks if t.kind is TaskKind.WEBHOOK_SEND]
    if expected is None:
        assert nxt == []
        assert [t.kind.value.endswith(".dead") for t in tasks].count(True) == 1
    else:
        assert [(t.attempt, t.delay_seconds) for t in nxt] == [(attempt + 1, expected)]


@pytest.mark.case("OB-10")
@given(st.integers(1, 10**9), st.integers(0, 250))
def test_publish_backoff_bounded(attempts: int, jitter: int) -> None:
    delay = publish_backoff_seconds(attempts, jitter)
    assert 1 <= delay <= 60.25
    assert publish_backoff_seconds(attempts + 1, jitter) >= delay
