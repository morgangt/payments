"""State-machine invariants of the whole handler under redelivery and COMMIT faults.

Each example drives one payment through ``ProcessTask`` with in-memory storage: an arbitrary
draw and gateway mode, arbitrary receiver answers, and arbitrary faults between the steps —
duplicate deliveries of finished tasks, a rolled back COMMIT, a COMMIT whose confirmation is
lost, or a database outage. The publisher is modelled by delivering ready rows in order.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Literal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.application.ports import GatewayRequest, StoredPayment
from payments.application.tasks import Disposition
from payments.domain.constants import (
    MAX_ATTEMPTS,
    DeliveryError,
    GatewayFailureMode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.transitions import validate_state
from tests.worker_support import Worker, make_worker

pytestmark = pytest.mark.property

type Fault = Literal["none", "duplicate", "fail", "lost_ack", "outage"]

answers = st.lists(
    st.one_of(
        st.sampled_from([200, 204, 299, 301, 400, 429, 500, 503]),
        st.sampled_from(list(DeliveryError)),
    ),
    max_size=6,
)
faults = st.lists(
    st.sampled_from(["none", "none", "none", "duplicate", "fail", "lost_ack", "outage"]),
    max_size=12,
)


@dataclass
class Run:
    worker: Worker
    payment_id: object
    history: list[StoredPayment]
    charged_while: list[PaymentStatus]


async def _drive(
    decline: bool, mode: GatewayFailureMode, script: list[int | DeliveryError], plan: list[Fault]
) -> Run:
    worker = make_worker(*script, mode=mode)
    first = worker.storage.add_payment(simulate_decline=decline)
    run = Run(worker, first.payment_id, [worker.storage.payments[first.payment_id]], [])

    async def observe(request: GatewayRequest) -> None:
        run.charged_while.append(worker.storage.payments[request.payment_id].status)

    worker.gateway.before_charge = observe
    faults_left = list(plan)
    for _ in range(60):
        work = worker.storage.pending_work()
        if not work:
            break
        fault = faults_left.pop(0) if faults_left else "none"
        if fault == "duplicate":
            for row in worker.storage.rows(first.payment_id):
                if row.handled_at is not None:
                    outcome = await worker.run(row)
                    assert outcome.disposition is Disposition.ACK
        elif fault == "outage":
            worker.storage.unavailable = True
        elif fault in {"fail", "lost_ack"}:
            worker.storage.commit_fault = fault
        worker.wait_for(work[0])
        worker.clock.now += 1
        outcome = await worker.run(work[0])
        worker.storage.unavailable = False
        worker.storage.commit_fault = None
        expected = {Disposition.ACK} if fault in {"none", "duplicate"} else set(Disposition)
        assert outcome.disposition in expected - {Disposition.QUARANTINE}
        assert outcome.disposition is not Disposition.HANDLER_ERROR
        run.history.append(worker.storage.payments[first.payment_id])
    else:
        raise AssertionError("work did not drain")
    return run


def drive(
    decline: bool, mode: GatewayFailureMode, script: list[int | DeliveryError], plan: list[Fault]
) -> Run:
    return asyncio.run(_drive(decline, mode, script, plan))


scenario = (
    st.booleans(),
    st.sampled_from(list(GatewayFailureMode)),
    answers,
    faults,
)


@pytest.mark.case("ST-01", "ST-02")
@given(*scenario)
def test_every_state_is_valid_and_the_outcome_never_changes(
    decline: bool,
    mode: GatewayFailureMode,
    script: list[int | DeliveryError],
    plan: list[Fault],
) -> None:
    run = drive(decline, mode, script, plan)
    final = None
    for payment in run.history:
        validate_state(payment.state)
        outcome = (payment.status, payment.failure_code, payment.event_id, payment.processed_at)
        if final is not None:
            assert outcome == final
        elif payment.state.is_final:
            final = outcome
    assert final is not None
    # The gateway is never called for a finished payment (I3).
    assert set(run.charged_while) == {PaymentStatus.PENDING}


@pytest.mark.case("RET-01", "ST-03")
@given(*scenario)
def test_attempts_never_exceed_the_budget(
    decline: bool,
    mode: GatewayFailureMode,
    script: list[int | DeliveryError],
    plan: list[Fault],
) -> None:
    run = drive(decline, mode, script, plan)
    storage = run.worker.storage
    payment = run.history[-1]
    assert payment.process_attempts <= MAX_ATTEMPTS
    assert payment.webhook_attempts <= MAX_ATTEMPTS
    assert payment.webhook_status in {WebhookStatus.DELIVERED, WebhookStatus.DEAD_LETTER}
    assert payment.next_attempt_at is None
    assert (payment.delivered_at is not None) == (payment.webhook_status is WebhookStatus.DELIVERED)
    for kind in (TaskKind.PAYMENT_PROCESS, TaskKind.WEBHOOK_SEND):
        attempts = [r.attempt for r in storage.rows(payment.payment_id, kind)]
        assert attempts == list(range(1, len(attempts) + 1))
        assert len(attempts) <= MAX_ATTEMPTS
    process_dead = storage.rows(payment.payment_id, TaskKind.PAYMENT_DEAD)
    webhook_dead = storage.rows(payment.payment_id, TaskKind.WEBHOOK_DEAD)
    exhausted = payment.failure_code is not None and payment.failure_code.value == (
        "processing_exhausted"
    )
    assert len(process_dead) == int(exhausted)
    assert len(webhook_dead) == int(payment.webhook_status is WebhookStatus.DEAD_LETTER)
    # Every logical attempt is a separate committed decision.
    assert payment.process_attempts == len(
        storage.rows(payment.payment_id, TaskKind.PAYMENT_PROCESS)
    )
    assert payment.webhook_attempts == len(storage.rows(payment.payment_id, TaskKind.WEBHOOK_SEND))


@pytest.mark.case("WH-06")
@given(*scenario)
def test_one_event_one_first_delivery_one_body(
    decline: bool,
    mode: GatewayFailureMode,
    script: list[int | DeliveryError],
    plan: list[Fault],
) -> None:
    run = drive(decline, mode, script, plan)
    payment = run.history[-1]
    sends = run.worker.storage.rows(payment.payment_id, TaskKind.WEBHOOK_SEND)
    assert [r.attempt for r in sends].count(1) == 1
    assert {r.payload["event_id"] for r in sends} == {str(payment.event_id)}
    sent = run.worker.sender.sent
    assert sent
    assert len({s.body for s in sent}) == 1
    assert {s.headers["X-Webhook-Id"] for s in sent} == {str(payment.event_id)}
    assert json.loads(sent[0].body)["event_id"] == str(payment.event_id)
    assert {int(s.headers["X-Webhook-Attempt"]) for s in sent} <= {1, 2, 3}
