"""Stage ``payment.process`` (spec §6.1 steps 3–5, §6.2, §6.3, §4.3; plan task 5.4).

The gateway runs outside any transaction. Then T2: lock the payment, lock the task, re-read and
re-check them, apply :func:`~payments.domain.transitions.decide_process` and insert the next
rows — ``webhook.send`` №1 for a final outcome (exactly once, I4), the next
``payment.process`` after 2 s / 4 s for a technical error, or ``payment.dead`` together with
``webhook.send`` №1 after the third one — then COMMIT. The message is acked only after that.

Only :class:`~payments.domain.errors.GatewayUnavailableBeforeExecution` is a retryable
technical error: it guarantees the operation was not executed. Any other gateway failure has
an unknown result and is left to the handler-error path without a decision.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid7

from payments.application.ports import (
    GatewayRequest,
    PaymentGateway,
    TaskSnapshot,
    WorkerStorage,
)
from payments.application.tasks import TaskOutcome, inspect_task, new_row, settle
from payments.domain.constants import FailureCode, PaymentStatus
from payments.domain.errors import GatewayUnavailableBeforeExecution
from payments.domain.messages import PaymentProcessEnvelope
from payments.domain.transitions import ProcessDecision, ProcessOutcome, TaskVerdict, decide_process
from payments.observability import get_logger

log = get_logger("payments.application.process_payment")

_FINAL_ACTIONS = {
    PaymentStatus.SUCCEEDED: "payment.succeeded",
    PaymentStatus.FAILED: "payment.declined",
}


class ProcessPaymentStage:
    def __init__(
        self,
        storage: WorkerStorage,
        gateway: PaymentGateway,
        *,
        new_id: Callable[[], UUID] = uuid7,
    ) -> None:
        self._storage = storage
        self._gateway = gateway
        self._new_id = new_id

    async def _charge(
        self, envelope: PaymentProcessEnvelope, snapshot: TaskSnapshot
    ) -> ProcessOutcome:
        payment = snapshot.payment
        request = GatewayRequest(
            payment_id=payment.payment_id,
            attempt=envelope.attempt,
            amount=payment.amount,
            currency=payment.currency,
            simulate_decline=payment.simulate_decline,
        )
        try:
            return await self._gateway.charge(request)
        except GatewayUnavailableBeforeExecution:
            return ProcessOutcome.TRANSIENT_ERROR

    async def __call__(
        self, envelope: PaymentProcessEnvelope, snapshot: TaskSnapshot, body_sha256: str
    ) -> TaskOutcome:
        outcome = await self._charge(envelope, snapshot)
        async with self._storage.transaction() as tx:
            locked = await tx.lock_task(snapshot.task.message_id)
            inspection = inspect_task(envelope, locked)
            if locked is None or inspection is not TaskVerdict.PROCEED:
                # Someone else committed first, or the row changed: nothing is written.
                return settle(inspection, envelope, body_sha256)
            decision = decide_process(locked.payment.state, envelope.attempt, outcome)
            event_id = self._new_id() if decision.creates_event else None
            rows = [
                new_row(task, source=locked.task, event_id=event_id, row_id=self._new_id())
                for task in decision.tasks
            ]
            await tx.record_process(locked.task, decision, event_id=event_id, rows=rows)
        self._log(decision, locked, event_id)
        return TaskOutcome.ack("processed", locked.task.message_id)

    @staticmethod
    def _log(decision: ProcessDecision, locked: TaskSnapshot, event_id: UUID | None) -> None:
        fields: dict[str, Any] = {
            "request_id": locked.task.request_id,
            "payment_id": locked.task.payment_id,
            "message_id": locked.task.message_id,
            "attempt": decision.process_attempts,
        }
        if decision.status is PaymentStatus.PENDING:
            log.warning(
                "payment.retry_scheduled",
                delay_seconds=decision.tasks[0].delay_seconds,
                **fields,
            )
        elif decision.failure_code is FailureCode.PROCESSING_EXHAUSTED:
            log.error(
                "payment.exhausted", reason=decision.failure_code, event_id=event_id, **fields
            )
        else:
            log.info(
                _FINAL_ACTIONS[decision.status],
                status=decision.status,
                event_id=event_id,
                **fields,
            )
