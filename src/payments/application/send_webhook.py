"""Stage ``webhook.send`` (spec §7.1, §7.2, §6.3, §4.3; plan task 6.1).

The event body is built only from stored, immutable fields and serialized canonically, so it
is byte-identical for every attempt of the event; the timestamp and the signature are computed
anew for each call. The transport checks the URL policy and every resolved address before each
attempt (a forbidden destination ends locally as ``destination_forbidden``), never follows
redirects and counts only 2xx as success.

After the call, T3: lock the payment, lock the task, re-read and re-check them, apply
:func:`~payments.domain.transitions.decide_delivery` — ``delivered``, ``retry`` with the next
``webhook.send`` after 2 s / 4 s, or ``dead_letter`` with ``webhook.dead`` after the third
failure — and COMMIT. If the process dies between a 2xx and the COMMIT, the same attempt is
repeated with the same event; the receiver deduplicates by ``event_id`` (§6.3).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any, Final
from uuid import UUID, uuid7

from payments.adapters.signing import event_body, sign, webhook_headers
from payments.application.ports import TaskSnapshot, WebhookSender, WorkerStorage
from payments.application.tasks import TaskOutcome, inspect_task, new_row, settle
from payments.domain.constants import WebhookStatus
from payments.domain.messages import WebhookSendEnvelope
from payments.domain.transitions import TaskVerdict, decide_delivery
from payments.observability import get_logger

log = get_logger("payments.application.send_webhook")

SECRET_BYTES: Final = 32


class SendWebhookStage:
    def __init__(
        self,
        storage: WorkerStorage,
        sender: WebhookSender,
        secret: bytes,
        *,
        clock: Callable[[], float] = time.time,
        new_id: Callable[[], UUID] = uuid7,
    ) -> None:
        if len(secret) != SECRET_BYTES:
            raise ValueError("webhook secret must be 32 bytes")
        self._storage = storage
        self._sender = sender
        self._secret = secret
        self._clock = clock
        self._new_id = new_id

    async def __call__(
        self, envelope: WebhookSendEnvelope, snapshot: TaskSnapshot, body_sha256: str
    ) -> TaskOutcome:
        payment = snapshot.payment
        event = payment.event()
        body = event_body(event)
        timestamp = int(self._clock())
        headers = webhook_headers(
            event_id=event.event_id,
            attempt=envelope.attempt,
            timestamp=timestamp,
            signature=sign(self._secret, timestamp, body),
        )
        result = await self._sender.deliver(payment.webhook_url, body, headers)
        async with self._storage.transaction() as tx:
            locked = await tx.lock_task(snapshot.task.message_id)
            inspection = inspect_task(envelope, locked)
            if locked is None or inspection is not TaskVerdict.PROCEED:
                return settle(inspection, envelope, body_sha256)
            decision = decide_delivery(locked.payment.state, envelope.attempt, result.error)
            rows = [
                new_row(task, source=locked.task, event_id=event.event_id, row_id=self._new_id())
                for task in decision.tasks
            ]
            await tx.record_delivery(locked.task, decision, rows=rows)
        fields: dict[str, Any] = {
            "request_id": locked.task.request_id,
            "payment_id": locked.task.payment_id,
            "message_id": locked.task.message_id,
            "event_id": event.event_id,
            "attempt": decision.webhook_attempts,
        }
        if decision.delivered:
            log.info("webhook.delivered", http_status=result.status_code, **fields)
        elif decision.webhook_status is WebhookStatus.RETRY:
            log.warning(
                "webhook.retry_scheduled",
                error_code=result.error,
                delay_seconds=decision.tasks[0].delay_seconds,
                **fields,
            )
        else:
            log.error("webhook.dead_letter", error_code=result.error, **fields)
        return TaskOutcome.ack(decision.webhook_status.value, locked.task.message_id)
