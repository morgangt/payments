"""Handle one message from ``payments.new`` (spec §6.1; plan tasks 5.3, 5.4, 6.1).

:class:`ProcessTask` is what the single subscriber calls for every delivery. It

1. validates the raw body (size, JSON, version, schema) and the AMQP properties against it;
2. loads the stored task and its payment and checks that the message *is* that task;
3. acks a handled or stale duplicate, quarantines an unknown, inconsistent or premature task
   without any external call;
4. otherwise runs the stage (``payment.process`` or ``webhook.send``), which commits its
   decision before returning.

It never raises for a business result. A body or properties that fail step 1 are quarantined
at once (``invalid_envelope``, ``unsupported_version`` or ``oversize``, without any id). So is
a body on which the validator itself breaks (``MemoryError``, a bug in the parser): such a body
has no trusted ``message_id`` to count failures by, and a retry would block the queue head;
it goes to the DLQ as ``invalid_envelope`` with its hash, not through the poison counter as
``handler_error``. Database trouble is ``RETRY`` (never a quarantine: an unreachable database
says nothing about the message, MQ-08); an unexpected error after validation is
``HANDLER_ERROR`` and left to the subscriber's poison counter. See
:class:`~payments.application.tasks.Disposition` for what each outcome requires.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Final
from uuid import UUID

from payments.application.ports import StorageUnavailable, WorkerStorage
from payments.application.process_payment import ProcessPaymentStage
from payments.application.send_webhook import SendWebhookStage
from payments.application.tasks import TaskOutcome, inspect_task, settle
from payments.domain.constants import QuarantineReason
from payments.domain.messages import (
    EnvelopeRejected,
    PaymentProcessEnvelope,
    WorkEnvelope,
    body_sha256,
    parse_work_envelope,
)
from payments.domain.transitions import TaskVerdict
from payments.observability import get_logger

log = get_logger("payments.application.process_task")

CONTENT_TYPE: Final = "application/json"


@dataclass(frozen=True, slots=True)
class IncomingMessage:
    """One delivery as received: raw bytes and the AMQP properties, all of them untrusted."""

    body: bytes = field(repr=False)
    message_id: str | None
    correlation_id: str | None
    type: str | None
    content_type: str | None


def _properties_match(message: IncomingMessage, envelope: WorkEnvelope) -> bool:
    """§5.2: ``message_id = outbox.id``, ``correlation_id = payment_id``, ``type = kind``."""
    return all(
        (
            message.message_id == envelope.message_id,
            message.correlation_id == envelope.payment_id,
            message.type == envelope.kind,
            message.content_type == CONTENT_TYPE,
        )
    )


def _validate(message: IncomingMessage) -> WorkEnvelope:
    envelope = parse_work_envelope(message.body)
    if not _properties_match(message, envelope):
        raise EnvelopeRejected(QuarantineReason.INVALID_ENVELOPE)
    return envelope


def _reject(reason: QuarantineReason, digest: str) -> TaskOutcome:
    """The body or its properties cannot be trusted: quarantine without naming any id."""
    log.error("task.quarantined", reason=reason)
    return TaskOutcome.quarantined(reason, digest)


class ProcessTask:
    def __init__(
        self,
        storage: WorkerStorage,
        payment_stage: ProcessPaymentStage,
        webhook_stage: SendWebhookStage,
    ) -> None:
        self._storage = storage
        self._payment_stage = payment_stage
        self._webhook_stage = webhook_stage

    async def __call__(self, message: IncomingMessage) -> TaskOutcome:
        digest = body_sha256(message.body)
        try:
            envelope = _validate(message)
        except EnvelopeRejected as exc:
            return _reject(exc.reason, digest)
        except Exception:  # noqa: BLE001
            # A body that breaks validation itself is untrusted and has no id to count failures
            # by; a retry would block the queue forever, so it is quarantined as malformed.
            log.error("task.validation_error", exc=True)  # noqa: TRY400
            return _reject(QuarantineReason.INVALID_ENVELOPE, digest)
        message_id = UUID(envelope.message_id)
        try:
            return await self._handle(envelope, digest)
        except StorageUnavailable:
            log.warning("task.storage_unavailable", message_id=message_id)
            return TaskOutcome.retry(message_id)
        except Exception:  # noqa: BLE001
            # Nothing was committed; the subscriber counts the failure and decides (§6.1).
            log.error("task.handler_error", exc=True, message_id=message_id)  # noqa: TRY400
            return TaskOutcome.handler_error(digest, message_id)

    async def _handle(self, envelope: WorkEnvelope, digest: str) -> TaskOutcome:
        snapshot = await self._storage.load_task(UUID(envelope.message_id))
        inspection = inspect_task(envelope, snapshot)
        if snapshot is None or inspection is not TaskVerdict.PROCEED:
            return settle(inspection, envelope, digest)
        if isinstance(envelope, PaymentProcessEnvelope):
            return await self._payment_stage(envelope, snapshot, digest)
        return await self._webhook_stage(envelope, snapshot, digest)
