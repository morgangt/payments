"""Interfaces between use cases and storage. The API never talks to the broker."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Protocol
from uuid import UUID

from payments.adapters.signing import PaymentEvent
from payments.domain.constants import (
    DeliveryError,
    FailureCode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import InvalidTransition
from payments.domain.money import format_amount
from payments.domain.transitions import (
    DeliveryDecision,
    PaymentState,
    ProcessDecision,
    ProcessOutcome,
)


class StorageUnavailable(Exception):
    """The database, pool or a lock/statement timeout prevented the operation (→ 503)."""


class StorageError(Exception):
    """The database rejected the operation for a reason a retry will not fix (→ 500).

    A constraint violation after validation, a missing privilege or a schema that does not
    match the code: a bug or a deployment mistake, not an outage. Carries no driver text.
    """


@dataclass(frozen=True, slots=True)
class NewPayment:
    payment_id: UUID
    idempotency_key: str
    request_hash: bytes
    amount: Decimal
    currency: str
    description: str
    metadata: dict[str, Any]
    webhook_url: str
    simulate_decline: bool
    request_id: UUID
    task_id: UUID
    task_payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class KeyMatch:
    """The row that owns an idempotency key, as seen by a fresh snapshot."""

    payment_id: UUID
    request_hash: bytes
    status: PaymentStatus
    created_at: datetime


@dataclass(frozen=True, slots=True)
class PaymentRecord:
    payment_id: UUID
    amount: Decimal
    currency: str
    description: str
    metadata: dict[str, Any]
    webhook_url: str
    status: PaymentStatus
    failure_code: FailureCode | None
    created_at: datetime
    processed_at: datetime | None
    event_id: UUID | None
    webhook_status: WebhookStatus
    webhook_attempts: int
    next_attempt_at: datetime | None
    delivered_at: datetime | None


class PaymentRepository(Protocol):
    async def find_by_key(self, idempotency_key: str) -> KeyMatch | None: ...

    async def create(self, payment: NewPayment) -> tuple[bool, KeyMatch]:
        """T1: insert payment and the first task, or return the concurrent winner.

        Returns ``(True, match)`` when this call created the payment.
        """
        ...

    async def get(self, payment_id: UUID) -> PaymentRecord | None: ...

    async def ready(self) -> bool:
        """Database reachable and the schema revision is the expected one."""
        ...


# A technical failure is not a value: it can only be expressed by raising
# GatewayUnavailableBeforeExecution, so the stage cannot mistake it for a business result.
type GatewayOutcome = Literal[ProcessOutcome.SUCCEEDED, ProcessOutcome.DECLINED]


@dataclass(frozen=True, slots=True)
class GatewayRequest:
    """One ``payment.process`` attempt as seen by the gateway (spec §6.2).

    ``simulate_decline`` is the draw stored in T1. Amount and currency are what a real
    provider would need; the emulator must not derive the outcome from them. Description,
    metadata and request headers are deliberately absent.
    """

    payment_id: UUID
    attempt: int
    amount: Decimal
    currency: str
    simulate_decline: bool


class PaymentGateway(Protocol):
    async def charge(self, request: GatewayRequest) -> GatewayOutcome:
        """Run the operation outside any transaction.

        Returns ``SUCCEEDED`` or ``DECLINED`` (a final business result). Raises
        :class:`~payments.domain.errors.GatewayUnavailableBeforeExecution` when the gateway
        is known not to have executed the operation, so the stage may be retried.
        """
        ...


# --- worker -------------------------------------------------------------------------------
#
# The handler (spec §6.1) reads a task without locks (step 2), runs the external action outside
# any transaction (step 3) and then commits its decision in one short transaction (steps 4–5):
# T2 for ``payment.process``, T3 for ``webhook.send``. The ports below describe exactly those
# operations; all SQL lives in the PostgreSQL implementation.


class StorageConflict(Exception):
    """A conditional UPDATE matched no row or a constraint rejected the write.

    Under the row locks of :meth:`WorkerTransaction.lock_task` this means a bug, not a race:
    the transaction is rolled back and the message is left unacknowledged.
    """


@dataclass(frozen=True, slots=True)
class StoredTask:
    """One ``outbox`` row as the handler sees it.

    ``available_in_future`` is ``available_at > now()`` evaluated by the database clock in the
    same statement; Python never compares timestamps (spec §2.2, "Часы").
    """

    message_id: UUID
    payment_id: UUID
    kind: TaskKind
    attempt: int
    payload: Mapping[str, Any]
    request_id: UUID
    handled: bool
    available_in_future: bool


@dataclass(frozen=True, slots=True)
class StoredPayment:
    """The ``payments`` columns the worker needs. Description and metadata are not read."""

    payment_id: UUID
    amount: Decimal
    currency: str
    webhook_url: str = field(repr=False)
    simulate_decline: bool = field(repr=False)
    status: PaymentStatus
    failure_code: FailureCode | None
    process_attempts: int
    processed_at: datetime | None
    event_id: UUID | None
    webhook_status: WebhookStatus
    webhook_attempts: int
    next_attempt_at: datetime | None
    delivered_at: datetime | None

    @property
    def state(self) -> PaymentState:
        return PaymentState(
            status=self.status,
            failure_code=self.failure_code,
            process_attempts=self.process_attempts,
            webhook_status=self.webhook_status,
            webhook_attempts=self.webhook_attempts,
            has_event=self.event_id is not None and self.processed_at is not None,
            has_schedule=self.next_attempt_at is not None,
            is_delivered=self.delivered_at is not None,
        )

    def event(self) -> PaymentEvent:
        """The single client event of the final outcome, built only from stored fields (§7.1)."""
        if (
            self.status is PaymentStatus.PENDING
            or self.event_id is None
            or self.processed_at is None
        ):
            raise InvalidTransition("payment has no final outcome")
        return PaymentEvent(
            event_id=self.event_id,
            payment_id=self.payment_id,
            amount=format_amount(self.amount),
            currency=self.currency,
            status=self.status,
            failure_code=self.failure_code,
            processed_at=self.processed_at,
        )


@dataclass(frozen=True, slots=True)
class TaskSnapshot:
    task: StoredTask
    payment: StoredPayment


@dataclass(frozen=True, slots=True)
class NewOutboxRow:
    """A row to insert with ``available_at = publish_after = now() + delay_seconds``.

    ``payload`` is a validated envelope whose ids, kind and attempt equal the row's own
    (Appendix D, ``ck_payload_ids``). ``request_id`` is copied from the task that caused it.
    """

    message_id: UUID
    payment_id: UUID
    kind: TaskKind
    attempt: int
    delay_seconds: int
    payload: Mapping[str, Any]
    request_id: UUID


class WorkerTransaction(Protocol):
    """One short transaction of the handler (T2 or T3). Nothing here waits on the network."""

    async def lock_task(self, message_id: UUID) -> TaskSnapshot | None:
        """Lock ``payments`` then ``outbox`` with ``FOR UPDATE`` and re-read both (§6.1 step 4).

        The order payment → task is the consumer's half of the global lock order; the
        publisher only ever locks ``outbox``. Returns ``None`` if the task does not exist.
        """
        ...

    async def record_process(
        self,
        task: StoredTask,
        decision: ProcessDecision,
        *,
        event_id: UUID | None,
        rows: Sequence[NewOutboxRow],
    ) -> None:
        """Apply a ``payment.process`` decision (§4.3), all in this transaction.

        Conditional ``UPDATE payments ... WHERE status = 'pending' AND process_attempts =
        attempt - 1``: status, failure code, ``process_attempts``, ``webhook_status``; when
        ``decision.creates_event`` also ``event_id`` and ``processed_at = now()``, which are
        never overwritten afterwards; ``next_attempt_at`` equals the ``available_at`` of the new
        ``webhook.send`` row. Sets ``handled_at = now()`` on the task, inserts ``rows`` and,
        when one of them is ready at once, issues ``NOTIFY outbox_ready`` (delivered on COMMIT).
        Raises :class:`StorageConflict` when the conditional UPDATE matches nothing.
        """
        ...

    async def record_delivery(
        self, task: StoredTask, decision: DeliveryDecision, *, rows: Sequence[NewOutboxRow]
    ) -> None:
        """Apply a ``webhook.send`` decision (§4.3), all in this transaction.

        Conditional ``UPDATE payments ... WHERE webhook_status IN ('scheduled', 'retry') AND
        webhook_attempts = attempt - 1``: ``webhook_status``, ``webhook_attempts``,
        ``last_webhook_error`` (cleared on success), ``delivered_at = now()`` on success,
        ``next_attempt_at`` = ``available_at`` of the next ``webhook.send`` row or ``NULL``.
        The outcome columns of the payment are not touched. Sets ``handled_at`` on the task,
        inserts ``rows`` (the next attempt or ``webhook.dead``) and notifies as above.
        Raises :class:`StorageConflict` when the conditional UPDATE matches nothing.
        """
        ...


class WorkerStorage(Protocol):
    """Database access of the handler. Every method raises :class:`StorageUnavailable` when
    the database cannot answer; that is never a property of the message."""

    async def load_task(self, message_id: UUID) -> TaskSnapshot | None:
        """Step 2 of §6.1: read the task and its payment in one snapshot, without locks."""
        ...

    def transaction(self) -> AbstractAsyncContextManager[WorkerTransaction, None]:
        """Open T2/T3. Leaving the block normally commits; an exception rolls back.

        A failed or unconfirmed COMMIT raises :class:`StorageUnavailable` from the exit, so the
        caller never acknowledges a decision that may not be durable (§6.1 step 5).
        """
        ...


class DeliveryAttempt(Protocol):
    """Result of one HTTP call; satisfied by ``http_transport.DeliveryResult``."""

    @property
    def status_code(self) -> int | None: ...

    @property
    def error(self) -> DeliveryError | None: ...


class WebhookSender(Protocol):
    async def deliver(self, url: str, body: bytes, headers: Mapping[str, str]) -> DeliveryAttempt:
        """One POST. Checks the URL policy and the resolved addresses before connecting, never
        follows redirects and never raises for HTTP, network or policy failures (§7.2)."""
        ...
