"""Interfaces between use cases and storage. The API never talks to the broker."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Protocol
from uuid import UUID

from payments.domain.constants import FailureCode, PaymentStatus, WebhookStatus
from payments.domain.transitions import ProcessOutcome


class StorageUnavailable(Exception):
    """The database, pool or a lock/statement timeout prevented the operation (→ 503)."""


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
