"""Create a payment (spec §3.1, §3.3): replay → policy → T1."""

from __future__ import annotations

import hmac
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid7

from payments.adapters.urlpolicy import DestinationForbidden, UrlPolicy
from payments.application.ports import KeyMatch, NewPayment, PaymentRepository
from payments.domain.canonical import CanonicalValue, request_hash
from payments.domain.constants import GATEWAY_DECLINE_DRAW_RANGE, PaymentStatus, TaskKind
from payments.domain.messages import build_envelope
from payments.domain.money import format_amount
from payments.observability import get_logger

log = get_logger("payments.application.create")


class IdempotencyConflict(Exception):
    """The key is taken by a different normalized request. Nothing about it is disclosed."""


class WebhookNotAllowed(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True, slots=True)
class PaymentInput:
    amount: Decimal
    currency: str
    description: str
    metadata: dict[str, CanonicalValue]
    webhook_url: str


@dataclass(frozen=True, slots=True)
class CreateResult:
    payment_id: UUID
    status: PaymentStatus
    created_at: datetime
    replayed: bool


def default_draw() -> int:
    """Uniform 0…9 from the OS CSPRNG; ``0`` means the emulator will decline."""
    return secrets.randbelow(GATEWAY_DECLINE_DRAW_RANGE)


class CreatePayment:
    def __init__(
        self,
        repo: PaymentRepository,
        policy: UrlPolicy,
        *,
        draw: Callable[[], int] = default_draw,
        new_id: Callable[[], UUID] = uuid7,
    ) -> None:
        self._repo = repo
        self._policy = policy
        self._draw = draw
        self._new_id = new_id

    @staticmethod
    def fingerprint(payment: PaymentInput) -> bytes:
        return request_hash(
            amount=format_amount(payment.amount),
            currency=payment.currency,
            description=payment.description,
            metadata=payment.metadata,
            webhook_url=payment.webhook_url,
        )

    @staticmethod
    def _resolve(match: KeyMatch, digest: bytes, *, created: bool) -> CreateResult:
        if not hmac.compare_digest(match.request_hash, digest):
            raise IdempotencyConflict
        return CreateResult(match.payment_id, match.status, match.created_at, replayed=not created)

    async def __call__(self, key: str, payment: PaymentInput, request_id: UUID) -> CreateResult:
        digest = self.fingerprint(payment)
        existing = await self._repo.find_by_key(key)
        if existing is not None:
            # A matching replay wins over the URL policy (spec §3.1).
            return self._resolve(existing, digest, created=False)
        try:
            self._policy.check_syntax(payment.webhook_url)
        except DestinationForbidden as exc:
            raise WebhookNotAllowed(exc.reason) from None
        payment_id = self._new_id()
        task_id = self._new_id()
        payload: dict[str, Any] = build_envelope(
            kind=TaskKind.PAYMENT_PROCESS,
            message_id=str(task_id),
            payment_id=str(payment_id),
            attempt=1,
        ).model_dump(mode="json")
        created, match = await self._repo.create(
            NewPayment(
                payment_id=payment_id,
                idempotency_key=key,
                request_hash=digest,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                metadata=payment.metadata,
                webhook_url=payment.webhook_url,
                simulate_decline=self._draw() == 0,
                request_id=request_id,
                task_id=task_id,
                task_payload=payload,
            )
        )
        result = self._resolve(match, digest, created=created)
        if created:
            log.info("payment.created", payment_id=payment_id, message_id=task_id)
        return result
