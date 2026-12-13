"""In-memory test doubles. Never imported by runtime code."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from payments.application.ports import (
    KeyMatch,
    NewPayment,
    PaymentRecord,
    StorageUnavailable,
)
from payments.domain.constants import PaymentStatus, WebhookStatus


@dataclass
class FakeRepository:
    """Mimics T1 semantics: unique key, payment and first task inserted together."""

    payments: dict[UUID, PaymentRecord] = field(default_factory=dict)
    keys: dict[str, tuple[UUID, bytes]] = field(default_factory=dict)
    tasks: list[dict[str, Any]] = field(default_factory=list)
    inserted: list[NewPayment] = field(default_factory=list)
    unavailable: bool = False
    is_ready: bool = True
    now: datetime = field(default_factory=lambda: datetime(2026, 12, 11, 12, 0, tzinfo=UTC))
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def _check(self) -> None:
        if self.unavailable:
            raise StorageUnavailable

    def _match(self, key: str) -> KeyMatch | None:
        found = self.keys.get(key)
        if found is None:
            return None
        payment_id, digest = found
        record = self.payments[payment_id]
        return KeyMatch(payment_id, digest, record.status, record.created_at)

    async def find_by_key(self, idempotency_key: str) -> KeyMatch | None:
        self._check()
        return self._match(idempotency_key)

    async def create(self, payment: NewPayment) -> tuple[bool, KeyMatch]:
        self._check()
        async with self._lock:
            existing = self._match(payment.idempotency_key)
            if existing is not None:
                return False, existing
            self.inserted.append(payment)
            self.keys[payment.idempotency_key] = (payment.payment_id, payment.request_hash)
            self.payments[payment.payment_id] = PaymentRecord(
                payment_id=payment.payment_id,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                metadata=payment.metadata,
                webhook_url=payment.webhook_url,
                status=PaymentStatus.PENDING,
                failure_code=None,
                created_at=self.now,
                processed_at=None,
                event_id=None,
                webhook_status=WebhookStatus.NOT_READY,
                webhook_attempts=0,
                next_attempt_at=None,
                delivered_at=None,
            )
            self.tasks.append({"id": payment.task_id, "payload": payment.task_payload})
            match = self._match(payment.idempotency_key)
            assert match is not None
            return True, match

    async def get(self, payment_id: UUID) -> PaymentRecord | None:
        self._check()
        return self.payments.get(payment_id)

    async def ready(self) -> bool:
        self._check()
        return self.is_ready

    def finish(self, payment_id: UUID, **changes: Any) -> None:
        self.payments[payment_id] = replace(self.payments[payment_id], **changes)
