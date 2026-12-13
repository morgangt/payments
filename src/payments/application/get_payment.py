from __future__ import annotations

from uuid import UUID

from payments.application.ports import PaymentRecord, PaymentRepository


class PaymentNotFound(Exception):
    pass


class GetPayment:
    def __init__(self, repo: PaymentRepository) -> None:
        self._repo = repo

    async def __call__(self, payment_id: UUID) -> PaymentRecord:
        record = await self._repo.get(payment_id)
        if record is None:
            raise PaymentNotFound
        return record
