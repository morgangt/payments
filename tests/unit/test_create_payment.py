"""CreatePayment unit tests: decline draw and the lost-insert race (spec §3.3, §6.2)."""

from __future__ import annotations

import logging
from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid7

import pytest

from payments.adapters.urlpolicy import UrlPolicy
from payments.application import create_payment as module
from payments.application.create_payment import (
    CreatePayment,
    IdempotencyConflict,
    PaymentInput,
    default_draw,
)
from payments.application.ports import KeyMatch, NewPayment
from payments.domain.constants import (
    GATEWAY_DECLINE_DRAW_RANGE,
    AppEnv,
    PaymentStatus,
    WebhookUrlPolicy,
)

pytestmark = pytest.mark.unit

PAYMENT = PaymentInput(
    amount=Decimal("1500.00"),
    currency="RUB",
    description="",
    metadata={},
    webhook_url="http://webhook-mock:8080/hooks/payments",
)
POLICY = UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.TEST)


class LosingRepository:
    """find_by_key misses, then the INSERT loses the race to a concurrent request."""

    def __init__(self, winner_hash: bytes) -> None:
        self.winner = KeyMatch(
            payment_id=uuid7(),
            request_hash=winner_hash,
            status=PaymentStatus.PENDING,
            created_at=datetime(2026, 12, 11, 12, tzinfo=UTC),
        )
        self.created: list[NewPayment] = []

    async def find_by_key(self, idempotency_key: str) -> KeyMatch | None:
        return None

    async def create(self, payment: NewPayment) -> tuple[bool, KeyMatch]:
        self.created.append(payment)
        return False, self.winner

    async def get(self, payment_id: UUID) -> None:
        return None

    async def ready(self) -> bool:
        return True


@pytest.mark.case("PAY-08")
def test_default_draw_uses_the_csprng(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []

    def fake_randbelow(n: int) -> int:
        calls.append(n)
        return 7

    monkeypatch.setattr(module.secrets, "randbelow", fake_randbelow)
    assert default_draw() == 7
    assert calls == [GATEWAY_DECLINE_DRAW_RANGE] == [10]


@pytest.mark.case("PAY-08")
def test_default_draw_covers_all_values() -> None:
    seen = Counter(default_draw() for _ in range(2000))
    assert set(seen) == set(range(10))


async def test_lost_race_with_same_request_is_a_replay(caplog: pytest.LogCaptureFixture) -> None:
    repo = LosingRepository(CreatePayment.fingerprint(PAYMENT))
    create = CreatePayment(repo, POLICY, draw=lambda: 3)
    with caplog.at_level(logging.INFO):
        result = await create("key-1", PAYMENT, uuid7())
    assert result.replayed
    assert result.payment_id == repo.winner.payment_id
    assert len(repo.created) == 1
    assert not [r for r in caplog.records if r.getMessage() == "payment.created"]


async def test_lost_race_with_other_request_is_a_conflict() -> None:
    repo = LosingRepository(b"\x00" * 32)
    create = CreatePayment(repo, POLICY, draw=lambda: 3)
    with pytest.raises(IdempotencyConflict):
        await create("key-1", PAYMENT, uuid7())


@pytest.mark.parametrize(("draw", "declined"), [(0, True), (1, False), (9, False)])
async def test_only_zero_declines(draw: int, declined: bool) -> None:
    repo = LosingRepository(CreatePayment.fingerprint(PAYMENT))
    await CreatePayment(repo, POLICY, draw=lambda: draw)("key-1", PAYMENT, uuid7())
    assert repo.created[0].simulate_decline is declined
