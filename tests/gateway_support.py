"""Helpers shared by the unit and property tests of the emulated gateway (spec §6.2)."""

from __future__ import annotations

from collections.abc import Callable

from payments.adapters.gateway import DELAY_CHOICES, EmulatedGateway
from payments.application.ports import GatewayRequest, PaymentGateway
from payments.domain.constants import GatewayFailureMode
from payments.domain.errors import GatewayUnavailableBeforeExecution
from payments.domain.transitions import ProcessOutcome

MODES = list(GatewayFailureMode)


class FakeClock:
    """Monotonic clock advanced only by the emulator's sleep; records every pause."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def fixed(offset: int) -> Callable[[int], int]:
    def randbelow(n: int) -> int:
        assert n == DELAY_CHOICES
        return offset

    return randbelow


def gateway(
    mode: GatewayFailureMode, clock: FakeClock | None = None, offset: int = 0
) -> EmulatedGateway:
    return EmulatedGateway(mode=mode, sleep=(clock or FakeClock()).sleep, randbelow=fixed(offset))


async def outcome_or_error(gw: PaymentGateway, req: GatewayRequest) -> ProcessOutcome:
    """What the ``payment.process`` stage feeds into ``decide_process``."""
    try:
        return await gw.charge(req)
    except GatewayUnavailableBeforeExecution:
        return ProcessOutcome.TRANSIENT_ERROR
