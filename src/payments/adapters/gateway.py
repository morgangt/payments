"""Payment gateway emulator (spec §1.2, §6.2, invariant of §4.3 on stored outcomes).

The outcome is drawn once in T1 (``secrets.randbelow(10)``, see
:func:`payments.application.create_payment.default_draw`) and stored as
``simulate_decline``. The emulator only reads that flag, so a redelivery after a crash, a
stage retry or a duplicate message always reproduces the same result. Nothing the client
sends (amount, metadata, headers) can influence it.

``GATEWAY_FAILURE_MODE`` defines what the negative draw means:

* ``declined`` (default) — a final business refusal, ``failed / declined``;
* ``transient`` — :class:`GatewayUnavailableBeforeExecution` on every attempt; the stage
  is retried on the §6.3 schedule and ends with ``processing_exhausted``.

The mode is a domain constant, not a setting (spec §8.2): it can only be replaced through
the constructor in tests.

Every call waits a random 2–5 s without blocking the event loop. Randomness and sleep are
injected so tests run instantly and can hit both bounds.
"""

from __future__ import annotations

import asyncio
import secrets
from collections.abc import Awaitable, Callable
from typing import Final

from payments.application.ports import GatewayOutcome, GatewayRequest
from payments.domain.constants import (
    GATEWAY_FAILURE_MODE,
    GATEWAY_MAX_DELAY_SECONDS,
    GATEWAY_MIN_DELAY_SECONDS,
    MAX_ATTEMPTS,
    GatewayFailureMode,
)
from payments.domain.errors import GatewayUnavailableBeforeExecution
from payments.domain.transitions import ProcessOutcome
from payments.observability import get_logger

type Sleep = Callable[[float], Awaitable[None]]
type RandBelow = Callable[[int], int]

log = get_logger("payments.adapters.gateway")

_MS_PER_SECOND: Final = 1000
_MIN_DELAY_MS: Final = round(GATEWAY_MIN_DELAY_SECONDS * _MS_PER_SECOND)
_MAX_DELAY_MS: Final = round(GATEWAY_MAX_DELAY_SECONDS * _MS_PER_SECOND)
# randbelow(n) yields 0…n-1; +1 makes the upper bound reachable.
DELAY_CHOICES: Final = _MAX_DELAY_MS - _MIN_DELAY_MS + 1
# Distinct actions so a gateway refusal is never confused with broker or delivery trouble
# (spec §7.3).
_ACTIONS: Final[dict[GatewayOutcome, str]] = {
    ProcessOutcome.SUCCEEDED: "gateway.approved",
    ProcessOutcome.DECLINED: "gateway.declined",
}


def emulated_outcome(simulate_decline: bool, mode: GatewayFailureMode) -> GatewayOutcome:
    """Pure decision: the stored draw and the mode, nothing else.

    Raises :class:`GatewayUnavailableBeforeExecution` for a negative draw in ``transient``.
    """
    if not simulate_decline:
        return ProcessOutcome.SUCCEEDED
    if mode is GatewayFailureMode.DECLINED:
        return ProcessOutcome.DECLINED
    raise GatewayUnavailableBeforeExecution("emulated gateway outage")


def delay_seconds(randbelow: RandBelow) -> float:
    """Uniform delay in ``[2, 5]`` seconds with millisecond resolution, both bounds included."""
    offset = randbelow(DELAY_CHOICES)
    if not 0 <= offset < DELAY_CHOICES:
        raise ValueError("delay draw out of range")
    return (_MIN_DELAY_MS + offset) / _MS_PER_SECOND


class EmulatedGateway:
    """:class:`~payments.application.ports.PaymentGateway` backed by the stored draw."""

    def __init__(
        self,
        *,
        mode: GatewayFailureMode = GATEWAY_FAILURE_MODE,
        sleep: Sleep = asyncio.sleep,
        randbelow: RandBelow = secrets.randbelow,
    ) -> None:
        # Coerce so a plain string from a test fixture cannot silently become "transient".
        self._mode = GatewayFailureMode(mode)
        self._sleep = sleep
        self._randbelow = randbelow

    @property
    def mode(self) -> GatewayFailureMode:
        return self._mode

    async def charge(self, request: GatewayRequest) -> GatewayOutcome:
        if not 1 <= request.attempt <= MAX_ATTEMPTS:
            raise ValueError("unexpected process attempt")
        delay = delay_seconds(self._randbelow)
        await self._sleep(delay)
        try:
            outcome = emulated_outcome(request.simulate_decline, self._mode)
        except GatewayUnavailableBeforeExecution:
            log.warning(
                "gateway.unavailable",
                payment_id=request.payment_id,
                attempt=request.attempt,
                delay_seconds=delay,
                reason=self._mode,
            )
            raise
        log.info(
            _ACTIONS[outcome],
            payment_id=request.payment_id,
            attempt=request.attempt,
            delay_seconds=delay,
            status=outcome,
        )
        return outcome
