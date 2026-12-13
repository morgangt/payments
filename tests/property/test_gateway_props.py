"""Emulated gateway: the outcome is a function of the stored draw and the mode (spec §6.2)."""

from __future__ import annotations

import asyncio
import dataclasses
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.adapters.gateway import DELAY_CHOICES
from payments.application.ports import GatewayRequest
from payments.domain.constants import (
    GATEWAY_MAX_DELAY_SECONDS,
    GATEWAY_MIN_DELAY_SECONDS,
    MAX_ATTEMPTS,
    Currency,
    GatewayFailureMode,
)
from payments.domain.transitions import ProcessOutcome
from tests.unit.test_gateway import MODES, FakeClock, gateway, outcome_or_error

pytestmark = pytest.mark.property

requests = st.builds(
    GatewayRequest,
    payment_id=st.uuids(),
    attempt=st.integers(1, MAX_ATTEMPTS),
    amount=st.decimals(min_value=Decimal("0.01"), max_value=Decimal("999999999999.99"), places=2),
    currency=st.sampled_from(list(Currency)),
    simulate_decline=st.booleans(),
)


@pytest.mark.case("PAY-08")
@given(
    first=requests,
    second=requests,
    mode=st.sampled_from(MODES),
    offsets=st.tuples(st.integers(0, DELAY_CHOICES - 1), st.integers(0, DELAY_CHOICES - 1)),
)
def test_outcome_depends_only_on_draw_and_mode(
    first: GatewayRequest,
    second: GatewayRequest,
    mode: GatewayFailureMode,
    offsets: tuple[int, int],
) -> None:
    """Any two attempts with the same stored draw agree, whatever else differs."""
    second = dataclasses.replace(second, simulate_decline=first.simulate_decline)
    clock = FakeClock()

    async def both() -> list[ProcessOutcome]:
        return [
            await outcome_or_error(gateway(mode, clock, offset), req)
            for req, offset in zip((first, second), offsets, strict=True)
        ]

    got = asyncio.run(both())
    expected = (
        ProcessOutcome.SUCCEEDED
        if not first.simulate_decline
        else ProcessOutcome.DECLINED
        if mode is GatewayFailureMode.DECLINED
        else ProcessOutcome.TRANSIENT_ERROR
    )
    assert got == [expected, expected]
    assert len(clock.sleeps) == 2
    assert all(GATEWAY_MIN_DELAY_SECONDS <= d <= GATEWAY_MAX_DELAY_SECONDS for d in clock.sleeps)
