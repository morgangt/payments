from __future__ import annotations

import asyncio
import dataclasses
import inspect
import io
import json
import logging
import secrets
from collections.abc import Iterator
from decimal import Decimal
from typing import Any, get_args
from uuid import UUID, uuid7

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.adapters.gateway import (
    DELAY_CHOICES,
    EmulatedGateway,
    delay_seconds,
    emulated_outcome,
)
from payments.adapters.urlpolicy import UrlPolicy
from payments.application.create_payment import CreatePayment, PaymentInput
from payments.application.ports import GatewayOutcome, GatewayRequest, PaymentGateway
from payments.domain.constants import (
    GATEWAY_DECLINE_DRAW_RANGE,
    GATEWAY_FAILURE_MODE,
    GATEWAY_MAX_DELAY_SECONDS,
    GATEWAY_MIN_DELAY_SECONDS,
    MAX_ATTEMPTS,
    MOCK_WEBHOOK_URL,
    AppEnv,
    Currency,
    FailureCode,
    GatewayFailureMode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
    WebhookUrlPolicy,
)
from payments.domain.errors import GatewayUnavailableBeforeExecution
from payments.domain.transitions import PaymentState, ProcessOutcome, decide_process
from payments.observability import JsonFormatter
from payments.settings import ApiSettings, WorkerSettings
from tests.fakes import FakeRepository

pytestmark = pytest.mark.unit

MODES = list(GatewayFailureMode)
PAYMENT_ID = UUID("3689ca50-7e13-44c9-85d8-42779f371ac0")
# Distinctive digits so a leak into the log is easy to spot.
AMOUNT = Decimal("987654.32")


class FakeClock:
    """Monotonic clock advanced only by the emulator's sleep; records every pause."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def fixed(offset: int) -> Any:
    def randbelow(n: int) -> int:
        assert n == DELAY_CHOICES
        return offset

    return randbelow


def request(
    *,
    simulate_decline: bool,
    attempt: int = 1,
    amount: Decimal = AMOUNT,
    currency: str = Currency.RUB,
    payment_id: UUID = PAYMENT_ID,
) -> GatewayRequest:
    return GatewayRequest(payment_id, attempt, amount, currency, simulate_decline)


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


@pytest.fixture
def stream() -> Iterator[io.StringIO]:
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(JsonFormatter("test"))
    root = logging.getLogger()
    old_handlers, old_level = root.handlers[:], root.level
    root.handlers[:] = [handler]
    root.setLevel(logging.DEBUG)
    try:
        yield buffer
    finally:
        root.handlers[:] = old_handlers
        root.setLevel(old_level)


def entries(buffer: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in buffer.getvalue().splitlines()]


# --- PAY-01: every draw value in both modes ---------------------------------------------


async def stored_request(value: int) -> GatewayRequest:
    """Run T1 with a fixed draw and build the gateway request from the stored row."""
    repo = FakeRepository()
    create = CreatePayment(
        repo, UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.TEST), draw=lambda: value
    )
    payment = PaymentInput(AMOUNT, Currency.RUB, "order", {}, MOCK_WEBHOOK_URL)
    await create("draw-key", payment, uuid7())
    [row] = repo.inserted
    return GatewayRequest(row.payment_id, 1, row.amount, row.currency, row.simulate_decline)


@pytest.mark.case("PAY-01")
@pytest.mark.parametrize("mode", MODES)
async def test_all_ten_draw_values(mode: GatewayFailureMode) -> None:
    # simulate_decline comes from the real T1 mapping, not from a copy of the rule.
    stored = [await stored_request(value) for value in range(GATEWAY_DECLINE_DRAW_RANGE)]
    assert [r.simulate_decline for r in stored] == [True] + [False] * 9
    results = [await outcome_or_error(gateway(mode), r) for r in stored]
    assert results.count(ProcessOutcome.SUCCEEDED) == 9
    negative = (
        ProcessOutcome.DECLINED
        if mode is GatewayFailureMode.DECLINED
        else ProcessOutcome.TRANSIENT_ERROR
    )
    assert results.count(negative) == 1
    assert results[0] is negative


@pytest.mark.case("PAY-01")
def test_pure_decision_table() -> None:
    for mode in MODES:
        assert emulated_outcome(False, mode) is ProcessOutcome.SUCCEEDED
    assert emulated_outcome(True, GatewayFailureMode.DECLINED) is ProcessOutcome.DECLINED
    with pytest.raises(GatewayUnavailableBeforeExecution):
        emulated_outcome(True, GatewayFailureMode.TRANSIENT)


@pytest.mark.case("PAY-01")
async def test_declined_is_a_final_business_result() -> None:
    initial = PaymentState(PaymentStatus.PENDING, None, 0, WebhookStatus.NOT_READY, 0, False)
    outcome = await gateway(GatewayFailureMode.DECLINED).charge(request(simulate_decline=True))
    decision = decide_process(initial, 1, outcome)
    assert decision.status is PaymentStatus.FAILED
    assert decision.failure_code is FailureCode.DECLINED
    assert [t.kind for t in decision.tasks] == [TaskKind.WEBHOOK_SEND]


def test_default_mode_is_declined() -> None:
    assert GATEWAY_FAILURE_MODE is GatewayFailureMode.DECLINED
    assert EmulatedGateway().mode is GatewayFailureMode.DECLINED


def test_production_wiring_uses_real_sleep_and_csprng() -> None:
    defaults = {k: p.default for k, p in inspect.signature(EmulatedGateway).parameters.items()}
    assert defaults == {
        "mode": GATEWAY_FAILURE_MODE,
        "sleep": asyncio.sleep,
        "randbelow": secrets.randbelow,
    }


@pytest.mark.parametrize("env_name", ["GATEWAY_FAILURE_MODE", "gateway_failure_mode"])
def test_mode_is_not_a_setting(monkeypatch: pytest.MonkeyPatch, env_name: str) -> None:
    """Spec §8.2: a domain constant replaced only through DI, never from the environment."""
    monkeypatch.setenv(env_name, GatewayFailureMode.TRANSIENT)
    for model in (ApiSettings, WorkerSettings):
        prefix = str(model.model_config.get("env_prefix", ""))
        for name, info in model.model_fields.items():
            names = [prefix + name, info.alias, info.validation_alias, info.serialization_alias]
            assert not any("gateway" in str(n).lower() for n in names if n is not None)
        settings = model()
        assert not settings.model_extra
        assert not hasattr(settings, "gateway_failure_mode")
    assert EmulatedGateway().mode is GatewayFailureMode.DECLINED


def test_port_result_excludes_technical_failure() -> None:
    assert set(get_args(GatewayOutcome.__value__)) == {
        ProcessOutcome.SUCCEEDED,
        ProcessOutcome.DECLINED,
    }


def test_mode_accepts_enum_value_and_rejects_unknown() -> None:
    assert EmulatedGateway(mode="transient").mode is GatewayFailureMode.TRANSIENT  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="flaky"):
        EmulatedGateway(mode="flaky")  # type: ignore[arg-type]


# --- PAY-02: delay ------------------------------------------------------------------------


@pytest.mark.case("PAY-02")
@pytest.mark.parametrize(
    ("offset", "expected"),
    [
        (0, GATEWAY_MIN_DELAY_SECONDS),
        (1, 2.001),
        (DELAY_CHOICES - 2, 4.999),
        (DELAY_CHOICES - 1, GATEWAY_MAX_DELAY_SECONDS),
    ],
)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("simulate_decline", [False, True])
async def test_delay_bounds_with_fake_clock(
    offset: int, expected: float, mode: GatewayFailureMode, simulate_decline: bool
) -> None:
    clock = FakeClock()
    gw = gateway(mode, clock, offset)
    await outcome_or_error(gw, request(simulate_decline=simulate_decline))
    assert clock.sleeps == [expected]
    assert GATEWAY_MIN_DELAY_SECONDS <= clock.now <= GATEWAY_MAX_DELAY_SECONDS


@pytest.mark.case("PAY-02")
def test_delay_range_is_two_to_five_seconds_in_ms_steps() -> None:
    assert (GATEWAY_MIN_DELAY_SECONDS, GATEWAY_MAX_DELAY_SECONDS) == (2.0, 5.0)
    assert DELAY_CHOICES == 3001
    assert delay_seconds(fixed(0)) == 2.0
    assert delay_seconds(fixed(DELAY_CHOICES - 1)) == 5.0


@pytest.mark.case("PAY-02")
@pytest.mark.parametrize("offset", [-1, DELAY_CHOICES, 10**9])
async def test_out_of_range_delay_draw_is_rejected_before_anything(offset: int) -> None:
    clock = FakeClock()
    with pytest.raises(ValueError, match="delay draw"):
        await gateway(GatewayFailureMode.DECLINED, clock, offset).charge(
            request(simulate_decline=False)
        )
    assert clock.sleeps == []


@pytest.mark.case("PAY-02")
async def test_wait_is_asynchronous() -> None:
    """Two calls overlap: the first one's pause does not block the event loop."""
    release = asyncio.Event()
    started: list[float] = []

    async def sleep(seconds: float) -> None:
        started.append(seconds)
        await release.wait()

    gw = EmulatedGateway(sleep=sleep, randbelow=fixed(0))
    tasks = [asyncio.create_task(gw.charge(request(simulate_decline=False))) for _ in range(2)]
    while len(started) < 2:
        await asyncio.sleep(0)
    assert not any(t.done() for t in tasks)
    release.set()
    assert await asyncio.gather(*tasks) == [ProcessOutcome.SUCCEEDED] * 2


async def test_cancellation_during_pause_propagates_without_outcome(
    stream: io.StringIO,
) -> None:
    entered = asyncio.Event()

    async def forever(_seconds: float) -> None:
        entered.set()
        await asyncio.Event().wait()

    gw = EmulatedGateway(sleep=forever, randbelow=fixed(0))
    task = asyncio.create_task(gw.charge(request(simulate_decline=False)))
    await asyncio.wait_for(entered.wait(), timeout=1)
    assert not task.done()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert entries(stream) == []


# --- attempts and replays -------------------------------------------------------------------


@pytest.mark.parametrize("attempt", range(1, MAX_ATTEMPTS + 1))
async def test_every_stage_attempt_is_accepted(attempt: int) -> None:
    out = await gateway(GatewayFailureMode.DECLINED).charge(
        request(simulate_decline=False, attempt=attempt)
    )
    assert out is ProcessOutcome.SUCCEEDED


@pytest.mark.parametrize("attempt", [-1, 0, MAX_ATTEMPTS + 1, 100])
async def test_impossible_attempt_is_rejected_before_the_call(attempt: int) -> None:
    clock = FakeClock()
    with pytest.raises(ValueError, match="attempt"):
        await gateway(GatewayFailureMode.DECLINED, clock).charge(
            request(simulate_decline=False, attempt=attempt)
        )
    assert clock.sleeps == []


@pytest.mark.case("PAY-01")
async def test_transient_fails_every_attempt_and_exhausts_the_stage() -> None:
    """The draw is not re-rolled: three attempts, three identical errors (spec §6.2)."""
    gw = gateway(GatewayFailureMode.TRANSIENT)
    state = PaymentState(PaymentStatus.PENDING, None, 0, WebhookStatus.NOT_READY, 0, False)
    kinds: list[list[TaskKind]] = []
    for attempt in range(1, MAX_ATTEMPTS + 1):
        req = request(simulate_decline=True, attempt=attempt)
        with pytest.raises(GatewayUnavailableBeforeExecution):
            await gw.charge(req)
        decision = decide_process(state, attempt, ProcessOutcome.TRANSIENT_ERROR)
        kinds.append([t.kind for t in decision.tasks])
        state = PaymentState(
            decision.status,
            decision.failure_code,
            decision.process_attempts,
            decision.webhook_status,
            0,
            decision.creates_event,
            has_schedule=decision.webhook_status is WebhookStatus.SCHEDULED,
        )
    assert state.status is PaymentStatus.FAILED
    assert state.failure_code is FailureCode.PROCESSING_EXHAUSTED
    assert kinds == [
        [TaskKind.PAYMENT_PROCESS],
        [TaskKind.PAYMENT_PROCESS],
        [TaskKind.PAYMENT_DEAD, TaskKind.WEBHOOK_SEND],
    ]


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("simulate_decline", [False, True])
async def test_replay_reproduces_the_outcome(
    mode: GatewayFailureMode, simulate_decline: bool
) -> None:
    gw = EmulatedGateway(mode=mode, sleep=FakeClock().sleep)  # real CSPRNG for the delay
    req = request(simulate_decline=simulate_decline)
    first = await outcome_or_error(gw, req)
    for _ in range(20):
        assert await outcome_or_error(gw, req) is first
        assert await outcome_or_error(gateway(mode, offset=7), req) is first


# --- PAY-08: the client cannot choose the outcome -----------------------------------------


@pytest.mark.case("PAY-08")
def test_request_carries_no_client_controlled_extras() -> None:
    names = {f.name for f in dataclasses.fields(GatewayRequest)}
    assert names == {"payment_id", "attempt", "amount", "currency", "simulate_decline"}


@pytest.mark.case("PAY-08")
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("simulate_decline", [False, True])
@pytest.mark.parametrize(
    "amount", [Decimal("0.01"), Decimal("1.00"), Decimal("13.13"), Decimal("999999999999.99")]
)
@pytest.mark.parametrize("currency", list(Currency))
async def test_amount_and_currency_do_not_change_outcome(
    mode: GatewayFailureMode, simulate_decline: bool, amount: Decimal, currency: Currency
) -> None:
    baseline = await outcome_or_error(gateway(mode), request(simulate_decline=simulate_decline))
    req = request(simulate_decline=simulate_decline, amount=amount, currency=currency)
    assert await outcome_or_error(gateway(mode), req) is baseline


requests = st.builds(
    GatewayRequest,
    payment_id=st.uuids(),
    attempt=st.integers(1, MAX_ATTEMPTS),
    amount=st.decimals(min_value=Decimal("0.01"), max_value=Decimal("999999999999.99"), places=2),
    currency=st.sampled_from(list(Currency)),
    simulate_decline=st.booleans(),
)


@pytest.mark.case("PAY-08")
@pytest.mark.property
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


# --- logs (spec §7.3) -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("mode", "simulate_decline", "action", "level"),
    [
        (GatewayFailureMode.DECLINED, False, "gateway.approved", "INFO"),
        (GatewayFailureMode.TRANSIENT, False, "gateway.approved", "INFO"),
        (GatewayFailureMode.DECLINED, True, "gateway.declined", "INFO"),
        (GatewayFailureMode.TRANSIENT, True, "gateway.unavailable", "WARNING"),
    ],
)
async def test_log_is_distinct_and_safe(
    stream: io.StringIO,
    mode: GatewayFailureMode,
    simulate_decline: bool,
    action: str,
    level: str,
) -> None:
    payment_id = uuid7()
    req = request(simulate_decline=simulate_decline, attempt=2, payment_id=payment_id)
    await outcome_or_error(gateway(mode, offset=1500), req)
    [entry] = entries(stream)
    assert entry["action"] == action
    assert entry["level"] == level
    assert entry["payment_id"] == str(payment_id)
    assert entry["attempt"] == 2
    assert entry["delay_seconds"] == 3.5
    assert "frames" not in entry
    raw = stream.getvalue()
    for forbidden in ("987654", "RUB", "amount", "currency", "simulate_decline"):
        assert forbidden not in raw
