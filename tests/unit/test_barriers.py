"""The test barriers themselves (``tests/barriers.py``): both ends in one process, no infra.

The fault suite trusts them to stop a child exactly where asked and nowhere else; these
checks pin that down without a worker.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, cast
from uuid import uuid7

import pytest
from aio_pika.abc import AbstractIncomingMessage
from sqlalchemy.ext.asyncio import AsyncEngine

from payments.application.ports import GatewayRequest
from payments.domain.constants import GATEWAY_FAILURE_MODE, GatewayFailureMode
from payments.domain.transitions import ProcessOutcome
from payments.worker import main as worker_main
from payments.worker import subscriber as subscriber_module
from tests.barriers import (
    ADDRESS_ENV,
    ARMED_ENV,
    GATEWAY_MODE_ENV,
    BarrierBroken,
    BarrierClient,
    BarrierDelivery,
    BarrierGateway,
    BarrierOutboxStore,
    Barriers,
    BarrierStorage,
    Point,
    barrier_server,
    install,
)

pytestmark = pytest.mark.unit


@dataclass
class ThisProcess:
    """The client reports ``os.getpid()``; here both ends live in the test process."""

    pid: int = os.getpid()
    returncode: int | None = None


@pytest.fixture
async def server() -> AsyncIterator[Barriers]:
    async with barrier_server() as barriers:
        yield barriers


def client(server: Barriers, *armed: Point) -> BarrierClient:
    return BarrierClient.from_env(server.env(*armed))


async def test_an_unarmed_point_passes_without_a_parent() -> None:
    barriers = BarrierClient.from_env({})
    await asyncio.wait_for(barriers.reach(Point.ACK, message_id="m"), 1)


def test_armed_points_need_an_address() -> None:
    with pytest.raises(ValueError, match="address"):
        BarrierClient.from_env({ARMED_ENV: "ack"})
    with pytest.raises(ValueError, match="nowhere"):
        BarrierClient.from_env({ADDRESS_ENV: "127.0.0.1:1", ARMED_ENV: "nowhere"})


async def test_the_child_waits_until_released(server: Barriers) -> None:
    reached = asyncio.create_task(client(server, Point.ACK).reach(Point.ACK, message_id="m"))
    hit = await server.hit(Point.ACK, ThisProcess(), message_id="m")
    assert (hit.point, hit.info) == (Point.ACK, {"message_id": "m"})
    await asyncio.sleep(0.05)
    assert not reached.done()
    await hit.release()
    await asyncio.wait_for(reached, 1)


async def test_other_tasks_at_the_point_pass_and_other_points_stay_held(
    server: Barriers,
) -> None:
    barriers = client(server, Point.GATEWAY, Point.T2_AFTER_COMMIT)
    wanted = asyncio.create_task(server.hit(Point.T2_AFTER_COMMIT, ThisProcess(), attempt=2))
    first = asyncio.create_task(barriers.reach(Point.T2_AFTER_COMMIT, attempt=1))
    await asyncio.wait_for(first, 1)  # same point, another attempt: released on the way
    held = asyncio.create_task(barriers.reach(Point.GATEWAY, attempt=2))
    second = asyncio.create_task(barriers.reach(Point.T2_AFTER_COMMIT, attempt=2))
    hit = await asyncio.wait_for(wanted, 1)
    assert not held.done()
    assert not second.done()
    gateway = await server.hit(Point.GATEWAY, ThisProcess())
    assert gateway.info == {"attempt": 2}
    await server.pass_through()  # nothing pending is affected, the hits taken are the test's
    assert not held.done()
    await gateway.release()
    await hit.release()
    await asyncio.wait_for(asyncio.gather(held, second), 1)
    # After pass_through nothing stops any more.
    await asyncio.wait_for(barriers.reach(Point.GATEWAY, attempt=3), 1)


async def test_a_cancelled_wait_is_seen_as_abandoned(server: Barriers) -> None:
    reached = asyncio.create_task(client(server, Point.ACK).reach(Point.ACK))
    hit = await server.hit(Point.ACK, ThisProcess())
    reached.cancel()
    await hit.abandoned(seconds=1)
    with pytest.raises(asyncio.CancelledError):
        await reached


async def test_still_waiting_is_not_abandoned(server: Barriers) -> None:
    reached = asyncio.create_task(client(server, Point.ACK).reach(Point.ACK))
    hit = await server.hit(Point.ACK, ThisProcess())
    with pytest.raises(AssertionError, match="still waits"):
        await hit.abandoned(seconds=0.1)
    reached.cancel()


async def test_no_answer_breaks_the_barrier(server: Barriers) -> None:
    reached = asyncio.create_task(client(server, Point.ACK).reach(Point.ACK))
    hit = await server.hit(Point.ACK, ThisProcess())
    hit.close()
    with pytest.raises(BarrierBroken):
        await asyncio.wait_for(reached, 1)


async def test_a_wait_is_bounded_and_says_what_is_pending(server: Barriers) -> None:
    held = asyncio.create_task(client(server, Point.GATEWAY).reach(Point.GATEWAY, attempt=1))
    with pytest.raises(
        AssertionError, match=r"no ack \{\}; pending \[\"gateway:\{'attempt': 1\}\"\]"
    ):
        await server.hit(Point.ACK, ThisProcess(), seconds=0.3)
    with pytest.raises(AssertionError, match="exited before ack"):
        await server.hit(Point.ACK, ThisProcess(returncode=-9))
    await server.pass_through()
    await asyncio.wait_for(held, 1)


async def test_hits_of_a_killed_process_are_dropped(server: Barriers) -> None:
    reached = asyncio.create_task(client(server, Point.ACK).reach(Point.ACK))
    with pytest.raises(AssertionError, match="no ack"):
        await server.hit(Point.ACK, ThisProcess(pid=os.getpid() + 1), seconds=0.2)
    with pytest.raises(BarrierBroken):
        await asyncio.wait_for(reached, 1)


@pytest.mark.parametrize(
    ("env", "mode"),
    [
        ({}, GATEWAY_FAILURE_MODE),
        ({GATEWAY_MODE_ENV: "declined"}, GatewayFailureMode.DECLINED),
        ({GATEWAY_MODE_ENV: "transient"}, GatewayFailureMode.TRANSIENT),
    ],
    ids=["default", "declined", "transient"],
)
async def test_install_returns_the_emulator_factory_in_the_mode_of_the_environment(
    server: Barriers,
    monkeypatch: pytest.MonkeyPatch,
    env: dict[str, str],
    mode: GatewayFailureMode,
) -> None:
    barriers = client(server, Point.GATEWAY)

    gateway = install(barriers, monkeypatch, env)()

    assert isinstance(gateway, BarrierGateway)
    assert gateway.mode is mode
    # The emulator's wait is the gateway barrier of the client given to install().
    request = GatewayRequest(uuid7(), 1, Decimal("10.00"), "RUB", simulate_decline=False)
    charged = asyncio.create_task(gateway.charge(request))
    hit = await server.hit(
        Point.GATEWAY, ThisProcess(), payment_id=str(request.payment_id), attempt=1
    )
    assert not charged.done()
    await hit.release()
    assert await asyncio.wait_for(charged, 1) is ProcessOutcome.SUCCEEDED


def test_install_rejects_an_unknown_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="sometimes"):
        install(BarrierClient.from_env({}), monkeypatch, {GATEWAY_MODE_ENV: "sometimes"})


# What install() replaces, read by name: the worker's composition root imports them without
# re-exporting them.
_REPLACED = (
    (worker_main, "PgWorkerStorage"),
    (worker_main, "OutboxStore"),
    (subscriber_module, "RabbitDelivery"),
)


def _replaced() -> list[Any]:
    return [getattr(module, name) for module, name in _REPLACED]


def test_install_wraps_the_worker_components_until_the_patch_is_undone() -> None:
    originals = _replaced()
    engine = cast(AsyncEngine, object())  # stored, never connected
    raw = cast(AbstractIncomingMessage, object())
    with pytest.MonkeyPatch.context() as patch:
        install(BarrierClient.from_env({}), patch, {})

        storage, outbox_store, delivery = _replaced()
        assert isinstance(storage(engine), BarrierStorage)
        assert isinstance(outbox_store(engine, lease_seconds=15), BarrierOutboxStore)
        assert isinstance(delivery(raw), BarrierDelivery)

    assert _replaced() == originals
