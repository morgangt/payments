"""The test barriers themselves (``tests/barriers.py``): both ends in one process, no infra.

The fault suite trusts them to stop a child exactly where asked and nowhere else; these
checks pin that down without a worker.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass

import pytest

from tests.barriers import (
    ADDRESS_ENV,
    ARMED_ENV,
    BarrierBroken,
    BarrierClient,
    Barriers,
    Point,
    barrier_server,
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
