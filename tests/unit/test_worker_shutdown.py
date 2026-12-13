"""Worker supervisor with fake components (spec §8.4, §6.1 step 6; OPS-07 in-process part).

The real process and a real SIGTERM are in ``test_worker_lifecycle_process.py``.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import os
import signal
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any, NoReturn

import pytest

from payments.settings import WorkerSettings
from payments.worker import shutdown
from payments.worker.shutdown import (
    CANCEL_SECONDS,
    CLOSE_BUDGET_SECONDS,
    MAX_SHUTDOWN_SECONDS,
    STOP_BUDGET_SECONDS,
    TEARDOWN_SECONDS,
    ExitCode,
    Supervisor,
    run_supervised,
    run_worker,
)

pytestmark = pytest.mark.unit

LOGGER = "payments.worker.shutdown"


@dataclass
class Fake:
    """A component with one message in flight once stopped, for ``drain`` seconds."""

    name: str
    journal: list[str]
    drain: float = 0.0
    run_error: Exception | None = None
    stop_error: Exception | None = None
    stop_delay: float = 0.0
    returns_early: bool = False
    ignores_cancel: float = 0.0
    started: asyncio.Event = field(default_factory=asyncio.Event)
    _stopped: asyncio.Event = field(default_factory=asyncio.Event)

    async def run(self) -> None:
        self.started.set()
        try:
            if self.run_error is not None:
                raise self.run_error
            if self.returns_early:
                return
            await self._stopped.wait()
            await asyncio.sleep(self.drain)
            self.journal.append(f"{self.name}.ack")
        except asyncio.CancelledError:
            # The in-flight message is left unacknowledged: the channel close requeues it.
            self.journal.append(f"{self.name}.cancelled")
            if self.ignores_cancel:
                await asyncio.sleep(self.ignores_cancel)
                self.journal.append(f"{self.name}.late")
            raise

    async def stop(self) -> None:
        self.journal.append(f"{self.name}.stop")
        try:
            await asyncio.sleep(self.stop_delay)
        except asyncio.CancelledError:
            if self.ignores_cancel:
                await asyncio.sleep(self.ignores_cancel)
            raise
        if self.stop_error is not None:
            raise self.stop_error
        self._stopped.set()


def actions(caplog: pytest.LogCaptureFixture) -> list[tuple[str, dict[str, Any]]]:
    return [(r.getMessage(), getattr(r, "fields", {})) for r in caplog.records if r.name == LOGGER]


def closer(
    journal: list[str], name: str, error: Exception | None = None, delay: float = 0.0
) -> Any:
    async def close() -> None:
        await asyncio.sleep(delay)
        journal.append(f"close.{name}")
        if error is not None:
            raise error

    return close


@pytest.fixture(autouse=True)
def _logs(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger=LOGGER)


async def started(*fakes: Fake) -> None:
    async with asyncio.timeout(1):
        for fake in fakes:
            await fake.started.wait()


# --- configuration --------------------------------------------------------------------------


@pytest.mark.parametrize("seconds", [0.0, -1.0, float("nan")])
def test_shutdown_seconds_must_be_positive(seconds: float) -> None:
    with pytest.raises(ValueError, match="shutdown_seconds"):
        Supervisor(seconds)


def test_component_names_are_unique() -> None:
    supervisor = Supervisor(1)
    journal: list[str] = []
    supervisor.add("subscriber", Fake("subscriber", journal).run)
    with pytest.raises(ValueError, match="already registered"):
        supervisor.add("subscriber", Fake("subscriber", journal).run)


def test_worst_case_fits_the_compose_grace_period() -> None:
    # stop_grace_period is 30 s (spec §8.2); the whole stop must end before Docker's SIGKILL.
    worst = MAX_SHUTDOWN_SECONDS + CANCEL_SECONDS + CLOSE_BUDGET_SECONDS + TEARDOWN_SECONDS
    assert worst <= STOP_BUDGET_SECONDS < 30
    WorkerSettings(shutdown_seconds=MAX_SHUTDOWN_SECONDS)
    with pytest.raises(ValueError, match="shutdown_seconds"):
        WorkerSettings(shutdown_seconds=MAX_SHUTDOWN_SECONDS + 0.1)


# --- graceful stop --------------------------------------------------------------------------


async def test_stop_order_drain_and_close(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []
    subscriber = Fake("subscriber", journal, drain=0.02)
    publisher = Fake("publisher", journal)
    supervisor = Supervisor(5)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    supervisor.add("publisher", publisher.run, stop=publisher.stop)
    supervisor.on_close("db", closer(journal, "db"))
    supervisor.on_close("broker", closer(journal, "broker"))
    task = asyncio.create_task(supervisor.run())
    await started(subscriber, publisher)
    assert journal == []
    supervisor.request_stop("test")
    assert await task is ExitCode.OK
    # Receiving stops first; the message in flight is acknowledged after the publisher
    # has already stopped; resources close last, in reverse order.
    assert journal == [
        "subscriber.stop",
        "publisher.stop",
        "publisher.ack",
        "subscriber.ack",
        "close.broker",
        "close.db",
    ]
    logged = actions(caplog)
    assert ("worker.started", {"count": 2}) in logged
    assert ("worker.shutdown_requested", {"reason": "test"}) in logged
    assert ("worker.component_stopped", {"component": "subscriber"}) in logged
    assert logged[-1] == ("worker.stopped", {"exit_code": 0})


@pytest.mark.case("OPS-07")
async def test_in_flight_work_finishes_within_the_deadline() -> None:
    journal: list[str] = []
    subscriber = Fake("subscriber", journal, drain=0.2)
    supervisor = Supervisor(2)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    task = asyncio.create_task(supervisor.run())
    await started(subscriber)
    supervisor.request_stop()
    assert await task is ExitCode.OK
    assert journal == ["subscriber.stop", "subscriber.ack"]


@pytest.mark.case("OPS-07")
async def test_work_past_the_deadline_is_cancelled_without_ack(
    caplog: pytest.LogCaptureFixture,
) -> None:
    journal: list[str] = []
    subscriber = Fake("subscriber", journal, drain=60)
    supervisor = Supervisor(0.1)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    supervisor.on_close("broker", closer(journal, "broker"))
    task = asyncio.create_task(supervisor.run())
    await started(subscriber)
    began = time.monotonic()
    supervisor.request_stop()
    assert await task is ExitCode.OK
    assert time.monotonic() - began < 0.1 + CANCEL_SECONDS
    assert journal == ["subscriber.stop", "subscriber.cancelled", "close.broker"]
    assert "subscriber.ack" not in journal
    logged = actions(caplog)
    assert ("worker.shutdown_deadline", {"component": "subscriber"}) in logged
    assert ("worker.component_cancelled", {"component": "subscriber"}) in logged


async def test_component_without_stop_is_cancelled_at_once() -> None:
    journal: list[str] = []
    listen = Fake("listen", journal)
    subscriber = Fake("subscriber", journal, drain=0.05)
    supervisor = Supervisor(5)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    supervisor.add("listen", listen.run)
    task = asyncio.create_task(supervisor.run())
    await started(listen, subscriber)
    supervisor.request_stop()
    assert await task is ExitCode.OK
    assert journal.index("listen.cancelled") < journal.index("subscriber.ack")


async def test_second_request_skips_the_rest_of_the_drain(
    caplog: pytest.LogCaptureFixture,
) -> None:
    journal: list[str] = []
    subscriber = Fake("subscriber", journal, drain=60)
    supervisor = Supervisor(20)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    task = asyncio.create_task(supervisor.run())
    await started(subscriber)
    supervisor.request_stop("SIGTERM")
    await asyncio.sleep(0.05)
    began = time.monotonic()
    supervisor.request_stop("SIGINT")
    assert await task is ExitCode.OK
    assert time.monotonic() - began < CANCEL_SECONDS
    assert journal == ["subscriber.stop", "subscriber.cancelled"]
    assert ("worker.shutdown_forced", {"reason": "SIGINT"}) in actions(caplog)


async def test_stop_requested_before_start() -> None:
    journal: list[str] = []
    early = Fake("publisher", journal, returns_early=True)
    supervisor = Supervisor(1)
    supervisor.add("publisher", early.run, stop=early.stop)
    supervisor.request_stop()
    # The component returns together with the request: a stop, not a failure.
    assert await supervisor.run() is ExitCode.OK


async def test_no_components() -> None:
    supervisor = Supervisor(1)
    supervisor.request_stop()
    assert await supervisor.run() is ExitCode.OK


async def test_stop_that_hangs_is_cancelled_at_the_deadline() -> None:
    journal: list[str] = []
    publisher = Fake("publisher", journal, stop_delay=60)
    supervisor = Supervisor(0.05)
    supervisor.add("publisher", publisher.run, stop=publisher.stop)
    task = asyncio.create_task(supervisor.run())
    await started(publisher)
    supervisor.request_stop()
    assert await task is ExitCode.OK
    assert journal == ["publisher.stop", "publisher.cancelled"]


# --- failures -------------------------------------------------------------------------------


async def test_crashed_component_stops_the_whole_worker(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []
    subscriber = Fake("subscriber", journal, run_error=RuntimeError("amqp://u:secret@h"))
    publisher = Fake("publisher", journal, drain=0.01)
    supervisor = Supervisor(5)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    supervisor.add("publisher", publisher.run, stop=publisher.stop)
    supervisor.on_close("broker", closer(journal, "broker"))
    assert await supervisor.run() is ExitCode.FAILED
    # No half-alive worker: the publisher is stopped gracefully, resources are closed.
    assert journal == ["publisher.stop", "publisher.ack", "close.broker"]
    failed = [r for r in caplog.records if r.getMessage() == "worker.component_failed"]
    assert len(failed) == 1
    assert getattr(failed[0], "fields", {}) == {
        "component": "subscriber",
        "reason": "raised",
        "error_code": "RuntimeError",
    }
    assert not failed[0].exc_info  # the class name only
    assert "secret" not in caplog.text
    logged = actions(caplog)
    assert ("worker.shutdown_on_failure", {"reason": "component_failed"}) in logged
    assert logged[-1] == ("worker.stopped", {"exit_code": 1})


async def test_component_that_returns_on_its_own_is_a_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    journal: list[str] = []
    publisher = Fake("publisher", journal, returns_early=True)
    subscriber = Fake("subscriber", journal)
    supervisor = Supervisor(5)
    supervisor.add("publisher", publisher.run, stop=publisher.stop)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    assert await supervisor.run() is ExitCode.FAILED
    assert journal == ["subscriber.stop", "subscriber.ack"]
    assert ("worker.component_failed", {"component": "publisher", "reason": "returned"}) in (
        actions(caplog)
    )


async def test_component_cancelled_by_someone_else_is_a_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    journal: list[str] = []

    async def cancelled_from_inside() -> None:
        raise asyncio.CancelledError  # e.g. a library cancelling its own task

    subscriber = Fake("subscriber", journal)
    supervisor = Supervisor(5)
    supervisor.add("publisher", cancelled_from_inside)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    assert await supervisor.run() is ExitCode.FAILED
    assert journal == ["subscriber.stop", "subscriber.ack"]
    logged = actions(caplog)
    assert (
        "worker.component_failed",
        {"component": "publisher", "reason": "cancelled", "error_code": "CancelledError"},
    ) in logged
    assert ("worker.shutdown_on_failure", {"reason": "component_failed"}) in logged
    assert logged[-1] == ("worker.stopped", {"exit_code": 1})


async def test_foreign_cancellation_while_draining_is_a_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    journal: list[str] = []
    victim = Fake("subscriber", journal, drain=60)
    supervisor = Supervisor(20)
    supervisor.add("subscriber", victim.run, stop=victim.stop)
    task = asyncio.create_task(supervisor.run())
    await started(victim)
    (component,) = [t for t in asyncio.all_tasks() if t.get_name() == "subscriber"]
    supervisor.request_stop()
    await asyncio.sleep(0.02)
    component.cancel()  # not the supervisor's doing
    assert await task is ExitCode.FAILED
    assert (
        "worker.component_failed",
        {"component": "subscriber", "reason": "cancelled", "error_code": "CancelledError"},
    ) in actions(caplog)


async def test_cancellation_by_the_supervisor_is_not_a_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    journal: list[str] = []
    listen = Fake("listen", journal)
    supervisor = Supervisor(5)
    supervisor.add("listen", listen.run)  # stopped by cancellation
    task = asyncio.create_task(supervisor.run())
    await started(listen)
    supervisor.request_stop()
    assert await task is ExitCode.OK
    assert ("worker.component_cancelled", {"component": "listen"}) in actions(caplog)


async def test_signal_after_a_failure_does_not_wait() -> None:
    journal: list[str] = []
    crashing = Fake("publisher", journal, run_error=RuntimeError("boom"))
    subscriber = Fake("subscriber", journal, drain=60)
    supervisor = Supervisor(20)
    supervisor.add("publisher", crashing.run)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    task = asyncio.create_task(supervisor.run())
    await started(subscriber)
    await asyncio.sleep(0.05)
    began = time.monotonic()
    supervisor.request_stop("SIGTERM")
    assert await task is ExitCode.FAILED
    assert time.monotonic() - began < CANCEL_SECONDS
    assert journal == ["subscriber.stop", "subscriber.cancelled"]


async def test_failure_while_draining(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []
    failing = Fake("subscriber", journal)

    async def run_then_fail() -> None:
        await failing.run()
        raise RuntimeError("after stop")

    supervisor = Supervisor(5)
    supervisor.add("subscriber", run_then_fail, stop=failing.stop)
    task = asyncio.create_task(supervisor.run())
    await started(failing)
    supervisor.request_stop()
    assert await task is ExitCode.FAILED
    assert (
        "worker.component_failed",
        {"component": "subscriber", "reason": "raised", "error_code": "RuntimeError"},
    ) in actions(caplog)


async def test_failing_stop_cancels_the_component(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []
    subscriber = Fake("subscriber", journal, stop_error=RuntimeError("channel gone"))
    supervisor = Supervisor(20)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    task = asyncio.create_task(supervisor.run())
    await started(subscriber)
    began = time.monotonic()
    supervisor.request_stop()
    assert await task is ExitCode.FAILED
    assert time.monotonic() - began < 1  # not the 20 s deadline
    assert journal == ["subscriber.stop", "subscriber.cancelled"]
    assert (
        "worker.component_stop_failed",
        {"component": "subscriber", "error_code": "RuntimeError"},
    ) in actions(caplog)


async def test_component_ignoring_cancellation_is_abandoned(
    caplog: pytest.LogCaptureFixture,
) -> None:
    journal: list[str] = []
    stubborn = Fake("subscriber", journal, drain=60, ignores_cancel=0.3)
    stuck_stop = Fake("publisher", journal, stop_delay=60, ignores_cancel=0.3)
    supervisor = Supervisor(0.05, cancel_seconds=0.05)
    supervisor.add("subscriber", stubborn.run, stop=stubborn.stop)
    supervisor.add("publisher", stuck_stop.run, stop=stuck_stop.stop)
    task = asyncio.create_task(supervisor.run())
    await started(stubborn, stuck_stop)
    supervisor.request_stop()
    assert await task is ExitCode.FAILED
    logged = actions(caplog)
    assert ("worker.component_abandoned", {"component": "subscriber"}) in logged
    assert ("worker.component_abandoned", {"component": "publisher"}) in logged
    await asyncio.sleep(0.4)  # let the stubborn tasks end before the loop moves on
    assert "subscriber.late" in journal


async def test_cancelled_supervisor_cancels_components_and_closes() -> None:
    journal: list[str] = []
    subscriber = Fake("subscriber", journal, drain=60)
    supervisor = Supervisor(20)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    supervisor.on_close("broker", closer(journal, "broker"))
    task = asyncio.create_task(supervisor.run())
    await started(subscriber)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert journal == ["subscriber.cancelled", "close.broker"]


async def test_cancelled_during_drain_cancels_the_stoppers() -> None:
    journal: list[str] = []
    publisher = Fake("publisher", journal, stop_delay=60)
    supervisor = Supervisor(20)
    supervisor.add("publisher", publisher.run, stop=publisher.stop)
    task = asyncio.create_task(supervisor.run())
    await started(publisher)
    supervisor.request_stop()
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert journal == ["publisher.stop", "publisher.cancelled"]


# --- closing --------------------------------------------------------------------------------


async def test_failed_closer_does_not_skip_the_next(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []
    supervisor = Supervisor(1)
    supervisor.on_close("db", closer(journal, "db"))
    supervisor.on_close("broker", closer(journal, "broker", OSError("amqp://u:secret@h")))
    supervisor.request_stop()
    assert await supervisor.run() is ExitCode.OK
    assert journal == ["close.broker", "close.db"]
    assert (
        "worker.close_failed",
        {"component": "broker", "error_code": "OSError"},
    ) in actions(caplog)
    assert "secret" not in caplog.text


async def test_each_closer_is_bounded_and_the_next_still_runs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    journal: list[str] = []
    supervisor = Supervisor(1, close_seconds=0.05)
    supervisor.on_close("db", closer(journal, "db"))
    supervisor.on_close("broker", closer(journal, "broker", delay=60))
    supervisor.request_stop()
    began = time.monotonic()
    assert await supervisor.run() is ExitCode.OK
    assert time.monotonic() - began < 1
    assert journal == ["close.db"]
    assert ("worker.close_timeout", {"component": "broker"}) in actions(caplog)


async def test_closing_has_a_total_budget(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []
    supervisor = Supervisor(1, close_seconds=0.05, close_budget_seconds=0.08)
    supervisor.on_close("db", closer(journal, "db", delay=60))
    supervisor.on_close("http", closer(journal, "http", delay=60))
    supervisor.on_close("broker", closer(journal, "broker", delay=60))
    supervisor.request_stop()
    began = time.monotonic()
    assert await supervisor.run() is ExitCode.OK
    assert time.monotonic() - began < 0.5
    logged = actions(caplog)
    assert ("worker.close_timeout", {"component": "broker"}) in logged
    assert ("worker.close_timeout", {"component": "http"}) in logged
    assert ("worker.close_skipped", {"component": "db"}) in logged
    await asyncio.sleep(0)  # let the cancelled closers end


async def test_reserved_share_of_the_budget_outlives_hanging_closers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # A broker that is down eats every closer's timeout; the pool still gets its share.
    journal: list[str] = []
    supervisor = Supervisor(1, close_seconds=0.05, close_budget_seconds=0.08)
    supervisor.on_close("db", closer(journal, "db"), reserve=0.04)
    supervisor.on_close("http", closer(journal, "http", delay=60))
    supervisor.on_close("broker", closer(journal, "broker", delay=60))
    supervisor.request_stop()
    began = time.monotonic()
    assert await supervisor.run() is ExitCode.OK
    assert time.monotonic() - began < 0.5
    assert journal == ["close.db"]
    logged = actions(caplog)
    assert ("worker.close_timeout", {"component": "broker"}) in logged
    assert ("worker.close_skipped", {"component": "http"}) in logged
    await asyncio.sleep(0)  # let the cancelled closers end


@pytest.mark.parametrize(
    ("reserves", "reserve"),
    [((), -0.1), ((), 1.1), ((1.0,), 0.6), ((0.5, 0.5), 0.6)],
    ids=["negative", "over_one_closer", "over_the_budget", "over_the_budget_in_total"],
)
def test_reserve_is_bounded(reserves: tuple[float, ...], reserve: float) -> None:
    supervisor = Supervisor(1, close_seconds=1.0, close_budget_seconds=1.5)
    for index, earlier in enumerate(reserves):
        supervisor.on_close(f"c{index}", closer([], "c"), reserve=earlier)
    with pytest.raises(ValueError, match="reserve"):
        supervisor.on_close("db", closer([], "db"), reserve=reserve)


def test_reserves_may_fill_the_budget_exactly() -> None:
    supervisor = Supervisor(1, close_seconds=1.0, close_budget_seconds=1.5)
    supervisor.on_close("db", closer([], "db"), reserve=1.0)
    supervisor.on_close("amqp", closer([], "amqp"), reserve=0.5)


async def test_closer_cancelled_from_inside(caplog: pytest.LogCaptureFixture) -> None:
    async def close() -> None:
        raise asyncio.CancelledError

    supervisor = Supervisor(1)
    supervisor.on_close("broker", close)
    supervisor.request_stop()
    assert await supervisor.run() is ExitCode.OK
    assert (
        "worker.close_failed",
        {"component": "broker", "error_code": "CancelledError"},
    ) in actions(caplog)


# --- signals --------------------------------------------------------------------------------


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
async def test_signal_starts_the_graceful_stop(
    signum: signal.Signals, caplog: pytest.LogCaptureFixture
) -> None:
    journal: list[str] = []
    subscriber = Fake("subscriber", journal, drain=0.01)
    supervisor = Supervisor(5)
    supervisor.add("subscriber", subscriber.run, stop=subscriber.stop)
    task = asyncio.create_task(supervisor.run())
    await started(subscriber)
    os.kill(os.getpid(), signum)
    async with asyncio.timeout(2):
        assert await task is ExitCode.OK
    assert journal == ["subscriber.stop", "subscriber.ack"]
    assert ("worker.shutdown_requested", {"reason": signum.name}) in actions(caplog)
    # The handlers are gone with the supervisor.
    assert signal.getsignal(signal.SIGTERM) == signal.SIG_DFL


# --- shapes of the real components ----------------------------------------------------------


def test_cancel_after_stop_needs_a_stop() -> None:
    supervisor = Supervisor(1)
    with pytest.raises(ValueError, match="needs a stop"):
        supervisor.add("subscriber", Fake("subscriber", []).run, cancel_after_stop=True)


class LoopWithRequestStop:
    """Shaped like ``Publisher``: a synchronous ``request_stop``, ``run`` returns by itself."""

    def __init__(self, journal: list[str]) -> None:
        self.journal = journal
        self.started = asyncio.Event()
        self._stop = asyncio.Event()

    def request_stop(self) -> None:
        self.journal.append("publisher.request_stop")
        self._stop.set()

    async def run(self) -> None:
        self.started.set()
        await self._stop.wait()
        await asyncio.sleep(0.02)  # the row in flight
        self.journal.append("publisher.published")


@dataclass
class Consumption:
    journal: list[str]
    consuming: bool = True

    async def stop(self) -> None:
        # basic.cancel, then FastStream waits for the handler in flight.
        self.consuming = False
        self.journal.append("consumption.stop")
        await asyncio.sleep(0.02)
        self.journal.append("handler.ack")


class PauseSupervisor:
    """Shaped like ``Subscriber.run(consumption)`` next to FastStream's subscription."""

    def __init__(self, journal: list[str]) -> None:
        self.journal = journal
        self.started = asyncio.Event()

    async def run(self, consumption: Consumption) -> None:
        self.started.set()
        try:
            await asyncio.Event().wait()  # waits for pause requests, forever
        except asyncio.CancelledError:
            self.journal.append(f"subscriber.run_cancelled consuming={consumption.consuming}")
            raise


async def test_real_component_shapes_and_shutdown_order() -> None:
    journal: list[str] = []
    consumption = Consumption(journal)
    subscriber = PauseSupervisor(journal)
    publisher = LoopWithRequestStop(journal)
    supervisor = Supervisor(20)
    supervisor.add(
        "subscriber",
        functools.partial(subscriber.run, consumption),
        stop=consumption.stop,
        cancel_after_stop=True,
    )
    supervisor.add("publisher", publisher.run, stop=publisher.request_stop)
    supervisor.on_close("broker", closer(journal, "broker"))
    task = asyncio.create_task(supervisor.run())
    async with asyncio.timeout(1):
        await subscriber.started.wait()
        await publisher.started.wait()
    began = time.monotonic()
    supervisor.request_stop()
    assert await task is ExitCode.OK
    assert time.monotonic() - began < 1  # nobody waited for the 20 s deadline
    # Receiving stops first; Subscriber.run is cancelled only after the handler finished,
    # and the broker is stopped only after that.
    assert journal.index("consumption.stop") < journal.index("handler.ack")
    assert journal.index("handler.ack") < journal.index("subscriber.run_cancelled consuming=False")
    assert journal[-1] == "close.broker"
    assert "publisher.published" in journal


async def test_failing_synchronous_stop(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []
    subscriber = Fake("subscriber", journal)

    def stop() -> None:
        raise RuntimeError("no channel")

    supervisor = Supervisor(20)
    supervisor.add("subscriber", subscriber.run, stop=stop)
    task = asyncio.create_task(supervisor.run())
    await started(subscriber)
    supervisor.request_stop()
    assert await task is ExitCode.FAILED
    assert journal == ["subscriber.cancelled"]
    assert (
        "worker.component_stop_failed",
        {"component": "subscriber", "error_code": "RuntimeError"},
    ) in actions(caplog)


# --- process entry point --------------------------------------------------------------------


def later(delay: float, callback: Any, *args: Any) -> None:
    asyncio.get_running_loop().call_later(delay, callback, *args)


def test_run_supervised_builds_runs_and_stops_on_sigterm(
    caplog: pytest.LogCaptureFixture,
) -> None:
    journal: list[str] = []

    async def build(supervisor: Supervisor) -> None:
        fake = Fake("subscriber", journal)
        supervisor.add("subscriber", fake.run, stop=fake.stop)
        supervisor.on_close("broker", closer(journal, "broker"))
        later(0.05, os.kill, os.getpid(), signal.SIGTERM)

    supervisor = Supervisor(5)
    assert run_supervised(supervisor, build) == 0
    assert journal == ["subscriber.stop", "subscriber.ack", "close.broker"]
    assert not supervisor.abandoned
    assert ("worker.shutdown_requested", {"reason": "SIGTERM"}) in actions(caplog)
    assert signal.getsignal(signal.SIGTERM) == signal.SIG_DFL


def test_signal_during_start_is_a_clean_stop(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []

    async def build(supervisor: Supervisor) -> None:
        supervisor.on_close("broker", closer(journal, "broker"))
        later(0.05, os.kill, os.getpid(), signal.SIGINT)
        await asyncio.Event().wait()  # e.g. a broker that is not up yet

    assert run_supervised(Supervisor(5), build) == 0
    assert journal == ["close.broker"]
    assert ("worker.stopped", {"exit_code": 0, "reason": "during_start"}) in actions(caplog)


def test_failed_start(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []

    async def build(supervisor: Supervisor) -> None:
        supervisor.on_close("broker", closer(journal, "broker"))
        raise OSError("amqp://u:secret@h refused")

    assert run_supervised(Supervisor(5), build) == 1
    assert journal == ["close.broker"]
    assert (
        "worker.start_failed",
        {"component": "build", "error_code": "OSError"},
    ) in actions(caplog)
    assert "secret" not in caplog.text


def test_start_cancelled_from_inside(caplog: pytest.LogCaptureFixture) -> None:
    async def build(supervisor: Supervisor) -> None:
        raise asyncio.CancelledError

    assert run_supervised(Supervisor(5), build) == 1
    assert (
        "worker.start_failed",
        {"component": "build", "error_code": "CancelledError"},
    ) in actions(caplog)


def test_start_ignoring_cancellation(caplog: pytest.LogCaptureFixture) -> None:
    async def build(supervisor: Supervisor) -> None:
        later(0.02, supervisor.request_stop)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await asyncio.sleep(0.5)  # ignores the first cancel; the teardown's ends it

    supervisor = Supervisor(5, cancel_seconds=0.05)
    assert run_supervised(supervisor, build) == 1
    assert supervisor.abandoned
    assert ("worker.start_abandoned", {"component": "build"}) in actions(caplog)


def test_teardown_is_bounded_and_reports_stragglers(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    loops: list[asyncio.AbstractEventLoop] = []
    new_event_loop = asyncio.new_event_loop

    def capture() -> asyncio.AbstractEventLoop:
        loops.append(new_event_loop())
        return loops[-1]

    monkeypatch.setattr(asyncio, "new_event_loop", capture)
    released = False

    async def stubborn() -> None:
        while not released:
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                continue

    async def build(supervisor: Supervisor) -> None:
        supervisor.add("listen", stubborn)
        later(0.02, supervisor.request_stop)

    supervisor = Supervisor(0.05, cancel_seconds=0.05)
    began = time.monotonic()
    assert run_supervised(supervisor, build, teardown_seconds=0.05) == 1
    assert time.monotonic() - began < 1
    assert supervisor.abandoned
    logged = actions(caplog)
    assert ("worker.component_abandoned", {"component": "listen"}) in logged
    assert ("worker.teardown_abandoned", {"count": 1}) in logged

    # The loop was left open for os._exit; finish the straggler here and close it.
    (loop,) = loops
    assert not loop.is_closed()
    released = True
    (task,) = asyncio.all_tasks(loop)
    task.cancel()
    loop.run_until_complete(asyncio.wait({task}))
    loop.close()


class _Stubborn:
    """Async generators and tasks whose cleanup ignores cancellation until released."""

    def __init__(self) -> None:
        self.released = False

    async def generator(self) -> AsyncIterator[int]:
        try:
            yield 1
        finally:
            await self.task()

    async def task(self) -> None:
        while not self.released:
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                continue

    def finish(self, loop: asyncio.AbstractEventLoop) -> None:
        """Release what was left on ``loop`` for os._exit and close it."""
        assert not loop.is_closed()
        self.released = True
        tasks = asyncio.all_tasks(loop)
        for task in tasks:
            task.cancel()
        loop.run_until_complete(asyncio.wait(tasks))
        loop.close()


async def _first(generator: AsyncIterator[int]) -> None:
    # Started on the running loop, so that the loop tracks it for shutdown_asyncgens.
    await anext(generator)


def test_async_generator_ignoring_cancellation_does_not_hold_the_exit(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    loops: list[asyncio.AbstractEventLoop] = []
    new_event_loop = asyncio.new_event_loop

    def capture() -> asyncio.AbstractEventLoop:
        loops.append(new_event_loop())
        return loops[-1]

    monkeypatch.setattr(asyncio, "new_event_loop", capture)
    stubborn = _Stubborn()
    generators: list[AsyncIterator[int]] = []

    async def build(supervisor: Supervisor) -> None:
        generators.append(stubborn.generator())
        await anext(generators[0])  # suspended inside its try: finalized at the teardown
        supervisor.request_stop()

    supervisor = Supervisor(1)
    began = time.monotonic()
    assert run_supervised(supervisor, build, teardown_seconds=0.05) == 1
    assert time.monotonic() - began < 1
    assert supervisor.abandoned
    assert ("worker.teardown_abandoned", {"count": 1}) in actions(caplog)
    stubborn.finish(loops[0])


def test_teardown_and_async_generators_share_one_deadline(
    caplog: pytest.LogCaptureFixture,
) -> None:
    loop = asyncio.new_event_loop()
    stubborn = _Stubborn()

    async def slow_to_cancel() -> None:
        try:
            await asyncio.sleep(3600)
        finally:
            await asyncio.sleep(0.2)  # unwinds in time, but uses most of the teardown

    generator = stubborn.generator()
    loop.run_until_complete(_first(generator))
    unwinding = loop.create_task(slow_to_cancel())
    loop.run_until_complete(asyncio.sleep(0))
    assert not unwinding.done()
    began = time.monotonic()
    assert shutdown._teardown(loop, 0.3, shutdown.log) == 1
    assert 0.2 <= time.monotonic() - began < 0.3 + 0.1  # one deadline for both steps
    assert ("worker.teardown_abandoned", {"count": 1}) in actions(caplog)
    stubborn.finish(loop)


def test_teardown_finalizes_well_behaved_async_generators() -> None:
    loop = asyncio.new_event_loop()
    finalized: list[str] = []

    async def generator() -> AsyncIterator[int]:
        try:
            yield 1
        finally:
            await asyncio.sleep(0)
            finalized.append("finally")

    suspended = generator()
    loop.run_until_complete(_first(suspended))
    assert shutdown._teardown(loop, 1.0, shutdown.log) == 0
    assert finalized == ["finally"]
    loop.close()


class Exited(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(code)
        self.code = code


@pytest.fixture
def exits(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    calls: list[str] = []

    def fake_exit(code: int) -> NoReturn:
        calls.append(f"exit {code}")
        raise Exited(code)

    monkeypatch.setattr(os, "_exit", fake_exit)
    monkeypatch.setattr(logging, "shutdown", lambda: calls.append("flush"))
    return calls


def test_run_worker_flushes_and_exits_with_the_code(exits: list[str]) -> None:
    async def build(supervisor: Supervisor) -> None:
        supervisor.request_stop()

    with pytest.raises(Exited) as exited:
        run_worker(Supervisor(1), build)
    assert exited.value.code == 0
    assert exits == ["flush", "exit 0"]


def test_run_worker_failure_code(exits: list[str]) -> None:
    async def build(supervisor: Supervisor) -> None:
        raise RuntimeError("boom")

    with pytest.raises(Exited) as exited:
        run_worker(Supervisor(1), build)
    assert exited.value.code == 1


@pytest.mark.parametrize("error", [SystemExit(0), SystemExit(3), KeyboardInterrupt()])
def test_base_exception_from_a_component_is_a_failure(
    exits: list[str], caplog: pytest.LogCaptureFixture, error: BaseException
) -> None:
    # SystemExit used to skip os._exit (the interpreter then joined busy executor threads)
    # and KeyboardInterrupt used to pass for a clean stop.
    async def crash() -> None:
        raise error

    async def build(supervisor: Supervisor) -> None:
        supervisor.add("subscriber", crash)

    with pytest.raises(Exited) as exited:
        run_worker(Supervisor(1), build)
    assert exited.value.code == 1
    assert exits == ["flush", "exit 1"]
    assert (
        "worker.crashed",
        {"error_code": type(error).__name__, "exit_code": 1},
    ) in actions(caplog)


@pytest.mark.parametrize("fail", [False, True], ids=["clean_stop", "failed_run"])
def test_sigint_after_the_run_keeps_its_exit_code(
    exits: list[str], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, fail: bool
) -> None:
    # Ctrl-C right after the handlers are removed: the default handler raises there.
    removed = Supervisor._remove_signals
    loops: list[asyncio.AbstractEventLoop] = []

    def interrupted(loop: asyncio.AbstractEventLoop) -> None:
        removed(loop)
        loops.append(loop)
        raise KeyboardInterrupt

    monkeypatch.setattr(Supervisor, "_remove_signals", staticmethod(interrupted))

    async def build(supervisor: Supervisor) -> None:
        if fail:
            raise RuntimeError("boom")
        supervisor.request_stop()

    with pytest.raises(Exited) as exited:
        run_worker(Supervisor(1), build)
    loops[0].close()  # the interrupt skipped it, as it would in the process
    assert exited.value.code == int(fail)
    assert "worker.crashed" not in [action for action, _ in actions(caplog)]


def test_keyboard_interrupt_from_the_teardown_is_a_crash(
    exits: list[str], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # The run itself stopped cleanly; a task left on the loop raises on its cancellation.
    removed = Supervisor._remove_signals
    loops: list[asyncio.AbstractEventLoop] = []

    def remove(loop: asyncio.AbstractEventLoop) -> None:
        removed(loop)
        loops.append(loop)

    monkeypatch.setattr(Supervisor, "_remove_signals", staticmethod(remove))

    async def stray() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise KeyboardInterrupt from None

    strays: list[asyncio.Task[None]] = []

    async def build(supervisor: Supervisor) -> None:
        strays.append(asyncio.get_running_loop().create_task(stray()))
        supervisor.request_stop()

    with pytest.raises(Exited) as exited:
        run_worker(Supervisor(1), build)
    assert len(loops) == 1  # the handlers are removed even so
    # The process would end here; the test finishes what the interrupt left on the loop.
    [loop] = loops
    left = asyncio.all_tasks(loop)
    for task in left:
        task.cancel()
    loop.run_until_complete(asyncio.gather(*left, return_exceptions=True))
    loop.close()
    assert isinstance(strays[0].exception(), KeyboardInterrupt)
    assert exited.value.code == 1
    assert (
        "worker.crashed",
        {"error_code": "KeyboardInterrupt", "exit_code": 1},
    ) in actions(caplog)


def test_exit_happens_even_if_the_exit_code_cannot_be_found(
    exits: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    # A SIGINT that lands while the escaped exception is being looked at.
    def interrupted(*_args: object) -> int:
        raise KeyboardInterrupt

    monkeypatch.setattr(shutdown, "_escaped", interrupted)

    async def crash() -> None:
        raise SystemExit(0)  # leaves run_supervised, so its code goes through _escaped

    async def build(supervisor: Supervisor) -> None:
        supervisor.add("subscriber", crash)

    with pytest.raises(Exited) as exited:
        run_worker(Supervisor(1), build)
    assert exited.value.code == 1
    assert exits == ["flush", "exit 1"]


@pytest.mark.parametrize("error", [RuntimeError("broken handler"), KeyboardInterrupt()])
def test_exit_happens_even_if_flushing_fails(
    exits: list[str], monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    # A log handler that fails, or a SIGINT after the signal handlers were removed.
    def interrupted() -> None:
        exits.append("flush")
        raise error

    monkeypatch.setattr(logging, "shutdown", interrupted)

    async def build(supervisor: Supervisor) -> None:
        supervisor.request_stop()

    with pytest.raises(Exited) as exited:
        run_worker(Supervisor(1), build)
    assert exited.value.code == 0
    assert exits == ["flush", "exit 0"]


def test_sigint_before_the_handlers_is_a_quiet_stop(
    exits: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupted(*_: object, **__: object) -> int:
        raise KeyboardInterrupt

    monkeypatch.setattr(shutdown, "run_supervised", interrupted)

    async def build(supervisor: Supervisor) -> None:  # never runs
        raise AssertionError

    with pytest.raises(Exited) as exited:
        run_worker(Supervisor(1), build)
    assert exited.value.code == 0
