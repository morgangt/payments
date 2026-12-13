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
from dataclasses import dataclass, field
from typing import Any

import pytest

from payments.worker.shutdown import (
    CANCEL_SECONDS,
    CLOSE_SECONDS,
    ExitCode,
    Supervisor,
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
    # SHUTDOWN_SECONDS is at most 25 (settings); stop_grace_period is 30 s (spec §8.2).
    assert 25 + CANCEL_SECONDS + CLOSE_SECONDS < 30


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


async def test_closing_is_bounded(caplog: pytest.LogCaptureFixture) -> None:
    journal: list[str] = []
    supervisor = Supervisor(1, close_seconds=0.05)
    supervisor.on_close("db", closer(journal, "db"))
    supervisor.on_close("broker", closer(journal, "broker", delay=60))
    supervisor.request_stop()
    began = time.monotonic()
    assert await supervisor.run() is ExitCode.OK
    assert time.monotonic() - began < 1
    assert journal == []
    assert ("worker.close_timeout", {"component": "broker"}) in actions(caplog)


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
