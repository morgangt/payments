"""LISTEN ``outbox_ready`` and the poll timer, with a scripted connection (spec §5.3 step 0).

The real connection, ``pg_terminate_backend`` and NOTIFY latency are covered in
``tests/integration/test_outbox_listen.py``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import SecretStr

from payments.db.listen import (
    CHANNEL,
    OutboxListener,
    WakeReason,
    Wakeup,
    listen_connector,
    reconnect_delay,
)
from payments.settings import WorkerSettings

pytestmark = pytest.mark.unit


# --- backoff ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("failures", "delay"),
    [(1, 1.0), (2, 2.0), (3, 4.0), (4, 8.0), (5, 16.0), (6, 30.0), (7, 30.0), (10**6, 30.0)],
)
def test_reconnect_delay_doubles_up_to_30_seconds(failures: int, delay: float) -> None:
    assert reconnect_delay(failures) == delay


def test_reconnect_delay_counts_from_one() -> None:
    with pytest.raises(ValueError, match="starts at 1"):
        reconnect_delay(0)


@given(st.integers(min_value=1, max_value=10**9))
def test_reconnect_delay_is_monotonic_and_bounded(failures: int) -> None:
    assert 1.0 <= reconnect_delay(failures) <= 30.0
    assert reconnect_delay(failures) <= reconnect_delay(failures + 1)


# --- wakeup -------------------------------------------------------------------------------


def pending(wakeup: Wakeup) -> bool:
    # A call, not the property: mypy would narrow ``wakeup.pending`` across awaits.
    return wakeup.pending


async def test_poll_interval_bounds_the_sleep() -> None:
    wakeup = Wakeup(0.05)
    started = time.monotonic()
    assert await wakeup.wait() is WakeReason.POLL
    assert 0.04 <= time.monotonic() - started < 1.0


async def test_notification_before_wait_returns_at_once_and_is_consumed() -> None:
    wakeup = Wakeup(60)
    wakeup.notify()
    wakeup.notify()
    assert pending(wakeup)
    async with asyncio.timeout(1):
        assert await wakeup.wait() is WakeReason.NOTIFY
    assert not pending(wakeup)
    # Two notifications before one wait collapse into one wake-up; the next wait polls.
    wakeup.poll_seconds = 0.01
    assert await wakeup.wait() is WakeReason.POLL


async def test_notification_during_wait_ends_it() -> None:
    wakeup = Wakeup(60)
    waiter = asyncio.create_task(wakeup.wait())
    await asyncio.sleep(0.01)
    assert not waiter.done()
    wakeup.notify()
    async with asyncio.timeout(1):
        assert await waiter is WakeReason.NOTIFY


@pytest.mark.parametrize("poll", [0, -1.0])
def test_poll_interval_must_be_positive(poll: float) -> None:
    with pytest.raises(ValueError, match="positive"):
        Wakeup(poll)


def test_poll_interval_comes_from_outbox_poll_ms() -> None:
    assert Wakeup.from_settings(WorkerSettings(outbox_poll_ms=250)).poll_seconds == 0.25


# --- connector ----------------------------------------------------------------------------


async def test_connector_opens_a_dedicated_worker_connection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[dict[str, Any]] = []
    sentinel = object()

    async def fake_connect(**kwargs: Any) -> object:
        calls.append(kwargs)
        return sentinel

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    settings = WorkerSettings(db_host="db.internal", db_port=6543, db_name="payments")
    connect = listen_connector(settings, SecretStr("p" * 64), connect_timeout=1.5)
    assert await connect() is sentinel
    (kwargs,) = calls
    assert kwargs == {
        "host": "db.internal",
        "port": 6543,
        "user": "payments_worker",
        "password": "p" * 64,
        "database": "payments",
        "timeout": 1.5,
        "statement_cache_size": 0,
        "server_settings": {"application_name": "payments-listen"},
    }


# --- listener with a scripted connection ------------------------------------------------


class FakeConnection:
    def __init__(
        self,
        *,
        listen_error: BaseException | None = None,
        close_error: BaseException | None = None,
    ) -> None:
        self.listen_error = listen_error
        self.close_error = close_error
        self.probe_error: BaseException | None = None
        self.callbacks: dict[str, Callable[..., object]] = {}
        self.on_terminate: list[Callable[..., object]] = []
        self.probes = 0
        self.closed = False
        self.terminated = False

    async def add_listener(self, channel: str, callback: Callable[..., object]) -> None:
        if self.listen_error is not None:
            raise self.listen_error
        self.callbacks[channel] = callback

    def add_termination_listener(self, callback: Callable[..., object]) -> None:
        self.on_terminate.append(callback)

    async def fetchval(self, query: str, *args: Any) -> Any:
        assert query == "SELECT 1"
        self.probes += 1
        if self.probe_error is not None:
            raise self.probe_error
        return 1

    async def close(self) -> None:
        if self.close_error is not None:
            raise self.close_error
        self.closed = True

    def terminate(self) -> None:
        self.terminated = True
        self.closed = True

    def is_closed(self) -> bool:
        return self.closed

    def drop(self) -> None:
        """The server went away: asyncpg marks the connection closed and calls back."""
        self.closed = True
        for callback in self.on_terminate:
            callback(self)

    def send(self, payload: str) -> None:
        self.callbacks[CHANNEL](self, 4242, CHANNEL, payload)


class Script:
    """Hands out prepared connections or errors and records the reconnect delays."""

    def __init__(self, *outcomes: FakeConnection | BaseException) -> None:
        self.outcomes = list(outcomes)
        self.connects = 0
        self.delays: list[float] = []

    async def connect(self) -> FakeConnection:
        self.connects += 1
        outcome = self.outcomes.pop(0) if self.outcomes else OSError("no more scripted")
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    async def sleep(self, delay: float) -> None:
        self.delays.append(delay)
        await asyncio.sleep(0)


async def until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(2.0):
        while not condition():
            await asyncio.sleep(0.001)


async def _stop(task: asyncio.Task[None]) -> None:
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def _listener(script: Script, wakeup: Wakeup, **kwargs: Any) -> OutboxListener:
    return OutboxListener(script.connect, wakeup, sleep=script.sleep, **kwargs)


@pytest.mark.case("OB-13")
async def test_notification_only_wakes_the_publisher(caplog: pytest.LogCaptureFixture) -> None:
    connection = FakeConnection()
    script = Script(connection)
    wakeup = Wakeup(60)
    listener = _listener(script, wakeup)
    task = asyncio.create_task(listener.run())
    await until(lambda: listener.connected)
    assert set(connection.callbacks) == {CHANNEL}
    # Woken once on connect: notifications sent while nobody listened are gone.
    assert await wakeup.wait() is WakeReason.NOTIFY
    assert not pending(wakeup)

    caplog.set_level(logging.DEBUG)
    hostile = "'; DROP TABLE outbox; --" + "x" * 8000
    for payload in ("", "{}", hostile, "\x00"):
        connection.send(payload)
        assert pending(wakeup)
        async with asyncio.timeout(1):
            assert await wakeup.wait() is WakeReason.NOTIFY
    assert "DROP TABLE" not in caplog.text
    assert listener.connected
    await _stop(task)
    assert connection.closed
    assert not connection.terminated


@pytest.mark.case("OB-13")
async def test_terminated_connection_is_replaced_after_a_pause() -> None:
    first, second = FakeConnection(), FakeConnection()
    script = Script(first, second)
    wakeup = Wakeup(60)
    listener = _listener(script, wakeup)
    task = asyncio.create_task(listener.run())
    await until(lambda: listener.connected)
    await wakeup.wait()

    first.drop()
    await until(lambda: script.connects == 2 and listener.connected)
    assert script.delays == [1.0]
    assert first.closed
    # The replacement wakes the Publisher to catch up and keeps listening.
    assert pending(wakeup)
    await wakeup.wait()
    second.send("")
    assert pending(wakeup)
    await _stop(task)


@pytest.mark.case("OB-13")
async def test_failed_probe_detects_a_silent_disconnect() -> None:
    silent, spare = FakeConnection(), FakeConnection()
    script = Script(silent, spare)
    listener = _listener(script, Wakeup(60), probe_interval=0.01, probe_timeout=0.5)
    task = asyncio.create_task(listener.run())
    await until(lambda: silent.probes >= 2)
    assert script.connects == 1
    silent.probe_error = ConnectionResetError("reset")
    await until(lambda: script.connects == 2 and listener.connected)
    assert silent.closed
    await _stop(task)


async def test_hanging_probe_counts_as_lost() -> None:
    hanging, spare = FakeConnection(), FakeConnection()

    async def never(query: str, *args: Any) -> Any:
        await asyncio.Event().wait()

    hanging.fetchval = never  # type: ignore[method-assign]
    script = Script(hanging, spare)
    listener = _listener(script, Wakeup(60), probe_interval=0.01, probe_timeout=0.01)
    task = asyncio.create_task(listener.run())
    await until(lambda: script.connects == 2 and listener.connected)
    await _stop(task)


@pytest.mark.case("OB-13")
async def test_connect_failures_back_off_and_recover(caplog: pytest.LogCaptureFixture) -> None:
    connection = FakeConnection()
    script = Script(
        ConnectionRefusedError("refused"),
        TimeoutError(),
        asyncpg.CannotConnectNowError("starting up"),
        asyncpg.InterfaceError("closed"),
        connection,
    )
    wakeup = Wakeup(60)
    listener = _listener(script, wakeup, probe_interval=0.01)
    caplog.set_level(logging.INFO, logger="payments.db.listen")
    task = asyncio.create_task(listener.run())
    await until(lambda: listener.connected)
    assert script.delays == [1.0, 2.0, 4.0, 8.0]
    assert pending(wakeup)
    # After a session that answered a probe the next pause starts from 1 s again.
    await until(lambda: connection.probes >= 1)
    connection.drop()
    await until(lambda: len(script.delays) >= 7)
    assert script.delays[4:7] == [1.0, 2.0, 4.0]
    await _stop(task)
    codes = [getattr(r, "fields", {}).get("error_code") for r in caplog.records]
    assert "ConnectionRefusedError" in codes
    assert "CannotConnectNowError" in codes
    assert "refused" not in caplog.text


async def _connected_as(script: Script, listener: OutboxListener, number: int) -> None:
    await until(lambda: script.connects == number and listener.connected)


@pytest.mark.case("OB-13")
async def test_flapping_server_keeps_backing_off() -> None:
    # Every connection is accepted and lost before its first probe, or refuses LISTEN: none
    # proves the server is back, so the pause keeps growing instead of restarting at 1 s.
    flapping = [FakeConnection() for _ in range(3)]
    refusing = FakeConnection(listen_error=ConnectionResetError("reset"))
    script = Script(flapping[0], refusing, flapping[1], flapping[2])
    listener = _listener(script, Wakeup(60), probe_interval=60)
    task = asyncio.create_task(listener.run())
    for number, connection in zip((1, 3, 4), flapping, strict=True):
        await _connected_as(script, listener, number)
        connection.drop()
    await until(lambda: len(script.delays) >= 5)
    assert script.delays[:5] == [1.0, 2.0, 4.0, 8.0, 16.0]
    await _stop(task)


async def test_failed_listen_command_reconnects() -> None:
    broken = FakeConnection(listen_error=ConnectionResetError("reset"))
    good = FakeConnection()
    script = Script(broken, good)
    listener = _listener(script, Wakeup(60))
    task = asyncio.create_task(listener.run())
    await until(lambda: listener.connected)
    assert broken.closed
    assert script.delays == [1.0]
    await _stop(task)


async def test_close_failure_terminates_the_socket() -> None:
    connection = FakeConnection(close_error=TimeoutError())
    script = Script(connection)
    listener = _listener(script, Wakeup(60))
    task = asyncio.create_task(listener.run())
    await until(lambda: listener.connected)
    await _stop(task)
    assert connection.terminated
    assert not listener.connected


async def test_cancel_while_closing_still_terminates() -> None:
    closing = asyncio.Event()

    class SlowClose(FakeConnection):
        async def close(self) -> None:
            closing.set()
            await asyncio.Event().wait()

    connection = SlowClose()
    script = Script(connection)
    listener = _listener(script, Wakeup(60))
    task = asyncio.create_task(listener.run())
    await until(lambda: listener.connected)
    task.cancel()
    await closing.wait()
    await _stop(task)
    assert connection.terminated


async def test_unexpected_error_is_not_hidden() -> None:
    connection = FakeConnection(listen_error=RuntimeError("bug"))
    listener = _listener(Script(connection), Wakeup(60))
    with pytest.raises(RuntimeError, match="bug"):
        await listener.run()
    assert connection.closed
    assert not listener.connected
