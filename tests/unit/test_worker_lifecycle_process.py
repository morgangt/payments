"""SIGTERM to a real worker process (spec §8.4, §6.1 step 6; OPS-07 without the stack).

The child is ``tests/worker_lifecycle_child.py``: the real ``run_worker``, supervisor and
heartbeat with a fake consumer holding one delivery. The same scenario against the compose
stack (real RabbitMQ redelivering the message) belongs to the e2e suite.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from payments.tools.health import check_worker
from payments.worker.shutdown import CANCEL_SECONDS, CLOSE_BUDGET_SECONDS, TEARDOWN_SECONDS

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
START_SECONDS = 20.0  # interpreter start and imports on a busy CI runner
AFTER_DRAIN = CANCEL_SECONDS + CLOSE_BUDGET_SECONDS + TEARDOWN_SECONDS
SLACK = 1.0  # scheduling and process exit


@dataclass
class Child:
    process: asyncio.subprocess.Process
    events: list[str] = field(default_factory=list)
    logs: list[dict[str, object]] = field(default_factory=list)
    stderr: bytes = b""

    async def until(self, event: str) -> None:
        async with asyncio.timeout(START_SECONDS):
            while event not in self.events:
                line = await self._line()
                assert line, f"child exited before {event!r}: {self.events}"

    async def finish(self, seconds: float) -> int:
        assert self.process.stderr is not None
        async with asyncio.timeout(seconds):
            while await self._line():
                pass
            self.stderr = await self.process.stderr.read()
            return await self.process.wait()

    async def _line(self) -> bytes:
        assert self.process.stdout is not None
        line = await self.process.stdout.readline()
        text = line.decode().strip()
        if text.startswith("EVENT "):
            self.events.append(text.removeprefix("EVENT ").strip())
        elif text:
            self.logs.append(json.loads(text))  # every other line is a JSON log record
        return line


@asynccontextmanager
async def child(heartbeat: Path, *args: str) -> AsyncIterator[Child]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "tests.worker_lifecycle_child",
        "--heartbeat",
        str(heartbeat),
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        cwd=ROOT,
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    try:
        yield Child(process)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


def actions(logs: list[dict[str, object]]) -> list[object]:
    return [entry["action"] for entry in logs]


def entry(logs: list[dict[str, object]], action: str) -> dict[str, object]:
    return next(item for item in logs if item["action"] == action)


async def wait_healthy(path: Path) -> None:
    async with asyncio.timeout(5):
        while not check_worker(path, 0.05).healthy:
            await asyncio.sleep(0.02)


@pytest.mark.case("OPS-07")
async def test_sigterm_past_the_deadline_closes_the_channel_without_ack(tmp_path: Path) -> None:
    heartbeat = tmp_path / "hb.json"
    shutdown = 1.0
    async with child(heartbeat, "--work", "60", "--shutdown", str(shutdown)) as worker:
        await worker.until("inflight m1")
        await wait_healthy(heartbeat)
        began = time.monotonic()
        worker.process.send_signal(signal.SIGTERM)
        code = await worker.finish(shutdown + AFTER_DRAIN + 5)
        elapsed = time.monotonic() - began
    assert (code, worker.stderr) == (0, b"")
    assert shutdown <= elapsed < shutdown + AFTER_DRAIN + SLACK
    # Receiving stopped first; the message was never acknowledged and is handed back.
    assert worker.events == ["delivered m1", "inflight m1", "stop_receiving", "closed unacked=m1"]
    logged = actions(worker.logs)
    assert "worker.shutdown_deadline" in logged
    assert logged[-1] == "worker.stopped"
    assert entry(worker.logs, "worker.shutdown_requested")["reason"] == "SIGTERM"
    assert not heartbeat.exists()  # a stopping worker is no longer reported healthy


@pytest.mark.case("OPS-07")
async def test_sigterm_waits_for_the_operation_in_flight(tmp_path: Path) -> None:
    heartbeat = tmp_path / "hb.json"
    async with child(heartbeat, "--work", "0.5", "--shutdown", "10") as worker:
        await worker.until("inflight m1")
        worker.process.send_signal(signal.SIGTERM)
        began = time.monotonic()
        code = await worker.finish(15)
        elapsed = time.monotonic() - began
    assert (code, worker.stderr) == (0, b"")
    assert elapsed < 10  # finished with the work, not at the deadline
    assert worker.events == [
        "delivered m1",
        "inflight m1",
        "stop_receiving",
        "ack m1",
        "closed unacked=",
    ]
    assert "worker.shutdown_deadline" not in actions(worker.logs)


@pytest.mark.case("OPS-07")
async def test_production_shape_handler_outside_the_supervisor_stays_unacked(
    tmp_path: Path,
) -> None:
    # The handler is a task of the broker; stop() waits for it up to the graceful timeout,
    # then Subscriber.run is cancelled and the channel closes: the delivery is handed back.
    heartbeat = tmp_path / "hb.json"
    shutdown = 0.5
    async with child(
        heartbeat, "--production", "--work", "60", "--shutdown", str(shutdown)
    ) as worker:
        await worker.until("inflight m1")
        await wait_healthy(heartbeat)
        began = time.monotonic()
        worker.process.send_signal(signal.SIGTERM)
        code = await worker.finish(shutdown + AFTER_DRAIN + 5)
        elapsed = time.monotonic() - began
    assert (code, worker.stderr) == (0, b"")
    assert elapsed < shutdown + AFTER_DRAIN + SLACK
    assert worker.events == ["delivered m1", "inflight m1", "stop_receiving", "closed unacked=m1"]
    assert entry(worker.logs, "worker.component_cancelled")["component"] == "subscriber"


@pytest.mark.case("OPS-07")
async def test_production_shape_waits_for_a_short_handler(tmp_path: Path) -> None:
    heartbeat = tmp_path / "hb.json"
    async with child(heartbeat, "--production", "--work", "0.3", "--shutdown", "10") as worker:
        await worker.until("inflight m1")
        worker.process.send_signal(signal.SIGTERM)
        code = await worker.finish(15)
    assert (code, worker.stderr) == (0, b"")
    assert worker.events == [
        "delivered m1",
        "inflight m1",
        "stop_receiving",
        "ack m1",
        "closed unacked=",
    ]


async def test_crash_stops_the_process_with_an_error_code(tmp_path: Path) -> None:
    heartbeat = tmp_path / "hb.json"
    async with child(heartbeat, "--work", "60", "--shutdown", "10", "--crash") as worker:
        code = await worker.finish(START_SECONDS)
    assert (code, worker.stderr) == (1, b"")
    assert worker.events == ["delivered m1", "inflight m1", "closed unacked=m1"]
    failed = entry(worker.logs, "worker.component_failed")
    assert failed["component"] == "subscriber"
    assert failed["error_code"] == "RuntimeError"
    assert "error_type" not in failed  # the class name only, no frames
    assert "handler bug" not in json.dumps(worker.logs)  # exception texts stay out of logs
    assert not heartbeat.exists()


async def test_crash_with_a_component_ignoring_cancellation_still_exits(tmp_path: Path) -> None:
    # asyncio.run() would wait for the stubborn task forever after the supervisor returned.
    heartbeat = tmp_path / "hb.json"
    shutdown = 0.5
    async with child(
        heartbeat, "--work", "60", "--shutdown", str(shutdown), "--crash", "--stubborn"
    ) as worker:
        await worker.until("inflight m1")
        began = time.monotonic()
        code = await worker.finish(shutdown + AFTER_DRAIN + 5)
        elapsed = time.monotonic() - began
    assert (code, worker.stderr) == (1, b"")
    assert elapsed < shutdown + AFTER_DRAIN + SLACK
    assert "ignored_cancel" in worker.events
    assert "closed unacked=m1" in worker.events  # nothing was acknowledged
    logged = actions(worker.logs)
    assert "worker.component_abandoned" in logged
    assert "worker.teardown_abandoned" in logged


async def test_sigterm_with_a_component_ignoring_cancellation_exits_within_the_bound(
    tmp_path: Path,
) -> None:
    heartbeat = tmp_path / "hb.json"
    shutdown = 0.5
    async with child(heartbeat, "--work", "0", "--shutdown", str(shutdown), "--stubborn") as w:
        await w.until("ack m1")
        began = time.monotonic()
        w.process.send_signal(signal.SIGTERM)
        code = await w.finish(shutdown + AFTER_DRAIN + 5)
        elapsed = time.monotonic() - began
    assert (code, w.stderr) == (1, b"")  # something had to be abandoned
    assert elapsed < shutdown + AFTER_DRAIN + SLACK


async def test_async_generator_ignoring_cancellation_does_not_hold_the_exit(
    tmp_path: Path,
) -> None:
    # Its finally runs in the teardown; loop.shutdown_asyncgens under a timeout used to wait
    # for it until Docker's SIGKILL.
    heartbeat = tmp_path / "hb.json"
    shutdown = 0.5
    async with child(
        heartbeat, "--work", "0", "--shutdown", str(shutdown), "--stubborn-generator"
    ) as worker:
        await worker.until("ack m1")
        began = time.monotonic()
        worker.process.send_signal(signal.SIGTERM)
        code = await worker.finish(shutdown + AFTER_DRAIN + 5)
        elapsed = time.monotonic() - began
    assert (code, worker.stderr) == (1, b"")
    assert elapsed < shutdown + AFTER_DRAIN + SLACK
    assert "generator_closing" in worker.events
    assert entry(worker.logs, "worker.teardown_abandoned")["count"] == 1


async def test_system_exit_from_a_component_ends_the_process_at_once(tmp_path: Path) -> None:
    # SystemExit used to bypass os._exit: the interpreter then joined the busy executor thread
    # (a minute here) and exited with the code of the SystemExit.
    heartbeat = tmp_path / "hb.json"
    shutdown = 10.0
    async with child(
        heartbeat, "--work", "60", "--shutdown", str(shutdown), "--system-exit"
    ) as worker:
        await worker.until("executor_busy")
        began = time.monotonic()
        code = await worker.finish(AFTER_DRAIN + 5)
        elapsed = time.monotonic() - began
    assert (code, worker.stderr) == (1, b"")
    assert elapsed < AFTER_DRAIN + SLACK
    crashed = entry(worker.logs, "worker.crashed")
    assert (crashed["error_code"], crashed["exit_code"]) == ("SystemExit", 1)
