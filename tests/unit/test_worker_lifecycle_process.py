"""SIGTERM to a real supervisor process (spec §8.4, §6.1 step 6; OPS-07 without the stack).

The child is ``tests/worker_lifecycle_child.py``: the real supervisor and heartbeat with a
fake consumer holding one delivery. The same scenario against the compose stack (real
RabbitMQ redelivering the message) belongs to the e2e suite.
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
from payments.worker.shutdown import CANCEL_SECONDS, CLOSE_SECONDS

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
START_SECONDS = 20.0  # interpreter start and imports on a busy CI runner


@dataclass
class Child:
    process: asyncio.subprocess.Process
    events: list[str] = field(default_factory=list)
    logs: list[dict[str, object]] = field(default_factory=list)

    async def until(self, event: str) -> None:
        async with asyncio.timeout(START_SECONDS):
            while event not in self.events:
                line = await self._line()
                assert line, f"child exited before {event!r}: {self.events}"

    async def finish(self, seconds: float) -> int:
        async with asyncio.timeout(seconds):
            while await self._line():
                pass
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
        code = await worker.finish(shutdown + CANCEL_SECONDS + CLOSE_SECONDS + 5)
        elapsed = time.monotonic() - began
    assert code == 0
    assert shutdown <= elapsed < shutdown + CANCEL_SECONDS + CLOSE_SECONDS
    # Receiving stopped first; the message was never acknowledged and is handed back.
    assert worker.events == ["delivered m1", "inflight m1", "stop_receiving", "closed unacked=m1"]
    logged = actions(worker.logs)
    assert "worker.shutdown_requested" in logged
    assert "worker.shutdown_deadline" in logged
    assert logged[-1] == "worker.stopped"
    assert {"action": "worker.shutdown_requested", "reason": "SIGTERM"}.items() <= next(
        entry for entry in worker.logs if entry["action"] == "worker.shutdown_requested"
    ).items()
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
    assert code == 0
    assert elapsed < 10  # finished with the work, not at the deadline
    assert worker.events == [
        "delivered m1",
        "inflight m1",
        "stop_receiving",
        "ack m1",
        "closed unacked=",
    ]
    assert "worker.shutdown_deadline" not in actions(worker.logs)


async def test_crash_stops_the_process_with_an_error_code(tmp_path: Path) -> None:
    heartbeat = tmp_path / "hb.json"
    async with child(heartbeat, "--work", "60", "--shutdown", "10", "--crash") as worker:
        code = await worker.finish(START_SECONDS)
    assert code == 1
    assert worker.events == ["delivered m1", "inflight m1", "closed unacked=m1"]
    failed = next(e for e in worker.logs if e["action"] == "worker.component_failed")
    assert failed["component"] == "subscriber"
    assert failed["error_code"] == "RuntimeError"
    assert "error_type" not in failed  # the class name only, no frames
    assert "handler bug" not in json.dumps(worker.logs)  # exception texts stay out of logs
    assert not heartbeat.exists()
