"""The worker process end to end: ``python -m payments.worker.main`` against a real PostgreSQL
and RabbitMQ (spec §2, §5.3, §6.1, §7.3, §8.4).

Each test gets a database of its own (migrations applied, worker role as in the init script)
and a vhost of its own; the secrets are files in a temporary directory. Payments are created
by the API's repository (T1 and ``NOTIFY``), exactly as ``POST /api/v1/payments`` does.

The compose mock URL cannot be resolved on the host, so the test of a delivered webhook runs
the same entry point through ``tests/worker_main_child.py``, which only routes
``webhook-mock:8080`` to the real mock started here. The other tests run the module itself;
their webhooks fail to resolve, which exercises the retry schedule and the DLQ on the way.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import secrets
import signal
import socket
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import UUID

import aio_pika
import httpx
import pytest

from payments.adapters import rabbit
from payments.db.repo import PgPaymentRepository
from payments.domain.constants import MOCK_WEBHOOK_URL
from payments.tools.health import check_worker
from tests.integration import pg
from tests.integration.outbox_pg import OutboxDatabase
from tests.integration.rabbit_support import RabbitServer
from tests.integration.support import new_payment
from tests.integration.worker_pg import worker_database

pytestmark = [pytest.mark.integration, pytest.mark.timeout(240)]

ROOT = Path(__file__).resolve().parents[2]
HEARTBEAT_INTERVAL = 0.2
START_SECONDS = 30.0
# compose: stop_grace_period 30 s; the worker must be gone well before Docker would SIGKILL.
GRACE_SECONDS = 30.0


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind((pg.HOST, 0))
        port: int = sock.getsockname()[1]
        return port


def _measured_env() -> dict[str, str]:
    """Coverage's own variables: the entry point is measured in the child (test plan §9.1)."""
    return {name: value for name, value in os.environ.items() if name.startswith("COVERAGE_")}


@dataclass
class Stack:
    db: OutboxDatabase
    rabbit: RabbitServer
    vhost: str
    secrets_dir: Path
    heartbeat: Path
    webhook_key: str

    @property
    def secret_values(self) -> list[str]:
        return [
            self.webhook_key,
            self.db.worker_password.get_secret_value(),
            self.rabbit.password.get_secret_value(),
        ]

    def env(self, **overrides: str) -> dict[str, str]:
        return {
            **_measured_env(),
            "PATH": os.environ.get("PATH", ""),
            "PYTHONUNBUFFERED": "1",
            "APP_ENV": "test",
            "LOG_LEVEL": "INFO",
            "SECRETS_DIR": str(self.secrets_dir),
            "DB_HOST": self.db.server.host,
            "DB_PORT": str(self.db.server.port),
            "DB_NAME": self.db.name,
            "DB_USER": self.db.worker,
            "AMQP_HOST": self.rabbit.host,
            "AMQP_PORT": str(self.rabbit.port),
            "AMQP_VHOST": self.vhost,
            "AMQP_USER": self.rabbit.user,
            "OUTBOX_POLL_MS": "100",
            "HEARTBEAT_PATH": str(self.heartbeat),
            "HEARTBEAT_INTERVAL_SECONDS": str(HEARTBEAT_INTERVAL),
            **overrides,
        }

    def queue(self, name: str) -> tuple[int, int]:
        row = self.rabbit.queues(self.vhost)[name]
        return row["messages_ready"], row["messages_unacknowledged"]

    async def create_payment(self) -> UUID:
        """T1 through the API's repository: payment, first task and NOTIFY."""
        engine = self.db.worker_engine(pool_size=1)
        try:
            payment = new_payment(webhook_url=MOCK_WEBHOOK_URL)
            created, match = await PgPaymentRepository(engine).create(payment)
        finally:
            await engine.dispose()
        assert created
        return match.payment_id

    async def fetchrow(self, query: str, *args: Any) -> Any:
        connection = await self.db.admin()
        try:
            return await connection.fetchrow(query, *args)
        finally:
            await connection.close()

    async def payment(self, payment_id: UUID) -> Any:
        return await self.fetchrow("SELECT * FROM payments WHERE id = $1", payment_id)

    async def first_task(self, payment_id: UUID) -> Any:
        return await self.fetchrow(
            "SELECT * FROM outbox WHERE payment_id = $1 AND kind = 'payment.process' "
            "ORDER BY id LIMIT 1",
            payment_id,
        )


async def eventually[T](
    probe: Callable[[], Awaitable[T]], accept: Callable[[T], bool], seconds: float = 30.0
) -> T:
    deadline = time.monotonic() + seconds
    while True:
        value = await probe()
        if accept(value):
            return value
        assert time.monotonic() < deadline, f"condition not reached, last value: {value!r}"
        await asyncio.sleep(0.1)


@dataclass
class WorkerProcess:
    process: asyncio.subprocess.Process
    logs: list[dict[str, Any]] = field(default_factory=list)
    raw: list[str] = field(default_factory=list)
    _reader: asyncio.Task[None] | None = None

    def start_reading(self) -> None:
        self._reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        assert self.process.stdout is not None
        while line := await self.process.stdout.readline():
            text = line.decode()
            self.raw.append(text)
            self.logs.append(json.loads(text))  # every line on stdout is one JSON record

    def actions(self) -> list[str]:
        return [entry["action"] for entry in self.logs]

    async def until(self, action: str, seconds: float = START_SECONDS) -> dict[str, Any]:
        deadline = time.monotonic() + seconds
        while True:
            for entry in self.logs:
                if entry["action"] == action:
                    return entry
            assert self.process.returncode is None, f"exited before {action}: {self.actions()}"
            assert time.monotonic() < deadline, f"no {action}: {self.actions()}"
            await asyncio.sleep(0.05)

    async def stop(self, signum: int = signal.SIGTERM) -> tuple[int, float]:
        """Signal the worker; return its exit code and how long it took to exit."""
        started = time.monotonic()
        self.process.send_signal(signum)
        code = await asyncio.wait_for(self.process.wait(), GRACE_SECONDS)
        elapsed = time.monotonic() - started
        if self._reader is not None:
            await self._reader
        return code, elapsed

    async def stderr(self) -> bytes:
        assert self.process.stderr is not None
        return await self.process.stderr.read()

    def text(self) -> str:
        return "".join(self.raw)


@contextlib.asynccontextmanager
async def worker(stack: Stack, *module: str, **env: str) -> AsyncIterator[WorkerProcess]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        *(module or ("payments.worker.main",)),
        env=stack.env(**env),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        cwd=ROOT,
    )
    child = WorkerProcess(process)
    child.start_reading()
    try:
        yield child
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


@pytest.fixture
async def stack(
    pg_server: pg.PgServer, rabbit_server: RabbitServer, vhost: str, tmp_path: Path
) -> AsyncIterator[Stack]:
    secrets_dir = tmp_path / "secrets"
    secrets_dir.mkdir(mode=0o700)
    webhook_key = secrets.token_hex(32)
    async with worker_database(pg_server) as db:
        files = {
            "webhook_key": webhook_key,
            "db_worker_password": db.worker_password.get_secret_value(),
            "amqp_password": rabbit_server.password.get_secret_value(),
        }
        for name, value in files.items():
            (secrets_dir / name).write_text(value, encoding="utf-8")
            (secrets_dir / name).chmod(0o600)
        yield Stack(db, rabbit_server, vhost, secrets_dir, tmp_path / "heartbeat.json", webhook_key)


def healthy(stack: Stack) -> bool:
    return check_worker(stack.heartbeat, HEARTBEAT_INTERVAL).healthy


async def wait_healthy(stack: Stack) -> None:
    async def probe() -> bool:
        return healthy(stack)

    await eventually(probe, bool, START_SECONDS)


def assert_clean_output(child: WorkerProcess, stack: Stack, stderr: bytes) -> None:
    assert stderr == b""
    assert {entry["service"] for entry in child.logs} == {"worker"}
    output = child.text()
    for secret in stack.secret_values:
        assert secret not in output
    assert "webhook-mock" not in output  # no URL in the log (§7.3)
    assert "Traceback" not in output


async def settled_in_flight(stack: Stack, payment_id: UUID, pause: float = 0.5) -> None:
    """The first task of ``payment_id`` is published and the handler is in the emulator."""

    async def published() -> Any:
        return await stack.first_task(payment_id)

    await eventually(published, lambda row: row["published_at"] is not None)
    # The delivery reaches the idle subscriber within milliseconds; the emulator takes 2–5 s.
    await asyncio.sleep(pause)
    task = await stack.first_task(payment_id)
    assert task["handled_at"] is None
    assert (await stack.payment(payment_id))["status"] == "pending"


@pytest.mark.case("PAY-03", "OPS-07")
async def test_module_processes_payments_and_returns_the_delivery_on_sigterm(
    stack: Stack,
) -> None:
    async with worker(stack, SHUTDOWN_SECONDS="0.1") as child:
        await child.until("worker.started")
        await wait_healthy(stack)

        # A full payment: T1 → Publisher → handler → webhook attempts → DLQ.
        first = await stack.create_payment()

        async def payment_of_first() -> Any:
            return await stack.payment(first)

        settled = await eventually(
            payment_of_first, lambda row: row["webhook_status"] == "dead_letter", 60
        )
        assert settled["status"] == "succeeded"
        assert settled["webhook_attempts"] == 3
        assert settled["last_webhook_error"] in {"network_error", "timeout"}

        def dead_letter_queued() -> int:
            return stack.queue(rabbit.QUEUE_DLQ)[0]

        async def dlq_depth() -> int:
            return dead_letter_queued()

        await eventually(dlq_depth, lambda depth: depth == 1)
        assert healthy(stack)

        # SIGTERM while the handler is inside the emulator; the drain (0.1 s) is far shorter
        # than the emulator (2–5 s): the delivery goes back to the queue unacknowledged.
        second = await stack.create_payment()
        await settled_in_flight(stack, second, pause=0.1)
        code, elapsed = await child.stop()
        stderr = await child.stderr()

    assert code == 0
    assert elapsed < GRACE_SECONDS
    assert not stack.heartbeat.exists()
    assert (await stack.payment(second))["status"] == "pending"
    assert (await stack.first_task(second))["handled_at"] is None
    assert stack.queue(rabbit.QUEUE_WORK) == (1, 0)  # back in the queue, not acknowledged
    actions = child.actions()
    assert actions.index("worker.shutdown_requested") < actions.index("worker.stopped")
    assert actions[-1] == "worker.stopped", json.dumps(child.logs[-8:])
    assert child.logs[-1]["exit_code"] == 0
    assert "worker.component_failed" not in actions
    assert_clean_output(child, stack, stderr)

    # The next process gets the redelivered message and finishes the payment.
    async with worker(stack) as again:
        await again.until("worker.started")

        async def payment_of_second() -> Any:
            return await stack.payment(second)

        done = await eventually(payment_of_second, lambda row: row["status"] != "pending")
        assert done["status"] == "succeeded"
        assert done["process_attempts"] == 1
        code, _ = await again.stop(signal.SIGINT)
        stderr = await again.stderr()
    assert code == 0
    assert_clean_output(again, stack, stderr)


@pytest.mark.case("PAY-03", "OPS-07")
async def test_webhook_reaches_the_mock_and_sigterm_waits_for_the_handler(
    stack: Stack, tmp_path: Path
) -> None:
    mock_port = _free_port()
    key_file = stack.secrets_dir / "webhook_key"
    mock = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "webhook_mock",
        env={
            **_measured_env(),
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(ROOT / "mock"),
            "MOCK_HOST": pg.HOST,
            "MOCK_PORT": str(mock_port),
            "MOCK_DB_PATH": str(tmp_path / "mock.sqlite3"),
            "MOCK_WEBHOOK_KEY_FILE": str(key_file),
        },
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
        cwd=ROOT,
    )
    try:
        async with (
            httpx.AsyncClient(base_url=f"http://{pg.HOST}:{mock_port}") as client,
            worker(stack, "tests.worker_main_child", IT_WEBHOOK_MOCK_PORT=str(mock_port)) as child,
        ):

            async def mock_up() -> bool:
                with contextlib.suppress(httpx.TransportError):
                    return (await client.get("/health")).status_code == 200
                return False

            await eventually(mock_up, bool)
            await child.until("worker.started")
            await wait_healthy(stack)

            payment_id = await stack.create_payment()

            async def delivered() -> Any:
                return await stack.payment(payment_id)

            row = await eventually(delivered, lambda r: r["webhook_status"] == "delivered")
            assert row["status"] == "succeeded"
            assert row["webhook_attempts"] == 1
            event = await client.get(f"/internal/events/{row['event_id']}")
            assert event.status_code == 200
            # The mock verified the signature with the same key before it counted the event.
            view = event.json()
            assert (view["payment_id"], view["calls"], view["effects"]) == (str(payment_id), 1, 1)
            assert healthy(stack)

            # SIGTERM in the emulator with the default drain (20 s): the handler finishes,
            # commits T2 and acknowledges before the process exits.
            second = await stack.create_payment()
            await settled_in_flight(stack, second)
            code, elapsed = await child.stop()
            stderr = await child.stderr()
    finally:
        mock.terminate()
        await mock.wait()

    assert code == 0
    assert elapsed < GRACE_SECONDS
    finished = await stack.payment(second)
    assert finished["status"] == "succeeded"
    assert (await stack.first_task(second))["handled_at"] is not None
    assert stack.queue(rabbit.QUEUE_WORK) == (0, 0)
    assert not stack.heartbeat.exists()
    assert child.logs[-1]["action"] == "worker.stopped"
    assert child.logs[-1]["exit_code"] == 0
    assert_clean_output(child, stack, stderr)


@pytest.mark.case("MQ-01")
async def test_topology_mismatch_stops_the_start(stack: Stack) -> None:
    connection = await aio_pika.connect(
        host=stack.rabbit.host,
        port=stack.rabbit.port,
        virtualhost=stack.vhost,
        login=stack.rabbit.user,
        password=stack.rabbit.password.get_secret_value(),
    )
    try:
        channel = await connection.channel()
        # Same name, other arguments: only an operator may resolve this (§5.1).
        await channel.declare_queue(rabbit.QUEUE_WORK, durable=True)
    finally:
        await connection.close()

    async with worker(stack) as child:
        code = await asyncio.wait_for(child.process.wait(), START_SECONDS)
        assert child._reader is not None
        await child._reader
        stderr = await child.stderr()

    assert code == 1
    errors = [entry for entry in child.logs if entry["level"] == "ERROR"]
    assert [entry["action"] for entry in errors] == [
        "worker.topology_rejected",
        "worker.start_failed",
    ]
    rejected, failed = errors
    assert rejected["component"] == rabbit.QUEUE_WORK
    assert rejected["reason"] == "precondition_failed"
    assert failed["error_code"] == rejected["error_code"] == "TopologyMismatch"
    assert "worker.started" not in child.actions()
    assert not stack.heartbeat.exists()
    assert_clean_output(child, stack, stderr)
