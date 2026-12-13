"""The worker as a child process: environment, output, stop and the webhook mock next to it.

Shared by the process tests (``test_worker_process.py``) and the fault suite (``tests/fault``,
``tests/concurrency``). Each stack has a database of its own (migrations applied, worker role
as in the init script) and a vhost of its own; the secrets are files in a temporary directory.
Payments are created by the API's repository (T1 and ``NOTIFY``), exactly as
``POST /api/v1/payments`` does.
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
from aio_pika.abc import AbstractIncomingMessage

from payments.adapters import rabbit
from payments.db.repo import PgPaymentRepository
from payments.domain.constants import MOCK_WEBHOOK_URL
from payments.tools.health import check_worker
from tests.integration import pg
from tests.integration.outbox_pg import OutboxDatabase
from tests.integration.rabbit_support import RabbitServer
from tests.integration.support import new_payment
from tests.integration.worker_pg import worker_database
from webhook_mock.store import Store

ROOT = Path(__file__).resolve().parents[2]
HEARTBEAT_INTERVAL = 0.2
START_SECONDS = 30.0
# compose: stop_grace_period 30 s; the worker must be gone well before Docker would SIGKILL.
GRACE_SECONDS = 30.0


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind((pg.HOST, 0))
        port: int = sock.getsockname()[1]
        return port


def measured_env() -> dict[str, str]:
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
            **measured_env(),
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
        """``(ready, unacknowledged)`` as ``rabbitmqctl`` in the broker container sees it."""
        row = self.rabbit.queues(self.vhost)[name]
        return row["messages_ready"], row["messages_unacknowledged"]

    async def queue_state(self, name: str) -> tuple[int, int]:
        """``(ready messages, consumers)`` of ``name`` over AMQP (passive declare), no Docker."""
        connection = await aio_pika.connect(
            host=self.rabbit.host,
            port=self.rabbit.port,
            virtualhost=self.vhost,
            login=self.rabbit.user,
            password=self.rabbit.password.get_secret_value(),
        )
        try:
            channel = await connection.channel()
            declared = (await channel.declare_queue(name, passive=True)).declaration_result
        finally:
            await connection.close()
        return declared.message_count or 0, declared.consumer_count or 0

    async def create_payment(self, *, simulate_decline: bool = False) -> UUID:
        """T1 through the API's repository: payment, first task and NOTIFY.

        ``simulate_decline`` is the stored draw of §6.2, fixed here instead of drawn.
        """
        engine = self.db.worker_engine(pool_size=1)
        try:
            payment = new_payment(webhook_url=MOCK_WEBHOOK_URL, simulate_decline=simulate_decline)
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

    async def fetchval(self, query: str, *args: Any) -> Any:
        connection = await self.db.admin()
        try:
            return await connection.fetchval(query, *args)
        finally:
            await connection.close()

    async def fetch(self, query: str, *args: Any) -> list[Any]:
        connection = await self.db.admin()
        try:
            rows: list[Any] = await connection.fetch(query, *args)
        finally:
            await connection.close()
        return rows

    async def payment(self, payment_id: UUID) -> Any:
        return await self.fetchrow("SELECT * FROM payments WHERE id = $1", payment_id)

    async def first_task(self, payment_id: UUID) -> Any:
        return await self.fetchrow(
            "SELECT * FROM outbox WHERE payment_id = $1 AND kind = 'payment.process' "
            "ORDER BY id LIMIT 1",
            payment_id,
        )

    async def dead_letters(self) -> list[AbstractIncomingMessage]:
        """Take every message out of ``payments.dlq``, as an operator reading it would."""
        connection = await aio_pika.connect(
            host=self.rabbit.host,
            port=self.rabbit.port,
            virtualhost=self.vhost,
            login=self.rabbit.user,
            password=self.rabbit.password.get_secret_value(),
        )
        try:
            channel = await connection.channel()
            queue = await channel.get_queue(rabbit.QUEUE_DLQ, ensure=False)
            messages = []
            while (message := await queue.get(no_ack=True, fail=False)) is not None:
                messages.append(message)
        finally:
            await connection.close()
        return messages

    async def tasks(self, payment_id: UUID, kind: str | None = None) -> list[Any]:
        """The outbox rows of a payment in creation order, optionally of one kind."""
        return await self.fetch(
            "SELECT * FROM outbox WHERE payment_id = $1 AND ($2::text IS NULL OR kind = $2) "
            "ORDER BY created_at, attempt, id",
            payment_id,
            kind,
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

    def entries(self, action: str) -> list[dict[str, Any]]:
        return [entry for entry in self.logs if entry["action"] == action]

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
        await self.drain()
        return code, elapsed

    async def kill(self) -> None:
        """SIGKILL: no handler runs, nothing is closed, nothing is acknowledged."""
        code, _ = await self.stop(signal.SIGKILL)
        assert code == -signal.SIGKILL

    async def drain(self) -> None:
        """Wait until the output of an exited process is read to the end."""
        if self._reader is not None:
            await self._reader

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


@contextlib.asynccontextmanager
async def worker_stack(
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


@dataclass(frozen=True)
class WebhookMock:
    """The real mock (``python -m webhook_mock``) on a free loopback port.

    ``store`` is its SQLite file: scripted responses are queued there, as the mock's own CLI
    does (spec §7.1), and the counters are read from it.
    """

    port: int
    store: Store
    client: httpx.AsyncClient

    async def event(self, event_id: UUID) -> dict[str, Any]:
        response = await self.client.get(f"/internal/events/{event_id}")
        assert response.status_code == 200, response.status_code
        view: dict[str, Any] = response.json()
        return view


@contextlib.asynccontextmanager
async def webhook_mock(stack: Stack, tmp_path: Path) -> AsyncIterator[WebhookMock]:
    port = free_port()
    db_path = tmp_path / "mock.sqlite3"
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "webhook_mock",
        env={
            **measured_env(),
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(ROOT / "mock"),
            "MOCK_HOST": pg.HOST,
            "MOCK_PORT": str(port),
            "MOCK_DB_PATH": str(db_path),
            "MOCK_WEBHOOK_KEY_FILE": str(stack.secrets_dir / "webhook_key"),
        },
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
        cwd=ROOT,
    )
    try:
        async with httpx.AsyncClient(base_url=f"http://{pg.HOST}:{port}") as client:

            async def mock_up() -> bool:
                with contextlib.suppress(httpx.TransportError):
                    return (await client.get("/health")).status_code == 200
                return False

            await eventually(mock_up, bool)
            yield WebhookMock(port, Store(db_path), client)
    finally:
        process.terminate()
        await process.wait()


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
