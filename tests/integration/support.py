"""Helpers shared by the integration tests."""

from __future__ import annotations

import asyncio
import contextlib
import json
import secrets
import signal
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID, uuid7

import httpx
from starlette.types import ASGIApp, Message

from payments.application.create_payment import CreatePayment, PaymentInput
from payments.application.ports import NewPayment
from payments.domain.constants import TaskKind
from payments.domain.messages import build_envelope
from tests.api_support import BODY
from tests.api_support import post as _post

# The real settings accept only 64 hex characters as the API key (spec §8.2).
API_KEY = secrets.token_hex(32)
AUTH = {"X-API-Key": API_KEY}
HEADERS = {**AUTH, "Content-Type": "application/json"}
LOOPBACK = "127.0.0.1"
START_DEADLINE_SECONDS = 20.0


async def post(
    c: httpx.AsyncClient,
    data: Any = None,
    key: str | None = "key-1",
    *,
    headers: dict[str, str] | list[tuple[str, str]] | None = None,
) -> httpx.Response:
    """``POST /api/v1/payments`` with this suite's API key."""
    return await _post(c, data, key, headers=headers if headers is not None else HEADERS)


@asynccontextmanager
async def lifespan(app: ASGIApp) -> AsyncIterator[None]:
    """Drive the ASGI lifespan protocol, as uvicorn does, around the block."""
    to_app: asyncio.Queue[Message] = asyncio.Queue()
    from_app: asyncio.Queue[Message] = asyncio.Queue()

    async def receive() -> Message:
        return await to_app.get()

    async def send(message: Message) -> None:
        await from_app.put(message)

    scope = {"type": "lifespan", "asgi": {"version": "3.0"}, "state": {}}

    async def run() -> None:
        await app(scope, receive, send)

    task = asyncio.create_task(run())
    await to_app.put({"type": "lifespan.startup"})
    started = await from_app.get()
    assert started["type"] == "lifespan.startup.complete", started
    try:
        yield
    finally:
        await to_app.put({"type": "lifespan.shutdown"})
        stopped = await from_app.get()
        assert stopped["type"] == "lifespan.shutdown.complete", stopped
        await task


def new_key(prefix: str = "it") -> str:
    """A fresh idempotency key: tests share one database and never collide."""
    return f"{prefix}-{secrets.token_hex(12)}"


def body(**changes: Any) -> dict[str, Any]:
    data = dict(BODY)
    data.update(changes)
    return data


def new_payment(key: str | None = None, **changes: Any) -> NewPayment:
    """A valid T1 input, as the use case would build it."""
    payment_id, task_id = uuid7(), uuid7()
    request = PaymentInput(
        amount=Decimal("1500.00"),
        currency="RUB",
        description="Заказ 1042",
        metadata={"order_id": "1042"},
        webhook_url=BODY["webhook_url"],
    )
    values: dict[str, Any] = {
        "payment_id": payment_id,
        "idempotency_key": key or new_key("repo"),
        "request_hash": CreatePayment.fingerprint(request),
        "amount": request.amount,
        "currency": request.currency,
        "description": request.description,
        "metadata": request.metadata,
        "webhook_url": request.webhook_url,
        "simulate_decline": False,
        "request_id": uuid7(),
        "task_id": task_id,
        "task_payload": build_envelope(
            kind=TaskKind.PAYMENT_PROCESS,
            message_id=str(task_id),
            payment_id=str(payment_id),
            attempt=1,
        ).model_dump(mode="json"),
    }
    values.update(changes)
    return NewPayment(**values)


async def payment_row(conn: Any, key: str) -> Any:
    return await conn.fetchrow("SELECT * FROM payments WHERE idempotency_key = $1", key)


async def outbox_rows(conn: Any, payment_id: UUID) -> list[Any]:
    rows: list[Any] = await conn.fetch(
        "SELECT * FROM outbox WHERE payment_id = $1 ORDER BY id", payment_id
    )
    return rows


async def count_by_key(conn: Any, key: str) -> int:
    count: int = await conn.fetchval(
        "SELECT count(*) FROM payments WHERE idempotency_key = $1", key
    )
    return count


async def hold_key(conn: Any, key: str) -> NewPayment:
    """Insert a payment for ``key`` in an open transaction of ``conn`` (not committed).

    The row has the fingerprint of :data:`BODY`, so after COMMIT a POST of ``BODY`` with the
    same key is a replay and any other body is a conflict.
    """
    payment = new_payment(key)
    await conn.execute("BEGIN")
    await conn.execute(
        """
        INSERT INTO payments (id, idempotency_key, request_hash, amount, currency, description,
            metadata, webhook_url, status, simulate_decline, process_attempts, created_at,
            updated_at, webhook_status, webhook_attempts)
        VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, 'pending', false, 0, now(), now(),
            'not_ready', 0)
        """,
        payment.payment_id,
        key,
        payment.request_hash,
        payment.amount,
        payment.currency,
        payment.description,
        json.dumps(payment.metadata),
        payment.webhook_url,
    )
    return payment


async def finish(conn: Any, payment_id: UUID, outcome: str) -> None:
    """Move a pending payment to a final state, as the worker's T2 would (spec §4.3)."""
    failure = "declined" if outcome == "failed" else None
    await conn.execute(
        """
        UPDATE payments SET status = $2, failure_code = $3, process_attempts = 1,
            processed_at = now(), event_id = $4, webhook_status = 'scheduled',
            next_attempt_at = now(), updated_at = now()
        WHERE id = $1 AND status = 'pending'
        """,
        payment_id,
        outcome,
        failure,
        uuid7(),
    )


async def wait_for_lock_waiters(conn: Any, count: int, deadline_seconds: float = 10.0) -> None:
    """Block until ``count`` backends wait on a lock (e.g. a conflicting INSERT)."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + deadline_seconds
    while True:
        waiting: int = await conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
        )
        if waiting >= count:
            return
        if loop.time() > deadline:
            raise AssertionError(f"{waiting} of {count} sessions are waiting on a lock")
        await asyncio.sleep(0.02)


def db_events(records: list[Any], action: str = "db.unavailable") -> list[dict[str, Any]]:
    """Structured fields of ``action`` log records captured by ``caplog``."""
    return [
        dict(record.fields)
        for record in records
        if record.getMessage() == action and isinstance(getattr(record, "fields", None), dict)
    ]


def free_port(host: str = LOOPBACK) -> int:
    """A port nobody listens on right now, for the process the test starts next."""
    with socket.socket() as sock:
        sock.bind((host, 0))
        port: int = sock.getsockname()[1]
        return port


def log_tail(log: Path) -> str:
    return log.read_text(errors="replace")[-2000:]


async def wait_live(
    base_url: str, process: asyncio.subprocess.Process, log: Path | None = None
) -> None:
    """Poll ``/health/live`` until the API answers 200; fail if the process exits first."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + START_DEADLINE_SECONDS
    async with httpx.AsyncClient(base_url=base_url) as c:
        while True:
            exited = log_tail(log) if log is not None else "the API process exited during start"
            assert process.returncode is None, exited
            with contextlib.suppress(httpx.TransportError):  # not listening yet
                if (await c.get("/health/live", headers=AUTH)).status_code == 200:
                    return
            assert loop.time() < deadline, "the API did not start"
            await asyncio.sleep(0.1)


async def stop_process(process: asyncio.subprocess.Process, deadline_seconds: float) -> None:
    """SIGTERM and wait; a process still running at the deadline is killed and reaped.

    The test then fails on the hang instead of leaving the process behind with its port and
    database sessions, where it would disturb every test after it. A teardown cancelled
    while waiting kills and reaps it too. A process that exits on its own between the check
    and the signal is not an error (``ProcessLookupError``).
    """
    try:
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                process.send_signal(signal.SIGTERM)
        await asyncio.wait_for(process.wait(), deadline_seconds)
    except TimeoutError:
        raise AssertionError(f"still running {deadline_seconds} s after SIGTERM") from None
    finally:
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            await process.wait()
