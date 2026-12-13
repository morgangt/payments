"""Helpers of the fault and concurrency scenarios with the worker as a child process.

The child is ``tests.barrier_worker_child``: the production worker with the test barriers of
:mod:`tests.barriers` and the webhook mock reachable as ``webhook-mock:8080``. The Publisher
gets the shortest lease the settings allow (``PUBLISH_TIMEOUT_SECONDS + 10``), so a row
leased by a killed process is published again after 11 s instead of 30 s.

All waits are bounded and say what they waited for; none of them is a pause for
synchronisation.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator
from typing import Any, Final
from uuid import UUID

import aio_pika

from payments.adapters import rabbit
from payments.domain.constants import GatewayFailureMode
from payments.worker.main import PUBLISHER_CONNECTION_NAME
from tests.barriers import Barriers, Point
from tests.integration.worker_process import (
    Stack,
    WebhookMock,
    WorkerProcess,
    eventually,
    worker,
)

CHILD: Final = "tests.barrier_worker_child"
SETTLE_SECONDS: Final = 60.0
CHILD_ENV: Final = {"PUBLISH_TIMEOUT_SECONDS": "1", "OUTBOX_LEASE_SECONDS": "11"}


@contextlib.asynccontextmanager
async def fault_worker(
    stack: Stack,
    webhook: WebhookMock,
    barriers: Barriers,
    *armed: Point,
    gateway_mode: GatewayFailureMode | None = None,
) -> AsyncIterator[WorkerProcess]:
    """A started worker child that stops at ``armed``; killed on exit if still running."""
    env = {
        **CHILD_ENV,
        "IT_WEBHOOK_MOCK_PORT": str(webhook.port),
        **barriers.env(*armed, gateway_mode=gateway_mode),
    }
    async with worker(stack, CHILD, **env) as child:
        await child.until("worker.started")
        yield child


async def settled(stack: Stack, payment_id: UUID, status: str = "delivered") -> Any:
    """The payment once its webhook reached ``status``."""

    async def payment() -> Any:
        return await stack.payment(payment_id)

    return await eventually(payment, lambda row: row["webhook_status"] == status, SETTLE_SECONDS)


async def queue_drained(stack: Stack, name: str = rabbit.QUEUE_WORK) -> None:
    """No ready and no unacknowledged message left in ``name``."""

    async def depth() -> tuple[int, int]:
        return stack.queue(name)

    await eventually(depth, lambda value: value == (0, 0), SETTLE_SECONDS)


async def requeued(stack: Stack, at_least: int = 1) -> tuple[int, int]:
    """After a kill: the unacknowledged delivery is back in ``payments.new``, none is held."""

    async def depth() -> tuple[int, int]:
        return stack.queue(rabbit.QUEUE_WORK)

    return await eventually(depth, lambda value: value[1] == 0 and value[0] >= at_least)


def payload(row: Any) -> dict[str, Any]:
    value: dict[str, Any] = json.loads(row["payload"])
    return value


def ids(rows: list[Any]) -> list[UUID]:
    return [row["id"] for row in rows]


def for_payment(child: WorkerProcess, action: str, payment_id: UUID) -> list[dict[str, Any]]:
    return [entry for entry in child.entries(action) if entry.get("payment_id") == str(payment_id)]


def gateway_calls(child: WorkerProcess, payment_id: UUID) -> list[str]:
    """Outcomes the emulator logged for the payment: one per call."""
    return [
        entry["action"]
        for entry in child.logs
        if entry["action"].startswith("gateway.") and entry.get("payment_id") == str(payment_id)
    ]


def duplicates(child: WorkerProcess, message_id: UUID) -> list[dict[str, Any]]:
    return [
        entry
        for entry in child.entries("task.duplicate")
        if entry.get("message_id") == str(message_id)
    ]


def close_consumer_connection(stack: Stack) -> None:
    """Close the subscriber's AMQP connection from the broker side, as a network loss would.

    The Publisher's connection carries its own name and stays open.
    """
    # The table output: the JSON formatter does not keep the Erlang pid in a form
    # close_connection accepts.
    listing = stack.rabbit.ctl(
        "list_connections", "-p", stack.vhost, "--no-table-headers", "pid", "client_properties"
    )
    rows = [line.split("\t", 1) for line in listing.splitlines() if line.strip()]
    consumers = [pid for pid, properties in rows if PUBLISHER_CONNECTION_NAME not in properties]
    assert len(consumers) == 1, f"expected the one subscriber connection among {len(rows)}"
    stack.rabbit.ctl("close_connection", consumers[0], "fault test: connection lost")


async def dead_letters(stack: Stack) -> list[tuple[str | None, str | None]]:
    """``(message_id, type)`` of every message in ``payments.dlq``; the queue is emptied."""
    connection = await aio_pika.connect(
        host=stack.rabbit.host,
        port=stack.rabbit.port,
        virtualhost=stack.vhost,
        login=stack.rabbit.user,
        password=stack.rabbit.password.get_secret_value(),
    )
    found: list[tuple[str | None, str | None]] = []
    try:
        channel = await connection.channel()
        queue = await channel.get_queue(rabbit.QUEUE_DLQ, ensure=False)
        while (message := await queue.get(fail=False)) is not None:
            found.append((message.message_id, message.type))
            await message.ack()
    finally:
        await connection.close()
    return found
