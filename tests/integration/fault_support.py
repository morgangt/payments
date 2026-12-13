"""Helpers of the fault and concurrency scenarios with the worker as a child process.

The child is ``tests.barrier_worker_child``: the production worker with the test barriers of
:mod:`tests.barriers` and the webhook mock reachable as ``webhook-mock:8080``. The Publisher
keeps the default publish timeout (5 s), so a slow confirm on a loaded machine is not a
failure that publishes the row again, and gets the shortest lease the settings then allow
(``PUBLISH_TIMEOUT_SECONDS + 10`` = 15 s instead of 30 s): a row leased by a killed process
is published again 15 s after its claim.

**The confirm → published_at window.** The broker delivers a message as soon as it confirms
it, so the handler can reach T2 — and lock the task row — before the Publisher's closing
UPDATE has run (spec §4.2). A process killed in that window leaves the row leased without
``published_at``, and the next Publisher sends it again when the lease expires. That window
is FLT-02's own scenario; every other crash scenario first lets the Publisher finish
(:func:`published_then_charged`), so its outcome does not depend on who won that race.

All waits are bounded and say what they waited for; none of them is a pause for
synchronisation. Nothing here needs Docker: the queues are read over AMQP (a passive declare
gives the ready messages and the consumers), and a lost broker connection is a TCP relay in
the test process cutting the worker's links (:class:`BrokerLink`).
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
from tests.barriers import Barriers, Point
from tests.integration.worker_pg import PgProxy
from tests.integration.worker_process import (
    Stack,
    WebhookMock,
    WorkerProcess,
    eventually,
    worker,
)

CHILD: Final = "tests.barrier_worker_child"
SETTLE_SECONDS: Final = 60.0
PUBLISH_TIMEOUT_SECONDS: Final = 5
LEASE_SECONDS: Final = PUBLISH_TIMEOUT_SECONDS + 10  # the minimum WorkerSettings accept
CHILD_ENV: Final = {
    "PUBLISH_TIMEOUT_SECONDS": str(PUBLISH_TIMEOUT_SECONDS),
    "OUTBOX_LEASE_SECONDS": str(LEASE_SECONDS),
}


@contextlib.asynccontextmanager
async def fault_worker(
    stack: Stack,
    webhook: WebhookMock,
    barriers: Barriers,
    *armed: Point,
    gateway_mode: GatewayFailureMode | None = None,
    broker: BrokerLink | None = None,
) -> AsyncIterator[WorkerProcess]:
    """A started worker child that stops at ``armed``; killed on exit if still running.

    With ``broker`` the child reaches RabbitMQ through that relay.
    """
    env = {
        **CHILD_ENV,
        "IT_WEBHOOK_MOCK_PORT": str(webhook.port),
        **barriers.env(*armed, gateway_mode=gateway_mode),
    }
    if broker is not None:
        env["AMQP_PORT"] = str(broker.port)
    async with worker(stack, CHILD, **env) as child:
        await child.until("worker.started")
        yield child


async def settled(stack: Stack, payment_id: UUID, status: str = "delivered") -> Any:
    """The payment once its webhook reached ``status``."""

    async def payment() -> Any:
        return await stack.payment(payment_id)

    return await eventually(payment, lambda row: row["webhook_status"] == status, SETTLE_SECONDS)


async def published(stack: Stack, payment_id: UUID, kind: str, attempt: int) -> Any:
    """The task ``kind`` № ``attempt`` of the payment once the Publisher recorded the confirm."""

    async def task() -> Any:
        return await stack.fetchrow(
            "SELECT * FROM outbox WHERE payment_id = $1 AND kind = $2 AND attempt = $3",
            payment_id,
            kind,
            attempt,
        )

    return await eventually(task, lambda row: row is not None and row["published_at"] is not None)


async def published_then_charged(
    stack: Stack, barriers: Barriers, child: WorkerProcess, payment_id: UUID, attempt: int = 1
) -> None:
    """Hold the handler in the emulator until ``payment.process`` № ``attempt`` is marked
    published, then let it go on (the child must have ``Point.GATEWAY`` armed).

    The handler is outside any transaction there, so nothing it holds can delay the
    Publisher's UPDATE; from here on the crash under test is the only thing that happens.
    """
    hit = await barriers.hit(
        Point.GATEWAY,
        child.process,
        seconds=SETTLE_SECONDS,
        payment_id=str(payment_id),
        attempt=attempt,
    )
    await published(stack, payment_id, "payment.process", attempt)
    await hit.release()


async def stopped_clean(child: WorkerProcess, stack: Stack) -> None:
    """SIGTERM, exit code 0, and nothing left in ``payments.new``.

    The stop drains the handler in flight and closes the subscription; a delivery that was
    never acknowledged would be back in the queue now, so an empty queue proves every one of
    them was acked.
    """
    code, _ = await child.stop()
    assert code == 0, child.actions()[-8:]

    async def state() -> tuple[int, int]:
        return await stack.queue_state(rabbit.QUEUE_WORK)

    await eventually(state, lambda value: value == (0, 0))


async def requeued(stack: Stack, at_least: int = 1) -> int:
    """After a kill: no consumer is left and the unacknowledged delivery is ready again."""

    async def state() -> tuple[int, int]:
        return await stack.queue_state(rabbit.QUEUE_WORK)

    ready, _ = await eventually(state, lambda value: value[1] == 0 and value[0] >= at_least)
    return ready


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


class BrokerLink:
    """The worker's network path to RabbitMQ: a TCP relay in this process that can be cut.

    :meth:`cut` resets every open link at once, as a lost network would: the broker closes
    the connections and requeues what they had not acknowledged, the worker's robust
    connections reconnect through the relay.
    """

    def __init__(self, stack: Stack) -> None:
        self._relay = PgProxy(stack.rabbit.host, stack.rabbit.port)  # a plain TCP relay

    @property
    def port(self) -> int:
        return self._relay.port

    def cut(self) -> None:
        self._relay.cut()
        self._relay.down = False  # new connections pass again

    @classmethod
    @contextlib.asynccontextmanager
    async def open(cls, stack: Stack) -> AsyncIterator[BrokerLink]:
        link = cls(stack)
        await link._relay.start()
        try:
            yield link
        finally:
            await link._relay.close()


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
