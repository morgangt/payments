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
import json
import signal
from pathlib import Path
from typing import Any
from uuid import UUID

import aio_pika
import pytest

from payments.adapters import rabbit
from tests.integration.worker_process import (
    GRACE_SECONDS,
    START_SECONDS,
    Stack,
    assert_clean_output,
    eventually,
    healthy,
    wait_healthy,
    webhook_mock,
    worker,
)

pytestmark = [pytest.mark.integration, pytest.mark.timeout(240)]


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
    async with (
        webhook_mock(stack, tmp_path) as mock,
        worker(stack, "tests.worker_main_child", IT_WEBHOOK_MOCK_PORT=str(mock.port)) as child,
    ):
        await child.until("worker.started")
        await wait_healthy(stack)

        payment_id = await stack.create_payment()

        async def delivered() -> Any:
            return await stack.payment(payment_id)

        row = await eventually(delivered, lambda r: r["webhook_status"] == "delivered")
        assert row["status"] == "succeeded"
        assert row["webhook_attempts"] == 1
        # The mock verified the signature with the same key before it counted the event.
        view = await mock.event(row["event_id"])
        assert (view["payment_id"], view["calls"], view["effects"]) == (str(payment_id), 1, 1)
        assert healthy(stack)

        # SIGTERM in the emulator with the default drain (20 s): the handler finishes,
        # commits T2 and acknowledges before the process exits.
        second = await stack.create_payment()
        await settled_in_flight(stack, second)
        code, elapsed = await child.stop()
        stderr = await child.stderr()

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
