"""The worker process end to end: ``python -m payments.worker.main`` against a real PostgreSQL
and RabbitMQ (spec §2, §5.3, §6.1, §7.3, §8.4).

Each test gets a database of its own (migrations applied, worker role as in the init script)
and a vhost of its own; the secrets are files in a temporary directory. Payments are created
by the API's repository (T1 and ``NOTIFY``), exactly as ``POST /api/v1/payments`` does.

The compose mock URL cannot be resolved on the host, so the tests of a delivered webhook run
the same entry point through ``tests/worker_main_child.py``, which only routes
``webhook-mock:8080`` to the real mock started here, or ``tests/worker_gateway_child.py``,
which also builds the emulator in a given mode with the shortest pause (2 s). The full payment
of PAY-03 runs the same child with ``webhook-mock:8080`` routed to a loopback port nobody
listens on: every delivery is refused, wherever the test runs (inside ``qa`` the name resolves
to the test stack's own mock), which exercises the retry schedule and the DLQ on the way. The
other tests run the module itself and deliver no webhook.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import signal
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import aio_pika
import pytest

from payments.adapters import rabbit
from payments.domain.constants import GatewayFailureMode, TaskKind
from tests.integration.support import free_port
from tests.integration.worker_process import (
    GRACE_SECONDS,
    START_SECONDS,
    Stack,
    WebhookMock,
    WorkerProcess,
    assert_clean_output,
    eventually,
    healthy,
    wait_healthy,
    webhook_mock,
    worker,
)
from webhook_mock.store import Mode, Scripted

pytestmark = [pytest.mark.integration, pytest.mark.timeout(240)]

# Spec §6.3: the next attempt of a stage is due 2 s, then 4 s after the failed one committed.
STAGE_RETRY_DELAYS = (timedelta(seconds=2), timedelta(seconds=4))
# tests/worker_gateway_child.py: every emulator call takes exactly the shortest pause.
EMULATOR_PAUSE = timedelta(seconds=2)


def gateway_worker(
    stack: Stack, mock: WebhookMock, mode: GatewayFailureMode, *, pause: bool = True
) -> contextlib.AbstractAsyncContextManager[WorkerProcess]:
    """The entry point with the mock reachable and the emulator in ``mode``: 2 s per call, or
    no pause at all with ``pause=False``."""
    return worker(
        stack,
        "tests.worker_gateway_child",
        IT_WEBHOOK_MOCK_PORT=str(mock.port),
        IT_GATEWAY_MODE=mode.value,
        IT_GATEWAY_PAUSE="min" if pause else "0",
    )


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
    refused = {"IT_WEBHOOK_MOCK_PORT": str(free_port())}
    async with worker(stack, "tests.worker_main_child", SHUTDOWN_SECONDS="0.1", **refused) as child:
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
    async with worker(stack, "tests.worker_main_child", **refused) as again:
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


@pytest.mark.case("PAY-09")
async def test_transient_mode_exhausts_the_stage_dead_letters_and_notifies(
    stack: Stack, tmp_path: Path
) -> None:
    """``transient`` end to end (spec §6.2, §6.3): a negative draw fails every attempt."""
    async with (
        webhook_mock(stack, tmp_path) as mock,
        gateway_worker(stack, mock, GatewayFailureMode.TRANSIENT) as child,
    ):
        await child.until("worker.started")
        await wait_healthy(stack)

        payment_id = await stack.create_payment(simulate_decline=True)

        async def payment() -> Any:
            return await stack.payment(payment_id)

        row = await eventually(payment, lambda r: r["webhook_status"] == "delivered", 60)

        async def dlq_depth() -> int:
            return stack.queue(rabbit.QUEUE_DLQ)[0]

        await eventually(dlq_depth, lambda depth: depth == 1)
        view = await mock.event(row["event_id"])
        code, _ = await child.stop()
        stderr = await child.stderr()

    assert code == 0
    assert (row["status"], row["failure_code"]) == ("failed", "processing_exhausted")
    assert (row["process_attempts"], row["webhook_attempts"]) == (3, 1)

    # Three attempts; each retry is due 2 s, then 4 s after the failed attempt committed, and
    # starts no earlier: its emulator call alone takes 2 s after the due time.
    processes = await stack.tasks(payment_id, TaskKind.PAYMENT_PROCESS)
    assert [task["attempt"] for task in processes] == [1, 2, 3]
    assert all(task["handled_at"] is not None for task in processes)
    for failed, retry, delay in zip(processes[:-1], processes[1:], STAGE_RETRY_DELAYS, strict=True):
        assert retry["available_at"] - failed["handled_at"] == delay
        assert retry["published_at"] >= retry["available_at"]
        assert retry["handled_at"] - retry["available_at"] >= EMULATOR_PAUSE
    last = processes[-1]
    assert row["processed_at"] == last["handled_at"]

    # payment.dead is written by the same T2 and published to payments.dlq.
    [dead] = await stack.tasks(payment_id, TaskKind.PAYMENT_DEAD)
    assert (dead["attempt"], dead["available_at"]) == (3, last["handled_at"])
    assert dead["published_at"] is not None
    assert dead["handled_at"] is None
    [message] = await stack.dead_letters()
    assert (message.type, message.message_id) == ("payment.dead", str(dead["id"]))
    assert message.correlation_id == str(payment_id)
    assert json.loads(message.body) == {
        "version": 1,
        "message_id": str(dead["id"]),
        "payment_id": str(payment_id),
        "kind": "payment.dead",
        "attempt": 3,
        "reason": "processing_exhausted",
        "source_message_id": str(last["id"]),
    }

    # The client learns the final refusal once: payment.failed, signature checked by the mock.
    [send] = await stack.tasks(payment_id, TaskKind.WEBHOOK_SEND)
    assert send["available_at"] == row["processed_at"]
    assert (view["payment_id"], view["event_type"], view["status"]) == (
        str(payment_id),
        "payment.failed",
        "failed",
    )
    assert (view["calls"], view["effects"]) == (1, 1)

    unavailable = [entry for entry in child.logs if entry["action"] == "gateway.unavailable"]
    assert [(entry["attempt"], entry["delay_seconds"]) for entry in unavailable] == [
        (1, 2.0),
        (2, 2.0),
        (3, 2.0),
    ]
    retries = [entry for entry in child.logs if entry["action"] == "payment.retry_scheduled"]
    assert [entry["delay_seconds"] for entry in retries] == [2, 4]
    [exhausted] = [entry for entry in child.logs if entry["action"] == "payment.exhausted"]
    assert exhausted["reason"] == "processing_exhausted"
    assert_clean_output(child, stack, stderr)


@pytest.mark.case("RET-03")
async def test_payment_ready_during_a_webhook_retry_delay_is_not_held_back(
    stack: Stack, tmp_path: Path
) -> None:
    """A delayed retry waits in the outbox, not in the queue or the handler (spec §6.3).

    The emulator runs without its pause: the test is about the 4 s retry window, and a 2 s
    emulator call inside it would leave a loaded machine little room.
    """
    async with (
        webhook_mock(stack, tmp_path) as mock,
        gateway_worker(stack, mock, GatewayFailureMode.DECLINED, pause=False) as child,
    ):
        await child.until("worker.started")
        await wait_healthy(stack)
        # The next two deliveries get 500: the third attempt of the first payment waits 4 s.
        mock.store.push_scripted(Scripted(Mode.RESPOND, 500), times=2)

        waiting = await stack.create_payment()

        async def waiting_payment() -> Any:
            return await stack.payment(waiting)

        await eventually(waiting_payment, lambda r: r["webhook_attempts"] == 2, 60)
        ready = await stack.create_payment()

        async def ready_payment() -> Any:
            return await stack.payment(ready)

        await eventually(waiting_payment, lambda r: r["webhook_status"] == "delivered", 60)
        await eventually(ready_payment, lambda r: r["webhook_status"] == "delivered")
        assert mock.store.pending_scripted() == []
        code, _ = await child.stop()
        stderr = await child.stderr()

    assert code == 0
    first, second = await stack.payment(waiting), await stack.payment(ready)
    assert (first["status"], first["webhook_attempts"]) == ("succeeded", 3)
    assert (second["status"], second["webhook_attempts"]) == ("succeeded", 1)
    sends = await stack.tasks(waiting, TaskKind.WEBHOOK_SEND)
    assert [task["attempt"] for task in sends] == [1, 2, 3]
    failed, retry = sends[1], sends[2]
    assert retry["available_at"] - failed["handled_at"] == STAGE_RETRY_DELAYS[1]
    assert retry["published_at"] >= retry["available_at"]  # the retry itself was not rushed

    # The second payment arrived while the retry was waiting and was served in full (emulator,
    # T2, delivery) before the retry was even due.
    [process] = await stack.tasks(ready, TaskKind.PAYMENT_PROCESS)
    assert failed["handled_at"] < process["created_at"] < retry["available_at"]
    assert process["handled_at"] < retry["available_at"]
    assert second["delivered_at"] < retry["available_at"]
    assert second["delivered_at"] < first["delivered_at"]
    delivered = [entry for entry in child.logs if entry["action"] == "webhook.delivered"]
    assert [entry["payment_id"] for entry in delivered] == [str(ready), str(waiting)]
    assert_clean_output(child, stack, stderr)
