"""Crash and restart of the real worker at the points of spec §6.4 (test plan §9.2 "Fault").

Each scenario runs ``tests.barrier_worker_child`` (the production worker with the barriers of
:mod:`tests.barriers`) against a real PostgreSQL, RabbitMQ and the webhook mock. The child is
stopped exactly at the point under test — SIGKILL while it waits at the barrier, so nothing
after it runs — and a second process is started on the same database, queue and mock. The
other faults come from outside the worker: a restart with SIGTERM (RET-07), the broker
closing the subscriber's connection (MQ-07), a receiver that applies the event and answers
500 (FLT-06, the mock's ``accept_then_fail``). The expected results are read from the
durable state: ``payments`` and ``outbox`` rows, the queues, the events the mock recorded,
and the worker's own log lines where they prove that something did *not* happen again.

"Exactly one logical notification" is the receiver's view (spec §6.3, §7.1): one distinct
``event_id`` with one applied effect, however many HTTP calls carried it.
"""

from __future__ import annotations

from typing import Any

import pytest

from payments.adapters import rabbit
from payments.domain.constants import GatewayFailureMode
from tests.barriers import Barriers, Point
from tests.integration.fault_support import (
    BrokerLink,
    duplicates,
    fault_worker,
    for_payment,
    gateway_calls,
    ids,
    payload,
    published,
    published_then_charged,
    requeued,
    settled,
    stopped_clean,
)
from tests.integration.worker_process import Stack, WebhookMock, eventually
from webhook_mock.store import Mode, Scripted

pytestmark = [pytest.mark.integration, pytest.mark.fault, pytest.mark.timeout(180)]


@pytest.mark.case("FLT-02")
async def test_sigkill_after_confirm_before_published_at_republishes_without_doubling(
    stack: Stack, webhook: WebhookMock, barriers: Barriers
) -> None:
    payment_id = await stack.create_payment()
    process = await stack.first_task(payment_id)
    async with fault_worker(stack, webhook, barriers, Point.CONFIRMED, Point.GATEWAY) as child:
        await barriers.hit(Point.CONFIRMED, child.process, message_id=str(process["id"]))
        # The confirmed message is in the queue: the subscriber of the same process has it.
        await barriers.hit(Point.GATEWAY, child.process, payment_id=str(payment_id))
        await child.kill()

    leased = await stack.first_task(payment_id)
    assert (leased["published_at"], leased["handled_at"]) == (None, None)
    assert leased["lease_token"] is not None
    assert leased["publish_attempts"] == 1
    assert await requeued(stack) == 1

    async with fault_worker(stack, webhook, barriers, Point.GATEWAY) as again:
        # The redelivered copy is held in the emulator until the dead process's lease
        # expires and the new Publisher sends the row again, with the same message_id.
        held = await barriers.hit(Point.GATEWAY, again.process, payment_id=str(payment_id))

        async def first_task() -> Any:
            return await stack.first_task(payment_id)

        republished = await eventually(first_task, lambda row: row["published_at"] is not None)
        assert republished["publish_attempts"] == 2
        # The republished copy is ready behind the one held in the emulator.
        assert await stack.queue_state(rabbit.QUEUE_WORK) == (1, 1)
        await held.release()
        await barriers.pass_through()
        done = await settled(stack, payment_id)
        await stopped_clean(again, stack)

    # The repeat does not double the result: the second copy is a handled duplicate.
    assert [entry["reason"] for entry in duplicates(again, process["id"])] == ["already_handled"]
    assert gateway_calls(again, payment_id) == ["gateway.approved"]
    assert done["process_attempts"] == 1
    assert len(await stack.tasks(payment_id, "webhook.send")) == 1
    view = await webhook.event(done["event_id"])
    assert (view["calls"], view["effects"]) == (1, 1)


@pytest.mark.parametrize(
    ("point", "decline"),
    [
        pytest.param(Point.GATEWAY, False, marks=pytest.mark.case("FLT-03"), id="emulator-approve"),
        pytest.param(Point.GATEWAY, True, marks=pytest.mark.case("FLT-03"), id="emulator-decline"),
        pytest.param(
            Point.T2_BEFORE_COMMIT, False, marks=pytest.mark.case("FLT-04"), id="t2-uncommitted"
        ),
    ],
)
async def test_crash_before_t2_commit_leaves_nothing_and_the_repeat_reproduces_the_draw(
    stack: Stack, webhook: WebhookMock, barriers: Barriers, point: Point, decline: bool
) -> None:
    """FLT-03 stops in the emulator, FLT-04 inside T2.

    The FLT-04 barrier is right before T2's COMMIT: the payment UPDATE, ``handled_at`` and the
    INSERT of the new rows are all written. The plan's point "between the UPDATE and the
    event row" is a strict subset of that transaction; PostgreSQL rolls the whole of it
    back on the crash, so stopping later in the same transaction is the stronger check.
    """
    payment_id = await stack.create_payment(simulate_decline=decline)
    async with fault_worker(stack, webhook, barriers, Point.GATEWAY, point) as child:
        if point is Point.GATEWAY:
            # In the emulator: the Publisher is done before the crash (see fault_support).
            await barriers.hit(point, child.process, payment_id=str(payment_id), attempt=1)
            await published(stack, payment_id, "payment.process", 1)
        else:
            await published_then_charged(stack, barriers, child, payment_id)
            hit = await barriers.hit(point, child.process, payment_id=str(payment_id), attempt=1)
            # The decision is written inside the open T2, invisible to everyone else: no
            # moment shows a final payment without its delivery task (I4).
            assert hit.info["decision"] == "succeeded"
            assert (await stack.payment(payment_id))["status"] == "pending"
            assert await stack.tasks(payment_id, "webhook.send") == []
        await child.kill()

    payment = await stack.payment(payment_id)
    assert (payment["status"], payment["process_attempts"]) == ("pending", 0)
    assert (payment["event_id"], payment["processed_at"]) == (None, None)
    assert payment["webhook_status"] == "not_ready"
    [process] = await stack.tasks(payment_id)
    assert process["handled_at"] is None
    assert await requeued(stack) == 1  # back in the queue, never acknowledged

    async with fault_worker(stack, webhook, barriers) as again:
        done = await settled(stack, payment_id)
        await stopped_clean(again, stack)

    # The repeat called the emulator once more, with the draw stored in T1.
    expected = ("failed", "declined") if decline else ("succeeded", None)
    assert (done["status"], done["failure_code"]) == expected
    assert gateway_calls(again, payment_id) == [
        "gateway.declined" if decline else "gateway.approved"
    ]
    assert done["process_attempts"] == 1
    # One final record: one delivery task, one event at the receiver, applied once.
    [send] = await stack.tasks(payment_id, "webhook.send")
    assert payload(send)["event_id"] == str(done["event_id"])
    view = await webhook.event(done["event_id"])
    assert (view["status"], view["calls"], view["effects"]) == (done["status"], 1, 1)
    assert webhook.store.stats().events == 1


@pytest.mark.case("FLT-05")
async def test_sigkill_after_t2_before_ack_notifies_once_without_reprocessing(
    stack: Stack, webhook: WebhookMock, barriers: Barriers
) -> None:
    payment_id = await stack.create_payment()
    async with fault_worker(
        stack, webhook, barriers, Point.GATEWAY, Point.T2_AFTER_COMMIT
    ) as child:
        await published_then_charged(stack, barriers, child, payment_id)
        await barriers.hit(Point.T2_AFTER_COMMIT, child.process, payment_id=str(payment_id))
        await published(stack, payment_id, "webhook.send", 1)  # T2 holds no lock any more
        await child.kill()

    # T2 is durable, the delivery of the task is not acknowledged.
    committed = await stack.payment(payment_id)
    assert (committed["status"], committed["process_attempts"]) == ("succeeded", 1)
    assert committed["event_id"] is not None
    assert committed["webhook_status"] == "scheduled"
    [process] = await stack.tasks(payment_id, "payment.process")
    assert process["handled_at"] is not None
    sends = await stack.tasks(payment_id, "webhook.send")
    assert len(sends) == 1
    await requeued(stack)

    async with fault_worker(stack, webhook, barriers) as again:
        done = await settled(stack, payment_id)
        await stopped_clean(again, stack)

    # No reprocessing: the redelivered task is a duplicate, the emulator is not called.
    assert [entry["reason"] for entry in duplicates(again, process["id"])] == ["already_handled"]
    assert gateway_calls(again, payment_id) == []
    assert (done["process_attempts"], done["event_id"]) == (1, committed["event_id"])
    assert done["processed_at"] == committed["processed_at"]
    assert ids(await stack.tasks(payment_id, "webhook.send")) == ids(sends)
    # Exactly one logical notification.
    view = await webhook.event(done["event_id"])
    assert (view["calls"], view["duplicate_calls"], view["effects"]) == (1, 0, 1)
    stats = webhook.store.stats()
    assert (stats.events, stats.effects) == (1, 1)


@pytest.mark.case("FLT-06")
async def test_receiver_recorded_the_event_but_the_response_was_lost(
    stack: Stack, webhook: WebhookMock, barriers: Barriers
) -> None:
    # The receiver applies the event, then the answer the worker gets is a 500.
    webhook.store.push_scripted(Scripted(Mode.ACCEPT_THEN_FAIL, 500))
    payment_id = await stack.create_payment()
    async with fault_worker(stack, webhook, barriers) as child:
        done = await settled(stack, payment_id)
        await stopped_clean(child, stack)

    # The worker saw a failure and repeated the delivery with the same event.
    assert done["webhook_attempts"] == 2
    sends = await stack.tasks(payment_id, "webhook.send")
    assert [row["attempt"] for row in sends] == [1, 2]
    assert {payload(row)["event_id"] for row in sends} == {str(done["event_id"])}
    [retry] = for_payment(child, "webhook.retry_scheduled", payment_id)
    [delivered] = for_payment(child, "webhook.delivered", payment_id)
    assert retry["event_id"] == delivered["event_id"] == str(done["event_id"])
    assert retry["error_code"] == "http_5xx"
    # The user-visible effect is single: two calls, the second one a recognised duplicate.
    view = await webhook.event(done["event_id"])
    assert (view["calls"], view["duplicate_calls"], view["effects"]) == (2, 1, 1)
    assert view["last_attempt"] == 2
    stats = webhook.store.stats()
    assert (stats.events, stats.effects) == (1, 1)


@pytest.mark.case("FLT-08")
async def test_sigkill_after_the_retry_commit_before_ack_creates_the_retry_once(
    stack: Stack, webhook: WebhookMock, barriers: Barriers
) -> None:
    webhook.store.push_scripted(Scripted(Mode.RESPOND, 500))
    payment_id = await stack.create_payment()
    async with fault_worker(stack, webhook, barriers, Point.T3_AFTER_COMMIT) as child:
        hit = await barriers.hit(Point.T3_AFTER_COMMIT, child.process, payment_id=str(payment_id))
        assert (hit.info["kind"], hit.info["attempt"], hit.info["decision"]) == (
            "webhook.send",
            1,
            "retry",
        )
        # T3 is committed and holds no lock: the Publisher finishes before the crash, so
        # no row of this payment is left leased without published_at (see fault_support).
        await published(stack, payment_id, "payment.process", 1)
        await published(stack, payment_id, "webhook.send", 1)
        await child.kill()

    committed = await stack.payment(payment_id)
    assert (committed["webhook_status"], committed["webhook_attempts"]) == ("retry", 1)
    first, second = await stack.tasks(payment_id, "webhook.send")
    assert first["handled_at"] is not None
    assert (second["attempt"], second["handled_at"]) == (2, None)
    assert second["available_at"] == committed["next_attempt_at"]
    await requeued(stack)

    async with fault_worker(stack, webhook, barriers) as again:
        done = await settled(stack, payment_id)
        await stopped_clean(again, stack)

    # The redelivered attempt 1 is acked as handled: no new call, no second retry row.
    assert [entry["reason"] for entry in duplicates(again, first["id"])] == ["already_handled"]
    assert ids(await stack.tasks(payment_id, "webhook.send")) == [first["id"], second["id"]]
    assert done["webhook_attempts"] == 2
    view = await webhook.event(done["event_id"])
    # Attempt 1 (500) and attempt 2 (2xx): no third call for the repeated attempt 1.
    assert (view["calls"], view["effects"], view["last_attempt"]) == (2, 1, 2)


@pytest.mark.case("FLT-08")
async def test_sigkill_after_the_dlq_commit_before_ack_creates_the_dead_task_once(
    stack: Stack, webhook: WebhookMock, barriers: Barriers
) -> None:
    # transient mode with a negative draw: three technical errors, the third one dead-letters.
    transient = GatewayFailureMode.TRANSIENT
    payment_id = await stack.create_payment(simulate_decline=True)
    async with fault_worker(
        stack, webhook, barriers, Point.GATEWAY, Point.T2_AFTER_COMMIT, gateway_mode=transient
    ) as child:
        # Both points are armed for every attempt: attempts 1 and 2 are let through each
        # of them in turn (a hit of the other point is held until it is taken).
        for attempt in (1, 2):
            await published_then_charged(stack, barriers, child, payment_id, attempt)
            failed = await barriers.hit(
                Point.T2_AFTER_COMMIT, child.process, payment_id=str(payment_id), attempt=attempt
            )
            await failed.release()
        await published_then_charged(stack, barriers, child, payment_id, attempt=3)
        hit = await barriers.hit(
            Point.T2_AFTER_COMMIT, child.process, seconds=60, payment_id=str(payment_id), attempt=3
        )
        assert hit.info["decision"] == "failed"
        # T2 is committed and holds no lock; the rows it created are published before the
        # crash, so nothing is left leased without published_at (see fault_support).
        await published(stack, payment_id, "payment.dead", 3)
        await published(stack, payment_id, "webhook.send", 1)
        await child.kill()

    committed = await stack.payment(payment_id)
    assert (committed["status"], committed["failure_code"]) == ("failed", "processing_exhausted")
    assert committed["process_attempts"] == 3
    processes = await stack.tasks(payment_id, "payment.process")
    [dead] = await stack.tasks(payment_id, "payment.dead")
    [send] = await stack.tasks(payment_id, "webhook.send")
    assert payload(dead)["source_message_id"] == str(processes[-1]["id"])
    await requeued(stack)

    async with fault_worker(stack, webhook, barriers, gateway_mode=transient) as again:
        done = await settled(stack, payment_id)

        async def dead_task() -> Any:
            return (await stack.tasks(payment_id, "payment.dead"))[0]

        await eventually(dead_task, lambda row: row["published_at"] is not None)
        await stopped_clean(again, stack)

    assert [entry["reason"] for entry in duplicates(again, processes[-1]["id"])] == [
        "already_handled"
    ]
    assert gateway_calls(again, payment_id) == []
    # One dead task, one delivery task, and exactly one copy of the dead task in the DLQ:
    # the redelivered attempt 3 created nothing, and the published row was not sent again.
    assert ids(await stack.tasks(payment_id, "payment.dead")) == [dead["id"]]
    assert ids(await stack.tasks(payment_id, "webhook.send")) == [send["id"]]
    assert ids(await stack.tasks(payment_id, "payment.process")) == ids(processes)
    letters = [(message.message_id, message.type) for message in await stack.dead_letters()]
    assert letters == [(str(dead["id"]), "payment.dead")]
    assert (done["status"], done["process_attempts"]) == ("failed", 3)
    view = await webhook.event(done["event_id"])
    assert (view["status"], view["effects"]) == ("failed", 1)
    assert webhook.store.stats().events == 1


@pytest.mark.case("RET-07")
async def test_restart_during_the_retry_delay_keeps_counter_deadline_and_event(
    stack: Stack, webhook: WebhookMock, barriers: Barriers
) -> None:
    # Attempts 1 and 2 fail; attempt 3 is due 4 s after the second failure (§6.3).
    webhook.store.push_scripted(Scripted(Mode.RESPOND, 503), times=2)
    payment_id = await stack.create_payment()
    async with fault_worker(stack, webhook, barriers) as child:

        async def payment() -> Any:
            return await stack.payment(payment_id)

        await eventually(payment, lambda row: row["webhook_attempts"] == 2)
        # The scenario assumes the stop completes inside the 4 s delay: the poll above sees
        # T3 of attempt 2 within 0.1 s, and a SIGTERM with nothing in flight takes well under
        # a second. If a very slow machine ever missed it, the check of ``ahead`` below
        # fails with its own message; it can't pass by accident.
        # SIGTERM: the handler in flight commits and acknowledges before the process exits.
        code, _ = await child.stop()
    assert code == 0

    waiting = await stack.fetchrow(
        "SELECT *, now() < available_at AS ahead FROM outbox "
        "WHERE payment_id = $1 AND kind = 'webhook.send' AND attempt = 3",
        payment_id,
    )
    assert waiting["ahead"], "the restart must fall inside the delay of attempt 3"
    assert (waiting["published_at"], waiting["handled_at"]) == (None, None)
    before = await stack.payment(payment_id)
    assert (before["webhook_status"], before["webhook_attempts"]) == ("retry", 2)
    assert before["next_attempt_at"] == waiting["available_at"]
    # Nothing waits in the queue and nothing was left unacknowledged by the clean stop.
    assert await stack.queue_state(rabbit.QUEUE_WORK) == (0, 0)

    async with fault_worker(stack, webhook, barriers) as again:
        done = await settled(stack, payment_id)
        await stopped_clean(again, stack)

    # The same row ran as attempt 3 of the same event, not before its deadline.
    after = await stack.fetchrow("SELECT * FROM outbox WHERE id = $1", waiting["id"])
    assert (after["attempt"], after["available_at"]) == (3, waiting["available_at"])
    assert payload(after) == payload(waiting)
    assert payload(after)["event_id"] == str(before["event_id"]) == str(done["event_id"])
    assert after["published_at"] >= waiting["available_at"]
    assert after["handled_at"] >= waiting["available_at"]
    assert done["webhook_attempts"] == 3
    assert len(await stack.tasks(payment_id, "webhook.send")) == 3
    view = await webhook.event(done["event_id"])
    assert (view["calls"], view["effects"], view["last_attempt"]) == (3, 1, 3)


@pytest.mark.case("MQ-07")
async def test_connection_lost_during_ack_does_not_create_a_second_task(
    stack: Stack, webhook: WebhookMock, barriers: Barriers
) -> None:
    payment_id = await stack.create_payment()
    process = await stack.first_task(payment_id)
    async with (
        BrokerLink.open(stack) as broker,
        fault_worker(stack, webhook, barriers, Point.ACK, broker=broker) as child,
    ):
        hit = await barriers.hit(Point.ACK, child.process, message_id=str(process["id"]))
        assert (await stack.first_task(payment_id))["handled_at"] is not None  # T2 committed
        # The network to the broker goes away while the ack is due. The client sees the
        # loss: the handler is cancelled at the barrier, no ack ever leaves, the broker
        # requeues the delivery and the worker reconnects.
        broker.cut()
        await hit.abandoned()
        await barriers.pass_through()
        done = await settled(stack, payment_id)
        await stopped_clean(child, stack)

    # The same process consumes again after the reconnect. The redelivery is a duplicate:
    # acked without a second gateway call, decision or task.
    assert [entry["reason"] for entry in duplicates(child, process["id"])] == ["already_handled"]
    assert gateway_calls(child, payment_id) == ["gateway.approved"]
    assert done["process_attempts"] == 1
    assert len(await stack.tasks(payment_id, "webhook.send")) == 1
    assert len(await stack.tasks(payment_id)) == 2
    view = await webhook.event(done["event_id"])
    assert (view["calls"], view["effects"]) == (1, 1)
