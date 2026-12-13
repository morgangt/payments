"""The consumer records ``handled_at`` before the Publisher records ``published_at`` (OB-11).

Spec §4.2 allows it: the message is in the queue as soon as the broker confirms it, so the
single subscriber can finish the task while the Publisher has not yet run, or not yet
committed, its closing UPDATE. The real worker runs as a child process
(``tests.barrier_worker_child``) and the barriers of :mod:`tests.barriers` hold the Publisher
between the confirm and that UPDATE:

* ``handled_first`` — the handler commits T2 and acknowledges, then the UPDATE runs;
* ``update_waits`` — the UPDATE starts while T2 holds the task row (payment → outbox, §6.1)
  and waits for its COMMIT.

Either way: no second task, no lost processing, no deadlock (the Publisher only ever locks
``outbox``), and the row is not published again.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from tests.barriers import Barriers, Point
from tests.integration.fault_support import (
    fault_worker,
    gateway_calls,
    settled,
    stopped_clean,
)
from tests.integration.worker_process import Stack, WebhookMock, eventually

pytestmark = [pytest.mark.integration, pytest.mark.concurrency, pytest.mark.timeout(120)]


async def publisher_waits_for_t2(stack: Stack, seconds: float = 4.0) -> None:
    """The Publisher's ``mark_published`` UPDATE waits on a lock held by the open T2.

    Only that session counts: the waiter is an ``UPDATE outbox`` setting ``published_at`` and
    every session blocking it is T2 parked at its barrier: idle in a transaction of the
    worker's role whose last statement is T2's last one, the ``NOTIFY`` of the new
    ``webhook.send`` (spec §4.2). Bounded below the worker role's ``lock_timeout`` (5 s): past
    it the UPDATE would fail.
    """
    deadline = time.monotonic() + seconds
    query = r"""
        SELECT count(*) FROM pg_stat_activity AS waiter
        WHERE waiter.datname = current_database()
          AND waiter.wait_event_type = 'Lock'
          AND waiter.query ~ '^UPDATE outbox SET .*\mpublished_at\s*='
          AND cardinality(pg_blocking_pids(waiter.pid)) > 0
          AND NOT EXISTS (
              SELECT 1 FROM pg_stat_activity AS blocker
              WHERE blocker.pid = ANY (pg_blocking_pids(waiter.pid))
                AND NOT (
                    blocker.state = 'idle in transaction'
                    AND blocker.usename = $1
                    AND blocker.query ~ '^SELECT pg_notify\('
                )
          )
    """
    while (found := await stack.fetchval(query, stack.db.worker)) != 1:
        assert time.monotonic() < deadline, (
            f"{found} Publisher UPDATEs wait for T2; expected one, blocked only by a worker "
            "session idle in transaction whose last statement is SELECT pg_notify( (the end "
            "of T2, payments.db.worker_storage PgWorkerTransaction._finish)"
        )
        await asyncio.sleep(0.02)


@pytest.mark.case("OB-11")
@pytest.mark.parametrize("order", ["handled_first", "update_waits"])
async def test_handled_before_published_creates_nothing_twice_and_loses_nothing(
    stack: Stack, webhook: WebhookMock, barriers: Barriers, order: str
) -> None:
    payment_id = await stack.create_payment()
    process = await stack.first_task(payment_id)
    armed = (Point.T2_BEFORE_COMMIT,) if order == "update_waits" else ()
    async with fault_worker(stack, webhook, barriers, Point.CONFIRMED, *armed) as child:
        confirmed = await barriers.hit(
            Point.CONFIRMED, child.process, message_id=str(process["id"])
        )

        async def first_task() -> Any:
            return await stack.first_task(payment_id)

        if order == "handled_first":
            # The subscriber finishes the task (T2 committed); the Publisher has not run its
            # UPDATE yet.
            handled = await eventually(first_task, lambda row: row["handled_at"] is not None)
            assert (handled["published_at"], handled["publish_attempts"]) == (None, 1)
            await confirmed.release()
        else:
            # T2 has written handled_at and holds payment and task rows; the Publisher's
            # UPDATE of the same task row runs into that lock and waits.
            t2 = await barriers.hit(Point.T2_BEFORE_COMMIT, child.process, attempt=1)
            await confirmed.release()
            await publisher_waits_for_t2(stack)
            row = await first_task()
            assert (row["handled_at"], row["published_at"]) == (None, None)
            await t2.release()
        await barriers.pass_through()
        published = await eventually(first_task, lambda row: row["published_at"] is not None)
        done = await settled(stack, payment_id)
        await stopped_clean(child, stack)

    # The Publisher's UPDATE completed under its lease after the handler's COMMIT ...
    assert published["published_at"] > published["handled_at"]
    assert (published["lease_token"], published["last_publish_error"]) == (None, None)
    # ... and the row went out once: one claim, one publish, no repeat.
    assert published["publish_attempts"] == 1
    marked = [
        e for e in child.entries("publisher.published") if e["message_id"] == str(process["id"])
    ]
    assert len(marked) == 1
    # Processing is neither lost nor repeated, and nothing failed or deadlocked on the way.
    assert gateway_calls(child, payment_id) == ["gateway.approved"]
    assert (done["status"], done["process_attempts"]) == ("succeeded", 1)
    assert len(await stack.tasks(payment_id, "webhook.send")) == 1
    assert len(await stack.tasks(payment_id)) == 2
    assert [e for e in child.logs if e["level"] in {"WARNING", "ERROR"}] == []
    # A deadlock would end one of the transactions with an error, logged by the worker: the
    # check of the log above is the real guard. pg_stat_database is a cumulative statistic
    # flushed with a delay, so the counter below can only confirm it, never catch a miss.
    deadlocks = "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()"
    assert await stack.fetchval(deadlocks) == 0
    view = await webhook.event(done["event_id"])
    assert (view["calls"], view["effects"]) == (1, 1)
