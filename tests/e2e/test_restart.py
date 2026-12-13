"""OPS-04: restart every service with the same volumes (spec §5.1, §8.4).

``down`` without ``-v`` and ``up --wait`` again: new containers and networks, the same named
volumes. Payments, their idempotency records and the outbox survive; messages that were queued
in RabbitMQ when the stack went down are still processed afterwards.
"""

from __future__ import annotations

from typing import Any

import pytest

from tests.e2e import client as api
from tests.e2e import stack as e2e

pytestmark = pytest.mark.e2e

QUEUED_PAYMENTS = 6  # about 20 s of work: the queue is non-empty long enough to see
QUEUED_SECONDS = 60.0
SETTLE_SECONDS = 240.0


def _identity(rows: list[dict[str, Any]]) -> list[tuple[str, str, int]]:
    return [(row["id"], row["kind"], row["attempt"]) for row in rows]


@pytest.mark.case("OPS-04")
def test_restart_with_the_same_volumes_keeps_payments(stack: e2e.Stack) -> None:
    key = api.new_key("restart")
    with api.api_client(stack) as client:
        created = api.create(client, key)
    payment_id = created["payment_id"]
    outbox_before = _identity(api.outbox_rows(stack, [payment_id]))
    volumes_before = e2e.volume_created(stack.resources().volumes)
    api_before = stack.compose.container("api")

    services = stack.restart_all()

    assert set(e2e.API_SERVICES) <= set(services)
    assert stack.compose.container("api") != api_before  # a new container...
    assert e2e.volume_created(stack.resources().volumes) == volumes_before  # ...same volumes
    with api.api_client(stack) as client:
        fetched = api.get(client, payment_id)
        replay = api.post(client, key)
    assert fetched.status_code == 200
    assert fetched.json()["created_at"] == created["created_at"]
    assert fetched.json()["status"] in {"pending", *api.FINAL_STATUSES}
    assert replay.status_code == 202
    assert replay.headers.get("idempotency-replayed") == "true"
    assert replay.json()["payment_id"] == payment_id
    # The first work row is the same row; a running worker may have added later stages.
    assert _identity(api.outbox_rows(stack, [payment_id]))[:1] == outbox_before[:1]


@pytest.mark.case("OPS-04")
def test_messages_queued_before_a_restart_are_processed_after_it(worker: e2e.Stack) -> None:
    with api.api_client(worker) as client:
        ids = [
            api.create(client, api.new_key(f"queued-{n}"))["payment_id"]
            for n in range(QUEUED_PAYMENTS)
        ]

    def queued() -> int | None:
        rows = api.outbox_rows(worker, ids)
        waiting = [row for row in rows if row["published"] and not row["handled"]]
        depth = worker.queue_depths().get("payments.new", 0)
        return depth if waiting and depth > 0 else None

    # One consumer works sequentially (2-5 s per payment): the later messages wait in the queue
    # (the management statistics lag by up to 5 s, hence the generous deadline).
    e2e.wait_for(queued, timeout=QUEUED_SECONDS, what="messages waiting in payments.new")

    services = worker.restart_all()

    assert e2e.WORKER in services
    rows = api.wait_settled(worker, ids, timeout=SETTLE_SECONDS)
    api.assert_delivered_once(worker, rows)
