"""OPS-05: RabbitMQ stopped and started again (spec §3.5, §5.3, §6.1 step 6).

The API does not depend on the broker: payments are accepted into the outbox while it is down.
Once it is back, the Publisher's transport retries and the subscriber's reconnect finish them.
"""

from __future__ import annotations

import time

import pytest

from tests.e2e import client as api
from tests.e2e import stack as e2e

pytestmark = pytest.mark.e2e

# Publisher backoff is capped at 60 s, subscriber reconnect at 30 s (spec §5.3, §6.1).
SETTLE_SECONDS = 180.0
OUTAGE_SECONDS = 8.0


@pytest.mark.case("OPS-05")
def test_api_accepts_payments_while_the_broker_is_down(stack: e2e.Stack) -> None:
    key = api.new_key("broker-down")
    with stack.stopped("rabbitmq"):
        assert stack.state("rabbitmq").state == "exited"
        with api.api_client(stack) as client:
            live = api.check_headers(client.get("/health/live"))
            ready = api.check_headers(client.get("/health/ready"))
            created = api.create(client, key)
            fetched = api.get(client, created["payment_id"])
        outbox = api.outbox_rows(stack, [created["payment_id"]])

    assert (live.status_code, ready.status_code) == (200, 200)
    assert (fetched.status_code, fetched.json()["status"]) == (200, "pending")
    # Accepted into the outbox; nothing can be published without a broker.
    assert [(row["kind"], row["published"]) for row in outbox] == [("payment.process", False)]
    assert stack.state("rabbitmq").health == "healthy"


@pytest.mark.case("OPS-05")
def test_payment_accepted_during_a_broker_outage_completes_after_reconnect(
    worker: e2e.Stack,
) -> None:
    with worker.stopped("rabbitmq"):
        with api.api_client(worker) as client:
            created = api.create(client, api.new_key("broker-outage"))
        payment_id = created["payment_id"]
        # The outage lasts long enough for the Publisher to fail at least once (its timeout is
        # 5 s) and for the subscriber to notice the lost connection; the process stays up.
        time.sleep(OUTAGE_SECONDS)
        assert worker.state(e2e.WORKER).state == "running"
        assert [row["published"] for row in api.outbox_rows(worker, [payment_id])] == [False]

    rows = api.wait_settled(worker, [payment_id], timeout=SETTLE_SECONDS)
    api.assert_delivered_once(worker, rows)
    consumer = worker.state(e2e.WORKER)
    assert consumer.state == "running"
