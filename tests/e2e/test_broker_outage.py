"""OPS-05: RabbitMQ stopped and started again (spec §3.5, §5.3, §6.1 step 6).

The API does not depend on the broker: payments are accepted into the outbox while it is down.
Once it is back, the Publisher's transport retries and the subscriber's reconnect finish them.
Recovery must happen inside the same processes: ``restart: unless-stopped`` would hide a crash
behind a container that is ``running`` again, so the start time and restart count of ``api``
and ``consumer`` are compared before and after.
"""

from __future__ import annotations

from typing import Any

import pytest

from tests.e2e import client as api
from tests.e2e import stack as e2e

pytestmark = pytest.mark.e2e

# Publisher backoff is capped at 60 s, subscriber reconnect at 30 s (spec §5.3, §6.1).
SETTLE_SECONDS = 180.0
# PUBLISH_TIMEOUT_SECONDS is 5 and the poll fallback 250 ms: one failed attempt comes quickly.
FAILED_PUBLISH_SECONDS = 30.0


@pytest.mark.case("OPS-05")
def test_api_accepts_payments_while_the_broker_is_down(stack: e2e.Stack) -> None:
    key = api.new_key("broker-down")
    api_process = stack.process("api")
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
    # Accepted: the payment and its first work row were committed together (T1).
    assert [(row["kind"], row["attempt"]) for row in outbox] == [("payment.process", 1)]
    assert stack.state("rabbitmq").health == "healthy"
    assert stack.process("api") == api_process
    stack.assert_never_restarted("api")


@pytest.mark.case("OPS-05")
def test_payment_accepted_during_a_broker_outage_completes_after_reconnect(
    worker: e2e.Stack,
) -> None:
    processes = {service: worker.process(service) for service in ("api", e2e.WORKER)}
    with worker.stopped("rabbitmq"):
        with api.api_client(worker) as client:
            created = api.create(client, api.new_key("broker-outage"))
        payment_id = created["payment_id"]

        def failed_publish() -> dict[str, Any] | None:
            (row,) = api.outbox_rows(worker, [payment_id])
            # publish_attempts counts claims: 1 right after the first one. A recorded error
            # or a second claim means an attempt has failed.
            failed = row["publish_failed"] or row["publish_attempts"] >= 2
            return row if failed else None

        # The Publisher tried to publish the row and failed: the outage was really seen.
        row = e2e.wait_for(
            failed_publish, timeout=FAILED_PUBLISH_SECONDS, what="failed publish attempt"
        )
        assert not row["published"]

    rows = api.wait_settled(worker, [payment_id], timeout=SETTLE_SECONDS)
    api.assert_delivered_once(worker, rows)
    # Reconnected inside the same processes, not restarted by Docker.
    assert {service: worker.process(service) for service in processes} == processes
    worker.assert_never_restarted("api", e2e.WORKER)
