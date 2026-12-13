"""OPS-06: PostgreSQL stopped and started again (spec §3.5, §5.3 step 0, §6.1 step 6).

While the database is down the API stays live, readiness and writes answer 503 with
``Retry-After: 2`` within the request deadline, and nothing hangs. After the restart readiness
returns, the worker reopens its ``LISTEN`` connection and payments are processed again — all
inside the same processes: ``restart: unless-stopped`` would hide a crash behind a container
that is ``running`` again, so start time and restart count are compared before and after.
"""

from __future__ import annotations

import time
import uuid
from typing import Any

import pytest

from tests.e2e import client as api
from tests.e2e import stack as e2e
from tests.e2e.summary import Summary

pytestmark = pytest.mark.e2e

RECOVERY_SECONDS = 60.0
# The LISTEN connection reconnects with 1, 2, 4... up to 30 s between attempts.
RELISTEN_SECONDS = 90.0
SETTLE_SECONDS = 120.0


def _ready(stack: e2e.Stack) -> bool | None:
    with api.api_client(stack) as client:
        return True if client.get("/health/ready").status_code == 200 else None


@pytest.mark.case("OPS-06")
def test_api_answers_503_while_the_database_is_down_then_recovers(
    stack: e2e.Stack, summary: Summary
) -> None:
    key = api.new_key("db-down")
    api_process = stack.process("api")
    with stack.stopped("postgres"):
        with api.api_client(stack) as client:
            live = api.check_headers(client.get("/health/live"))
            started = time.monotonic()
            ready = api.check_headers(client.get("/health/ready"))
            write = api.post(client, key)
            read = api.get(client, str(uuid.uuid4()))
            elapsed = time.monotonic() - started
        assert stack.state("api").state == "running"

    assert (live.status_code, live.json()) == (200, {"status": "ok"})
    for response in (ready, write, read):
        api.assert_unavailable(response)
    assert elapsed < 3 * api.REQUEST_SECONDS  # every request ended within its own deadline
    recovery_started = time.monotonic()
    e2e.wait_for(lambda: _ready(stack), timeout=RECOVERY_SECONDS, what="ready API")
    summary.record(
        "database_outage",
        {
            "case": "OPS-06",
            "ready_after_restart_seconds": round(time.monotonic() - recovery_started, 1),
        },
    )
    assert stack.process("api") == api_process  # recovered in the same process
    stack.assert_never_restarted("api")
    with api.api_client(stack) as client:
        created = api.create(client, key)  # the 503 left nothing behind under this key
    assert created["status"] == "pending"


def _listeners(stack: e2e.Stack) -> list[dict[str, Any]]:
    """Backends of the worker's dedicated LISTEN connection (``payments.db.listen``)."""
    return stack.sql(
        "SELECT pid, extract(epoch FROM backend_start)::float8 AS started FROM pg_stat_activity"
        " WHERE usename = 'payments_worker' AND application_name = 'payments-listen'"
    )


@pytest.mark.case("OPS-06")
def test_worker_listens_again_and_processes_after_the_database_returns(
    worker: e2e.Stack,
) -> None:
    processes = {service: worker.process(service) for service in ("api", e2e.WORKER)}
    before = e2e.wait_for(
        lambda: _listeners(worker) or None, timeout=RELISTEN_SECONDS, what="LISTEN connection"
    )
    with worker.stopped("postgres"):
        assert worker.state(e2e.WORKER).state == "running"

    def relistening() -> list[dict[str, Any]] | None:
        rows = _listeners(worker)
        return rows if len(rows) == 1 and rows != before else None

    # A new backend for LISTEN...
    after = e2e.wait_for(relistening, timeout=RELISTEN_SECONDS, what="new LISTEN connection")
    assert after[0]["started"] > before[0]["started"]
    e2e.wait_for(
        lambda: True if worker.state(e2e.WORKER).health == "healthy" else None,
        timeout=RELISTEN_SECONDS,
        what="healthy consumer",
    )
    # ...opened by the same worker process: reconnected, not restarted.
    assert {service: worker.process(service) for service in processes} == processes
    worker.assert_never_restarted("api", e2e.WORKER)
    with api.api_client(worker) as client:
        created = api.create(client, api.new_key("db-back"))
    rows = api.wait_settled(worker, [created["payment_id"]], timeout=SETTLE_SECONDS)
    api.assert_delivered_once(worker, rows)
