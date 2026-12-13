"""OPS-12: load sanity, a burst of 50 payments (test plan §9.7, spec §10.1).

50 payments are posted at once, with different keys and the webhook mock as receiver. Within
5 minutes of database time (first ``created_at`` to last ``delivered_at``) every one must be
final (``failed/declined`` is a valid outcome) and delivered, with no work row left unhandled in
the outbox (quarantine), no dead rows and an empty DLQ. p50/p95 of ``created_at`` →
``delivered_at`` go to the E2E summary. Not a load test: it confirms the throughput estimate of
one sequential consumer.

Runs in ``qa e2e`` against the running stack (§8.3) and host-side in the managed session; the
``target`` fixture picks the endpoints, the code path is the same.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections import Counter
from typing import Any

import httpx
import pytest
from alembic.script import ScriptDirectory

from tests.e2e import client as api
from tests.e2e.stack import ROOT
from tests.e2e.summary import Summary, latency_stats
from tests.e2e.target import Target

pytestmark = pytest.mark.e2e

PAYMENTS = 50
DEADLINE_SECONDS = 300.0
# Wall-clock patience on top of the database deadline: polling and statistics lag.
WAIT_SLACK_SECONDS = 30.0


async def _burst(target: Target, count: int) -> list[httpx.Response]:
    """POST ``count`` payments concurrently, one connection each."""
    async with httpx.AsyncClient(
        base_url=target.api_url(),
        headers={"X-API-Key": target.api_key().reveal()},
        timeout=httpx.Timeout(api.REQUEST_SECONDS, connect=api.CONNECT_SECONDS),
        limits=httpx.Limits(max_connections=count),
        trust_env=False,
    ) as client:
        return await asyncio.gather(
            *(
                client.post(
                    api.PAYMENTS_PATH,
                    json=api.body(f"{100 + n}.00", label="load"),
                    headers={"Idempotency-Key": api.new_key(f"load-{n}")},
                )
                for n in range(count)
            )
        )


@pytest.mark.case("OPS-01")
def test_running_stack_is_migrated_ready_and_configured(target: Target) -> None:
    """What ``qa e2e`` checks first (spec §8.3): the services it is about to load answer,
    the schema is at the single migration head and the worker has declared its queues."""
    with api.api_client(target) as client:
        live = api.check_headers(client.get("/health/live"))
        ready = api.check_headers(client.get("/health/ready"))
        unauthorised = client.get("/health/ready", headers={"X-API-Key": "0" * 64})
    with api.mock_client(target) as mock:
        mock_health = mock.get("/health")
    assert (live.status_code, ready.status_code) == (200, 200)
    assert unauthorised.status_code == 401  # the key really is checked
    assert mock_health.status_code == 200
    heads = ScriptDirectory(str(ROOT / "migrations")).get_heads()
    assert target.sql("SELECT version_num FROM alembic_version") == [
        {"version_num": h} for h in heads
    ]
    depths = target.queue_depths()
    assert {"payments.new", "payments.dlq"} <= set(depths)
    assert depths["payments.dlq"] == 0


def _record(summary: Summary, values: dict[str, Any]) -> None:
    summary.record("load_sanity", {"case": "OPS-12", "payments": PAYMENTS, **values})


@pytest.mark.case("OPS-12")
def test_burst_of_50_payments_is_final_and_delivered_within_5_minutes(
    target: Target, summary: Summary
) -> None:
    started = time.monotonic()
    responses = asyncio.run(_burst(target, PAYMENTS))
    burst_seconds = time.monotonic() - started
    for response in responses:
        api.check_headers(response)
    assert [r.status_code for r in responses] == [202] * PAYMENTS
    ids = [response.json()["payment_id"] for response in responses]
    assert len(set(ids)) == PAYMENTS

    try:
        rows = api.wait_settled(target, ids, timeout=DEADLINE_SECONDS + WAIT_SLACK_SECONDS)
    except AssertionError:
        # Best effort: the database may be the reason, and the wait's error must stay visible.
        with contextlib.suppress(Exception):
            states = api.describe(api.payment_rows(target, ids))
            _record(summary, {"settled": False, "states": states})
        raise
    span = api.settle_span_seconds(target, ids)
    outbox = api.outbox_rows(target, ids)
    depths = target.queue_depths()
    outcomes = Counter(row["status"] for row in rows)
    delivered = [row for row in rows if row["webhook_status"] == "delivered"]
    _record(
        summary,
        {
            "settled": True,
            "burst_seconds": round(burst_seconds, 2),
            "created_to_last_delivery_seconds": round(span, 1),
            "deadline_seconds": DEADLINE_SECONDS,
            "outcomes": dict(sorted(outcomes.items())),
            "delivered": len(delivered),
            "dead_letter_rows": sum(row["kind"].endswith(".dead") for row in outbox),
            "unhandled_work_rows": len(api.stuck_rows(outbox)),
            "dlq_messages": depths.get("payments.dlq"),
            "created_to_delivered": latency_stats([row["latency"] for row in delivered])
            if delivered
            else None,
        },
    )

    assert span <= DEADLINE_SECONDS
    assert set(outcomes) <= api.FINAL_STATUSES
    assert [row for row in outbox if row["kind"].endswith(".dead")] == []
    assert depths.get("payments.dlq") == 0
    api.assert_delivered_once(target, rows)  # all delivered, no quarantine, one effect each
