"""OPS-12: load sanity, a burst of 50 payments (test plan §9.7, spec §10.1).

50 payments are posted at once, with different keys and the webhook mock as receiver. Within
5 minutes every one must be final (``failed/declined`` is a valid outcome) and delivered, with
no work row left unhandled in the outbox (quarantine) and an empty DLQ. p50/p95 of
``created_at`` → ``delivered_at`` go to the E2E summary. Not a load test: it confirms the
throughput estimate of one sequential consumer.
"""

from __future__ import annotations

import asyncio
import time
from collections import Counter
from typing import Any

import httpx
import pytest

from tests.e2e import client as api
from tests.e2e import stack as e2e
from tests.e2e.summary import Summary, latency_stats

pytestmark = pytest.mark.e2e

PAYMENTS = 50
DEADLINE_SECONDS = 300.0


async def _burst(base_url: str, key: str, count: int) -> list[httpx.Response]:
    """POST ``count`` payments concurrently, one connection each."""
    async with httpx.AsyncClient(
        base_url=base_url,
        headers={"X-API-Key": key},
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


def _record(summary: Summary, values: dict[str, Any]) -> None:
    summary.record("load_sanity", {"case": "OPS-12", "payments": PAYMENTS, **values})


@pytest.mark.case("OPS-12")
def test_burst_of_50_payments_is_final_and_delivered_within_5_minutes(
    worker: e2e.Stack, summary: Summary
) -> None:
    started = time.monotonic()
    responses = asyncio.run(_burst(worker.api_url(), worker.api_key(), PAYMENTS))
    burst_seconds = time.monotonic() - started
    for response in responses:
        api.check_headers(response)
    assert [r.status_code for r in responses] == [202] * PAYMENTS
    ids = [response.json()["payment_id"] for response in responses]
    assert len(set(ids)) == PAYMENTS

    try:
        rows = api.wait_settled(worker, ids, timeout=DEADLINE_SECONDS - burst_seconds)
    except AssertionError:
        rows = api.payment_rows(worker, ids)
        _record(summary, {"settled": False, "states": api.describe(rows)})
        raise
    settled_seconds = time.monotonic() - started
    outbox = api.outbox_rows(worker, ids)
    depths = worker.queue_depths()
    outcomes = Counter(row["status"] for row in rows)
    delivered = [row for row in rows if row["webhook_status"] == "delivered"]
    _record(
        summary,
        {
            "settled": True,
            "burst_seconds": round(burst_seconds, 2),
            "settled_seconds": round(settled_seconds, 1),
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

    assert settled_seconds <= DEADLINE_SECONDS
    assert set(outcomes) <= api.FINAL_STATUSES
    assert [row for row in outbox if row["kind"].endswith(".dead")] == []
    assert depths.get("payments.dlq") == 0
    api.assert_delivered_once(worker, rows)  # all delivered, no quarantine, one effect each
