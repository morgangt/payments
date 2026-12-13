"""Idempotency under concurrency (spec §3.3; test plan IDE-06…IDE-08).

Requests are released together by a barrier and go through the real app and the real pool,
so every request runs in its own connection and transaction.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from typing import Any
from uuid import UUID

import httpx
import pytest

from payments.db.repo import PgPaymentRepository
from tests.integration import pg
from tests.integration.support import (
    body,
    count_by_key,
    hold_key,
    new_key,
    new_payment,
    outbox_rows,
    post,
    wait_for_lock_waiters,
)

pytestmark = [pytest.mark.integration, pytest.mark.concurrency]

PARALLEL = 100


async def _together(
    client: httpx.AsyncClient, key: str, bodies: list[dict[str, Any]]
) -> list[httpx.Response]:
    barrier = asyncio.Barrier(len(bodies))

    async def one(data: dict[str, Any]) -> httpx.Response:
        await barrier.wait()
        return await post(client, data, key=key)

    return await asyncio.gather(*(one(data) for data in bodies))


@pytest.mark.case("IDE-06")
@pytest.mark.parametrize("run", range(3))
async def test_identical_requests_create_one_payment(
    client: httpx.AsyncClient, admin: Any, run: int
) -> None:
    key = new_key(f"ide06-{run}")

    responses = await _together(client, key, [body()] * PARALLEL)

    assert Counter(r.status_code for r in responses) == {202: PARALLEL}
    assert Counter(r.headers["Idempotency-Replayed"] for r in responses) == {
        "false": 1,
        "true": PARALLEL - 1,
    }
    assert len({r.json()["payment_id"] for r in responses}) == 1
    assert len({r.json()["created_at"] for r in responses}) == 1
    assert await count_by_key(admin, key) == 1
    payment_id = UUID(responses[0].json()["payment_id"])
    assert len(await outbox_rows(admin, payment_id)) == 1


@pytest.mark.case("IDE-07")
async def test_different_bodies_have_one_winner(client: httpx.AsyncClient, admin: Any) -> None:
    key = new_key("ide07")
    bodies = [body(amount="10.00"), body(amount="20.00")] * (PARALLEL // 2)

    responses = await _together(client, key, bodies)

    accepted = [
        (data, r) for data, r in zip(bodies, responses, strict=True) if r.status_code == 202
    ]
    rejected = [r for r in responses if r.status_code != 202]
    winner_amount = accepted[0][0]["amount"]
    # Everybody who sent the winner's body gets the payment, everybody else a 409.
    assert {data["amount"] for data, _ in accepted} == {winner_amount}
    assert len(accepted) == PARALLEL // 2
    assert Counter(r.headers["Idempotency-Replayed"] for _, r in accepted) == {
        "false": 1,
        "true": PARALLEL // 2 - 1,
    }
    assert {r.status_code for r in rejected} == {409}
    assert {r.json()["code"] for r in rejected} == {"idempotency_conflict"}
    row = await admin.fetchrow("SELECT id, amount FROM payments WHERE idempotency_key = $1", key)
    assert str(row["amount"]) == winner_amount
    assert len(await outbox_rows(admin, row["id"])) == 1


@pytest.mark.case("IDE-08")
async def test_waiters_take_over_a_rolled_back_key(
    client: httpx.AsyncClient, pg_server: pg.PgServer, admin: Any
) -> None:
    key = new_key("ide08")
    waiters = 20
    holder = await pg_server.connect()
    try:
        await hold_key(holder, key)
        pending = asyncio.gather(*(post(client, key=key) for _ in range(waiters)))
        await wait_for_lock_waiters(admin, waiters)
        await holder.execute("ROLLBACK")
        responses = await asyncio.wait_for(pending, 10)
    finally:
        await holder.close()

    assert Counter(r.status_code for r in responses) == {202: waiters}
    assert Counter(r.headers["Idempotency-Replayed"] for r in responses) == {
        "false": 1,
        "true": waiters - 1,
    }
    assert len({r.json()["payment_id"] for r in responses}) == 1
    assert await count_by_key(admin, key) == 1


@pytest.mark.case("IDE-06")
async def test_parallel_t1_without_lookup_creates_once(
    repo: PgPaymentRepository, admin: Any
) -> None:
    key = new_key("t1race")
    attempts = [new_payment(key) for _ in range(50)]
    barrier = asyncio.Barrier(len(attempts))

    async def one(payment: Any) -> tuple[bool, Any]:
        await barrier.wait()
        return await repo.create(payment)

    results = await asyncio.gather(*(one(p) for p in attempts))

    assert Counter(created for created, _ in results) == {True: 1, False: 49}
    [winner] = [p for p, (created, _) in zip(attempts, results, strict=True) if created]
    assert {match.payment_id for _, match in results} == {winner.payment_id}
    assert len(await outbox_rows(admin, winner.payment_id)) == 1
    assert await count_by_key(admin, key) == 1
