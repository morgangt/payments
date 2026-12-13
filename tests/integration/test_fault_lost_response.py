"""The POST response is lost after T1; the client retries with the same key (FLT-01).

Spec §3.3 items 5 and 7: a client unsure whether COMMIT happened repeats the same request with
the same ``Idempotency-Key``. The real API process (``python -m payments.api``) serves the
request through :class:`LossyProxy`, which resets the client connection as soon as the server
starts answering, i.e. after T1 committed. The client sees a transport error and no
``payment_id``; the retry then goes straight to the API, as after the network recovered.
"""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID

import httpx
import pytest

from tests.integration import pg
from tests.integration.lossy_proxy import LossyProxy, LostResponse
from tests.integration.support import (
    AUTH,
    body,
    count_by_key,
    free_port,
    new_key,
    outbox_rows,
    payment_row,
    post,
    stop_process,
    wait_live,
)

pytestmark = [pytest.mark.integration, pytest.mark.fault, pytest.mark.case("FLT-01")]

LOSS_DEADLINE_SECONDS = 10.0
STOP_DEADLINE_SECONDS = 15.0
# The client gave up on the lost request: a transport error, never an HTTP status.
LOST: tuple[type[Exception], ...] = (httpx.RemoteProtocolError, httpx.ReadError)


@pytest.fixture(scope="module")
async def api_port(
    pg_server: pg.PgServer, tmp_path_factory: pytest.TempPathFactory
) -> AsyncIterator[int]:
    """The real API process, logs in a file (a pipe nobody reads could block it)."""
    port = free_port(pg.HOST)
    log = tmp_path_factory.mktemp("flt01") / "api.log"
    env = {**pg_server.env(), "API_HOST": pg.HOST, "API_PORT": str(port), "LOG_LEVEL": "INFO"}
    with log.open("wb") as out:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "payments.api", env=env, stdout=out, stderr=out, cwd=pg.ROOT
        )
    try:
        await wait_live(f"http://{pg.HOST}:{port}", process, log)
        yield port
    finally:
        await stop_process(process, STOP_DEADLINE_SECONDS)


@pytest.fixture
async def api(api_port: int) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(base_url=f"http://{pg.HOST}:{api_port}") as c:
        yield c


async def lose_response(api_port: int, key: str, data: Any, relay: int = 0) -> LostResponse:
    """POST through the proxy: the client gets an error, the server's answer is returned."""
    async with (
        LossyProxy(api_port, relay=relay) as proxy,
        httpx.AsyncClient(base_url=proxy.url) as lossy,
    ):
        with pytest.raises(LOST):
            await post(lossy, data, key=key)
        async with asyncio.timeout(LOSS_DEADLINE_SECONDS):
            lost = await proxy.next_lost()
    assert proxy.errors == []
    return lost


async def assert_one_payment(admin: Any, key: str, payment_id: UUID) -> list[UUID]:
    """Exactly one payment for the key, still with its single T1 task; returns task ids."""
    assert await count_by_key(admin, key) == 1
    row = await payment_row(admin, key)
    assert row["id"] == payment_id
    tasks = await outbox_rows(admin, payment_id)
    assert [(task["kind"], task["attempt"]) for task in tasks] == [("payment.process", 1)]
    return [task["id"] for task in tasks]


def accepted(lost: LostResponse) -> dict[str, Any]:
    """The lost answer was a fresh 202: T1 committed before the response was cut."""
    assert lost.status == 202
    assert lost.header("Idempotency-Replayed") == "false"
    created: dict[str, Any] = json.loads(lost.body)
    assert lost.header("Location") == f"/api/v1/payments/{created['payment_id']}"
    return created


def assert_replay(response: httpx.Response, created: dict[str, Any]) -> None:
    assert response.status_code == 202, response.text
    assert response.headers["Idempotency-Replayed"] == "true"
    assert response.headers["Location"] == f"/api/v1/payments/{created['payment_id']}"
    assert response.json() == created  # same id and created_at, status still pending


# Two metadata keys, so that their order can change as well.
ORIGINAL = body(metadata={"order_id": "1042", "customer_id": "c-17"})
# The same request in other serializations (§3.3): the fingerprint is taken of the meaning.
EQUIVALENT = {
    "keys-reordered-integer-amount": {**dict(reversed(ORIGINAL.items())), "amount": 1500},
    "amount-one-decimal": {**ORIGINAL, "amount": "1500.0"},
    "metadata-keys-reordered": {
        **ORIGINAL,
        "metadata": dict(reversed(ORIGINAL["metadata"].items())),
    },
}


@pytest.mark.parametrize("relay", [0, 9], ids=["nothing-relayed", "status-line-cut"])
async def test_retry_after_a_lost_response_returns_the_same_payment(
    api_port: int, api: httpx.AsyncClient, admin: Any, relay: int
) -> None:
    key = new_key("flt01")
    created = accepted(await lose_response(api_port, key, ORIGINAL, relay))
    payment_id = UUID(created["payment_id"])
    tasks = await assert_one_payment(admin, key, payment_id)

    retry = await post(api, ORIGINAL, key=key)
    again = {name: await post(api, data, key=key) for name, data in EQUIVALENT.items()}

    assert_replay(retry, created)
    for name, response in again.items():
        assert response.status_code == 202, name
        assert_replay(response, created)
    assert await assert_one_payment(admin, key, payment_id) == tasks
    fetched = await api.get(retry.headers["Location"], headers=AUTH)
    assert fetched.status_code == 200
    assert (fetched.json()["payment_id"], fetched.json()["amount"]) == (str(payment_id), "1500.00")
    assert fetched.json()["metadata"] == ORIGINAL["metadata"]


async def test_every_retry_after_a_lost_replay_is_still_the_same_payment(
    api_port: int, api: httpx.AsyncClient, admin: Any
) -> None:
    """The replay itself can be lost too: no number of lost answers creates a payment."""
    key = new_key("flt01")
    created = accepted(await lose_response(api_port, key, body()))

    replays = [await lose_response(api_port, key, body()) for _ in range(3)]

    for lost in replays:
        assert lost.status == 202
        assert lost.header("Idempotency-Replayed") == "true"
        assert json.loads(lost.body) == created
    assert_replay(await post(api, body(), key=key), created)
    await assert_one_payment(admin, key, UUID(created["payment_id"]))


@pytest.mark.parametrize(
    "changes",
    [
        {"amount": "1500.01"},
        {"currency": "USD"},
        {"webhook_url": "http://webhook-mock:8080/hooks/other"},
        {"metadata": {"order_id": "1043"}},
        {"description": "Заказ 1043"},
        {"description": ""},
    ],
    ids=["amount", "currency", "webhook_url", "metadata", "description", "description-empty"],
)
async def test_retry_with_another_body_is_a_conflict(
    api_port: int, api: httpx.AsyncClient, admin: Any, changes: dict[str, Any]
) -> None:
    key = new_key("flt01")
    created = accepted(await lose_response(api_port, key, body()))
    payment_id = UUID(created["payment_id"])
    before = await payment_row(admin, key)

    conflict = await post(api, body(**changes), key=key)

    assert conflict.status_code == 409
    assert conflict.headers["Content-Type"] == "application/problem+json"
    problem = conflict.json()
    assert (problem["code"], problem["status"]) == ("idempotency_conflict", 409)
    # Nothing of either request leaks back (§3.3 item 6), escaped or not.
    shown = f"{conflict.text}\n{json.dumps(problem, ensure_ascii=False)}"
    for value in (created["payment_id"], "1500.0", "webhook-mock", "order_id", "USD", "Заказ"):
        assert value not in shown
    assert await payment_row(admin, key) == before
    await assert_one_payment(admin, key, payment_id)
    # The conflict did not consume or change the key: the original request still replays.
    assert_replay(await post(api, body(), key=key), created)
