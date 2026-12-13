"""The HTTP API built by the composition root, over a real PostgreSQL (spec §3, §4)."""

from __future__ import annotations

import json
import re
from dataclasses import replace
from typing import Any
from uuid import UUID

import httpx
import pytest

from payments.adapters.urlpolicy import UrlPolicy
from payments.api.app import create_app
from payments.api.routes import ApiDeps
from payments.application.create_payment import CreatePayment
from payments.application.get_payment import GetPayment
from payments.application.ports import KeyMatch, NewPayment
from payments.db.repo import PgPaymentRepository
from payments.domain.constants import AppEnv, WebhookUrlPolicy
from payments.domain.timefmt import format_timestamp
from tests.api_support import BODY, URL, is_uuid7
from tests.integration import pg
from tests.integration.support import (
    API_KEY,
    AUTH,
    HEADERS,
    body,
    count_by_key,
    finish,
    hold_key,
    new_key,
    outbox_rows,
    payment_row,
    post,
)

pytestmark = pytest.mark.integration

TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z")


async def _total(admin: Any) -> int:
    count: int = await admin.fetchval("SELECT count(*) FROM payments")
    return count


def _assert_no_details(response: httpx.Response, server: pg.PgServer) -> None:
    assert response.headers["Content-Type"].startswith("application/problem+json")
    text = response.text + json.dumps(dict(response.headers))
    for leak in (
        "SELECT",
        "INSERT",
        "payments_api",
        "ck_",
        "pk_",
        "asyncpg",
        "sqlalchemy",
        f"{server.host}:{server.port}",
        server.passwords[pg.API_ROLE],
    ):
        assert leak not in text


def _assert_unavailable(response: httpx.Response, server: pg.PgServer) -> None:
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "2"
    assert response.json()["code"] == "service_unavailable"
    _assert_no_details(response, server)


def _assert_internal_error(response: httpx.Response, server: pg.PgServer) -> None:
    # Not retryable: no Retry-After, no hint of what the database said (spec §3.5).
    assert response.status_code == 500
    assert "Retry-After" not in response.headers
    assert response.json()["code"] == "internal_error"
    _assert_no_details(response, server)


@pytest.mark.case("API-01", "API-13", "IDE-01")
async def test_create_then_get_over_the_database(client: httpx.AsyncClient, admin: Any) -> None:
    key = new_key()
    created = await post(client, key=key)

    assert created.status_code == 202
    data = created.json()
    assert is_uuid7(data["payment_id"])
    assert data["status"] == "pending"
    assert TIMESTAMP.fullmatch(data["created_at"])
    assert created.headers["Location"] == f"{URL}/{data['payment_id']}"
    assert created.headers["Idempotency-Replayed"] == "false"
    assert created.headers["Cache-Control"] == "no-store"
    row = await payment_row(admin, key)
    assert str(row["id"]) == data["payment_id"]
    assert format_timestamp(row["created_at"]) == data["created_at"]
    [task] = await outbox_rows(admin, row["id"])
    # The request that created the payment is the one in the task (spec §2.2).
    assert str(task["request_id"]) == created.headers["X-Request-ID"]
    assert task["payload"] is not None

    fetched = await client.get(created.headers["Location"], headers=AUTH)
    assert fetched.status_code == 200
    view = fetched.json()
    assert view["payment_id"] == data["payment_id"]
    assert view["created_at"] == data["created_at"]
    assert view["amount"] == "1500.00"
    assert view["metadata"] == BODY["metadata"]
    assert view["webhook"] == {
        "event_id": None,
        "status": "not_ready",
        "attempts": 0,
        "next_attempt_at": None,
        "delivered_at": None,
    }

    replay = await post(client, key=key)
    assert replay.status_code == 202
    assert replay.headers["Idempotency-Replayed"] == "true"
    assert replay.json() == data
    assert len(await outbox_rows(admin, row["id"])) == 1


@pytest.mark.case("API-02")
async def test_optional_fields_take_their_defaults(client: httpx.AsyncClient, admin: Any) -> None:
    key = new_key()
    minimal = {k: BODY[k] for k in ("amount", "currency", "webhook_url")}

    response = await post(client, minimal, key=key)

    assert response.status_code == 202
    row = await payment_row(admin, key)
    assert row["description"] == ""
    assert json.loads(row["metadata"]) == {}


@pytest.mark.case("API-07")
@pytest.mark.parametrize(
    "headers",
    [
        [("X-API-Key", API_KEY), ("Content-Type", "application/json")],
        [*HEADERS.items(), ("Idempotency-Key", "bad key")],
        [*HEADERS.items(), ("Idempotency-Key", "a"), ("Idempotency-Key", "b")],
    ],
    ids=["missing", "invalid", "repeated"],
)
async def test_bad_idempotency_key_writes_nothing(
    client: httpx.AsyncClient, admin: Any, headers: list[tuple[str, str]]
) -> None:
    before = await _total(admin)

    response = await post(client, key=None, headers=headers)

    assert response.status_code == 400
    assert response.json()["code"] == "invalid_idempotency_key"
    assert await _total(admin) == before


@pytest.mark.case("API-08")
async def test_key_length_bounds_and_case(client: httpx.AsyncClient, admin: Any) -> None:
    longest = new_key().ljust(128, "x")
    responses = {key: await post(client, key=key) for key in (longest, longest[:-1] + "X", "Q")}
    too_long = await post(client, key=longest + "x")

    assert [r.status_code for r in responses.values()] == [202, 202, 202]
    ids = {r.json()["payment_id"] for r in responses.values()}
    assert len(ids) == 3  # keys that differ only in case are different keys
    assert too_long.status_code == 400
    assert await count_by_key(admin, longest + "x") == 0


@pytest.mark.case("IDE-02")
@pytest.mark.parametrize("outcome", ["succeeded", "failed"])
async def test_replay_reports_the_current_status(
    client: httpx.AsyncClient, pg_server: pg.PgServer, outcome: str
) -> None:
    key = new_key()
    first = await post(client, key=key)
    worker = await pg_server.connect(pg.WORKER_ROLE)
    try:
        await finish(worker, UUID(first.json()["payment_id"]), outcome)
    finally:
        await worker.close()

    replay = await post(client, key=key)

    assert replay.status_code == 202
    assert replay.headers["Idempotency-Replayed"] == "true"
    assert replay.json() == {**first.json(), "status": outcome}


@pytest.mark.case("IDE-04")
async def test_other_body_with_a_used_key_conflicts_and_changes_nothing(
    client: httpx.AsyncClient, admin: Any
) -> None:
    key = new_key()
    await post(client, key=key)
    before = dict(await payment_row(admin, key))

    conflict = await post(client, body(amount="1500.01"), key=key)

    assert conflict.status_code == 409
    problem = conflict.json()
    assert problem["code"] == "idempotency_conflict"
    assert "1500" not in conflict.text
    assert str(before["id"]) not in conflict.text
    assert dict(await payment_row(admin, key)) == before


@pytest.mark.case("IDE-05")
async def test_same_body_under_two_keys_is_two_payments(
    client: httpx.AsyncClient, admin: Any
) -> None:
    first = await post(client, key=new_key())
    second = await post(client, key=new_key())

    assert first.status_code == second.status_code == 202
    assert first.json()["payment_id"] != second.json()["payment_id"]
    for response in (first, second):
        assert len(await outbox_rows(admin, UUID(response.json()["payment_id"]))) == 1


@pytest.mark.case("IDE-09")
async def test_invalid_request_does_not_take_the_key(client: httpx.AsyncClient, admin: Any) -> None:
    key = new_key()

    invalid = await post(client, body(amount="12.345"), key=key)
    assert invalid.status_code == 422
    assert await count_by_key(admin, key) == 0

    fixed = await post(client, key=key)
    assert fixed.status_code == 202
    assert fixed.headers["Idempotency-Replayed"] == "false"


@pytest.mark.case("IDE-10")
async def test_key_locked_past_lock_timeout_is_503_and_retry_is_safe(
    client: httpx.AsyncClient, pg_server: pg.PgServer, admin: Any
) -> None:
    key = new_key()
    holder = await pg_server.connect()
    try:
        held = await hold_key(holder, key)
        blocked = await post(client, key=key)
        await holder.execute("COMMIT")
    finally:
        await holder.close()

    _assert_unavailable(blocked, pg_server)
    retry = await post(client, key=key)
    assert retry.status_code == 202
    assert retry.headers["Idempotency-Replayed"] == "true"
    assert retry.json()["payment_id"] == str(held.payment_id)
    assert await count_by_key(admin, key) == 1


@pytest.mark.case("API-12")
async def test_health_and_disabled_docs(client: httpx.AsyncClient) -> None:

    assert (await client.get("/health/live", headers=AUTH)).json() == {"status": "ok"}
    ready = await client.get("/health/ready", headers=AUTH)
    assert (ready.status_code, ready.json()) == (200, {"status": "ok"})
    assert (await client.get("/health/ready")).status_code == 401
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert (await client.get(path, headers=AUTH)).status_code == 404


@pytest.mark.case("API-12")
async def test_ready_is_503_on_an_unexpected_revision(
    client: httpx.AsyncClient, admin: Any, pg_server: pg.PgServer
) -> None:
    try:
        await admin.execute("UPDATE alembic_version SET version_num = '0002'")
        _assert_unavailable(await client.get("/health/ready", headers=AUTH), pg_server)
    finally:
        await admin.execute("UPDATE alembic_version SET version_num = '0001'")
    assert (await client.get("/health/ready", headers=AUTH)).status_code == 200


@pytest.mark.case("OPS-06", "API-12")
async def test_database_outage_and_recovery(
    client: httpx.AsyncClient, admin: Any, pg_server: pg.PgServer
) -> None:
    created = await post(client, key=new_key())
    location = created.headers["Location"]
    try:
        # The API role can no longer log in and its sessions are gone: the database is down
        # as far as the API can tell.
        await admin.execute(f"ALTER ROLE {pg.API_ROLE} NOLOGIN")
        await admin.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1",
            pg.API_ROLE,
        )
        live = await client.get("/health/live", headers=AUTH)
        assert live.status_code == 200
        _assert_unavailable(await client.get("/health/ready", headers=AUTH), pg_server)
        _assert_unavailable(await post(client, key=new_key()), pg_server)
        _assert_unavailable(await client.get(location, headers=AUTH), pg_server)
    finally:
        await admin.execute(f"ALTER ROLE {pg.API_ROLE} LOGIN")

    assert (await client.get("/health/ready", headers=AUTH)).status_code == 200
    assert (await post(client, key=new_key())).status_code == 202
    assert (await client.get(location, headers=AUTH)).status_code == 200


class _Tampering:
    """Passes T1 data the validation layer would never produce, to reach a CHECK."""

    def __init__(self, inner: PgPaymentRepository, **changes: Any) -> None:
        self._inner = inner
        self._changes = changes

    async def find_by_key(self, idempotency_key: str) -> KeyMatch | None:
        return await self._inner.find_by_key(idempotency_key)

    async def create(self, payment: NewPayment) -> tuple[bool, KeyMatch]:
        return await self._inner.create(replace(payment, **self._changes))

    async def get(self, payment_id: UUID) -> Any:
        return await self._inner.get(payment_id)

    async def ready(self) -> bool:
        return await self._inner.ready()


@pytest.mark.parametrize(
    "changes", [{"currency": "GBP"}, {"request_hash": b"short"}], ids=["currency", "hash"]
)
async def test_check_violation_is_500_without_details(
    repo: PgPaymentRepository, admin: Any, pg_server: pg.PgServer, changes: dict[str, Any]
) -> None:
    tampering = _Tampering(repo, **changes)
    policy = UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.TEST)
    deps = ApiDeps(
        repo=tampering, create=CreatePayment(tampering, policy), get=GetPayment(tampering)
    )
    app = create_app(deps, API_KEY.encode())
    key = new_key()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://api"
    ) as c:
        response = await post(c, key=key)

    _assert_internal_error(response, pg_server)
    assert "GBP" not in response.text
    assert await count_by_key(admin, key) == 0


async def test_missing_privilege_is_500_not_a_retry_loop(
    client: httpx.AsyncClient, admin: Any, pg_server: pg.PgServer
) -> None:
    key = new_key()
    await admin.execute(f"REVOKE INSERT ON outbox FROM {pg.API_ROLE}")
    try:
        response = await post(client, key=key)
    finally:
        await admin.execute(f"GRANT INSERT ON outbox TO {pg.API_ROLE}")

    _assert_internal_error(response, pg_server)
    assert await count_by_key(admin, key) == 0
    retry = await post(client, key=key)
    assert retry.status_code == 202
    assert retry.headers["Idempotency-Replayed"] == "false"
