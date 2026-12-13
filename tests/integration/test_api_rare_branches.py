"""Rare failure branches of the API over a real PostgreSQL (test plan P2: IDE-10/11, DB-08, OPS-11).

Each test builds its own API from the composition root when it needs settings other than the
session's (a policy, a pool size); all of them share the session database and never reuse an
idempotency key.
"""

from __future__ import annotations

import asyncio
import secrets
import time
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from typing import Any, Final
from uuid import UUID, uuid7

import asyncpg
import httpx
import pytest

from payments.api.asgi import build_app
from payments.domain.constants import WebhookUrlPolicy
from payments.domain.timefmt import format_timestamp
from payments.settings import ApiSettings
from tests.integration import pg
from tests.integration.conftest import api_settings_for
from tests.integration.support import (
    AUTH,
    body,
    count_by_key,
    db_events,
    hold_key,
    lifespan,
    new_key,
    outbox_rows,
    payment_row,
    post,
    wait_for_lock_waiters,
)

pytestmark = pytest.mark.integration

# OPS-11: no request may hang longer than this, whatever the pool does.
REQUEST_CEILING_SECONDS: Final = 10.0
# OPS-11 holds the pool with requests waiting on locks. With the API role's lock_timeout (3 s)
# they let go after 3 s, and a burst that starts 2 s late on a slow runner already finds the
# pool free again. A role whose lock_timeout is as long as it can be leaves more room: still
# below its statement_timeout (5 s) and the API's client-side command timeout (6 s), so the
# lock timeout is what ends the wait.
PATIENT_LOCK_TIMEOUT: Final = "4500ms"


@asynccontextmanager
async def serving(settings: ApiSettings) -> AsyncIterator[httpx.AsyncClient]:
    """A client of an API built for ``settings``; its pool is disposed on exit."""
    app = build_app(settings)
    async with (
        lifespan(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api") as c,
    ):
        yield c


def assert_unavailable(response: httpx.Response) -> None:
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "2"
    assert response.headers["Content-Type"].startswith("application/problem+json")
    assert response.json()["code"] == "service_unavailable"


async def timed(request: Awaitable[httpx.Response]) -> tuple[httpx.Response, float]:
    started = time.monotonic()
    response = await request
    return response, time.monotonic() - started


# --- IDE-10 -------------------------------------------------------------------------------


@pytest.mark.case("IDE-10")
async def test_requests_behind_a_lock_that_rolls_back_fail_fast_and_retry_creates_once(
    client: httpx.AsyncClient, pg_server: pg.PgServer, admin: Any
) -> None:
    """The other outcome of IDE-10: the lock holder rolls back instead of committing."""
    key = new_key()
    holder = await pg_server.connect()
    try:
        await hold_key(holder, key)
        started = time.monotonic()
        blocked = await asyncio.gather(*(post(client, key=key) for _ in range(3)))
        elapsed = time.monotonic() - started
        await holder.execute("ROLLBACK")
    finally:
        await holder.close()

    for response in blocked:
        assert_unavailable(response)
    # The API role's lock_timeout (3 s) ends the wait, well before its statement_timeout (5 s).
    assert 2.5 <= elapsed < 5
    assert await count_by_key(admin, key) == 0

    retry = await post(client, key=key)
    again = await post(client, key=key)

    assert retry.status_code == again.status_code == 202
    assert retry.headers["Idempotency-Replayed"] == "false"
    assert again.headers["Idempotency-Replayed"] == "true"
    assert again.json() == retry.json()
    assert await count_by_key(admin, key) == 1
    assert len(await outbox_rows(admin, UUID(retry.json()["payment_id"]))) == 1


@pytest.mark.case("IDE-10")
async def test_a_holder_rolling_back_while_requests_wait_lets_one_of_them_create(
    client: httpx.AsyncClient, pg_server: pg.PgServer, admin: Any
) -> None:
    """IDE-10 when the holder rolls back before the lock timeout, while three requests wait.

    The first waiter's INSERT goes through, the others then wait on it and find its row: one
    payment, created once, and the same answer for all three.
    """
    key = new_key()
    holder = await pg_server.connect()
    try:
        await hold_key(holder, key)
        waiting = [asyncio.create_task(timed(post(client, key=key))) for _ in range(3)]
        await wait_for_lock_waiters(admin, 3)
        await holder.execute("ROLLBACK")
        answered = await asyncio.wait_for(asyncio.gather(*waiting), REQUEST_CEILING_SECONDS)
    finally:
        await holder.close()

    responses = [response for response, _ in answered]
    assert [response.status_code for response in responses] == [202, 202, 202]
    replayed = sorted(response.headers["Idempotency-Replayed"] for response in responses)
    assert replayed == ["false", "true", "true"]
    assert len({response.json()["payment_id"] for response in responses}) == 1
    assert len({response.json()["created_at"] for response in responses}) == 1
    # Released by the rollback, not by the lock timeout (3 s): nobody got a 503.
    assert max(elapsed for _, elapsed in answered) < 3
    assert await count_by_key(admin, key) == 1
    assert len(await outbox_rows(admin, UUID(responses[0].json()["payment_id"]))) == 1


# --- IDE-11 -------------------------------------------------------------------------------

KEPT: Final = "https://hooks.example.com/payments"
REMOVED: Final = "https://other.example.com/payments"


@pytest.mark.case("IDE-11")
async def test_address_removed_from_the_allowlist_after_creation(
    pg_server: pg.PgServer, admin: Any
) -> None:
    before = api_settings_for(
        pg_server,
        webhook_url_policy=WebhookUrlPolicy.ALLOWLIST,
        webhook_allowed_urls=(KEPT, REMOVED),
    )
    after = api_settings_for(
        pg_server, webhook_url_policy=WebhookUrlPolicy.ALLOWLIST, webhook_allowed_urls=(KEPT,)
    )
    data = body(webhook_url=REMOVED)
    key, fresh = new_key(), new_key()

    async with serving(before) as c:
        first = await post(c, data, key=key)
    assert first.status_code == 202
    payment_id = UUID(first.json()["payment_id"])

    async with serving(after) as c:
        replay = await post(c, data, key=key)
        rejected = await post(c, data, key=fresh)
        conflict = await post(c, body(webhook_url=REMOVED, amount="1.00"), key=key)
        allowed = await post(c, body(webhook_url=KEPT), key=new_key())
        fetched = await c.get(first.headers["Location"], headers=AUTH)

    # A replay is answered from the stored payment, before the policy is consulted (§3.1).
    assert replay.status_code == 202
    assert replay.headers["Idempotency-Replayed"] == "true"
    assert replay.json() == first.json()
    assert len(await outbox_rows(admin, payment_id)) == 1
    # A new key is a new payment and meets the current policy.
    assert rejected.status_code == 422
    assert rejected.json()["code"] == "webhook_not_allowed"
    assert rejected.json()["errors"] == [{"field": "webhook_url", "reason": "not_in_allowlist"}]
    assert await count_by_key(admin, fresh) == 0
    # The used key still compares the body first: a different body is a conflict, not a 422.
    assert conflict.status_code == 409
    assert conflict.json()["code"] == "idempotency_conflict"
    assert allowed.status_code == 202
    assert fetched.status_code == 200
    assert fetched.json()["payment_id"] == str(payment_id)
    assert (await payment_row(admin, key))["webhook_url"] == REMOVED


# --- DB-08 --------------------------------------------------------------------------------

API_ZONE: Final = "Asia/Kathmandu"  # +05:45, no DST
WORKER_ZONE: Final = "America/St_Johns"  # -03:30 / -02:30 with DST
READER_ZONE: Final = "Pacific/Chatham"  # +12:45 / +13:45 with DST


async def _session_zone(pg_server: pg.PgServer, role: str) -> str:
    conn = await pg_server.connect(role)
    try:
        zone: str = await conn.fetchval("SHOW timezone")
        return zone
    finally:
        await conn.close()


@pytest.mark.case("DB-08")
async def test_instants_do_not_depend_on_the_session_time_zone(
    pg_server: pg.PgServer, admin: Any
) -> None:
    key = new_key()
    try:
        # New API sessions start in a zone far from UTC, as if ALTER ROLE ... SET timezone
        # had been forgotten; the reader and the writer below use two other zones.
        await admin.execute(f"ALTER ROLE {pg.API_ROLE} SET timezone = '{API_ZONE}'")
        assert await _session_zone(pg_server, pg.API_ROLE) == API_ZONE
        async with serving(api_settings_for(pg_server)) as c:
            created = await post(c, key=key)
            assert created.status_code == 202
            payment_id = UUID(created.json()["payment_id"])
            row = await payment_row(admin, key)
            processed_at, next_attempt_at = await _finish_in_another_zone(
                pg_server, payment_id, row["created_at"]
            )
            fetched = await c.get(created.headers["Location"], headers=AUTH)
            replay = await post(c, key=key)
    finally:
        await admin.execute(f"ALTER ROLE {pg.API_ROLE} SET timezone = 'UTC'")
    assert await _session_zone(pg_server, pg.API_ROLE) == "UTC"

    view = fetched.json()
    # The instant the database stored is the instant the API reports, always in UTC with Z.
    assert created.json()["created_at"] == format_timestamp(row["created_at"])
    assert view["created_at"] == created.json()["created_at"] == replay.json()["created_at"]
    assert view["processed_at"] == format_timestamp(processed_at)
    assert view["webhook"]["next_attempt_at"] == format_timestamp(next_attempt_at)
    for value in (view["created_at"], view["processed_at"], view["webhook"]["next_attempt_at"]):
        assert value.endswith("Z")
        assert "+" not in value

    reader = await pg_server.connect()
    try:
        await reader.execute(f"SET TIME ZONE '{READER_ZONE}'")
        stored = await reader.fetchrow(
            "SELECT created_at, processed_at, next_attempt_at, created_at::text AS local_text "
            "FROM payments WHERE id = $1",
            payment_id,
        )
    finally:
        await reader.close()
    # Text in the session zone differs, the instants do not.
    assert not stored["local_text"].endswith("+00")
    assert stored["created_at"] == row["created_at"]
    assert stored["processed_at"] == processed_at
    assert stored["next_attempt_at"] == next_attempt_at


async def _finish_in_another_zone(
    pg_server: pg.PgServer, payment_id: UUID, created_at: datetime
) -> tuple[datetime, datetime]:
    """T2 from a worker session in :data:`WORKER_ZONE`: one bound value, one text literal."""
    processed_at = (created_at + timedelta(seconds=1, microseconds=1)).astimezone(
        timezone(timedelta(hours=5))
    )
    next_attempt_at = (created_at + timedelta(minutes=1)).replace(microsecond=0)
    # A literal with an explicit offset is one instant in every zone.
    literal = next_attempt_at.astimezone(timezone(timedelta(hours=-7))).isoformat()
    worker = await pg_server.connect(pg.WORKER_ROLE)
    try:
        await worker.execute(f"SET TIME ZONE '{WORKER_ZONE}'")
        status = await worker.execute(
            """
            UPDATE payments SET status = 'succeeded', process_attempts = 1, processed_at = $2,
                event_id = $3, webhook_status = 'scheduled',
                next_attempt_at = $4::text::timestamptz, updated_at = now()
            WHERE id = $1 AND status = 'pending'
            """,
            payment_id,
            processed_at,
            uuid7(),
            literal,
        )
    finally:
        await worker.close()
    assert status == "UPDATE 1"
    return processed_at.astimezone(UTC), next_attempt_at.astimezone(UTC)


@pytest.mark.case("DB-08")
async def test_every_timestamp_column_is_timestamptz(admin: Any) -> None:
    rows = await admin.fetch(
        """
        SELECT table_name, column_name, data_type FROM information_schema.columns
        WHERE table_schema = 'public'
            AND (data_type LIKE 'timestamp%' OR data_type LIKE 'time %' OR data_type = 'date')
        """
    )

    # Every table of the schema, so a table added later is covered without editing this test.
    assert {row["table_name"] for row in rows} >= {"payments", "outbox"}
    assert [
        f"{row['table_name']}.{row['column_name']}: {row['data_type']}"
        for row in rows
        if row["data_type"] != "timestamp with time zone"
    ] == []


# --- OPS-11 -------------------------------------------------------------------------------


async def create_login_role(admin: Any, role: str, password: str) -> None:
    """``CREATE ROLE ... LOGIN PASSWORD`` without the password reaching the server log.

    A utility statement takes no bind parameters, so the value is a quoted literal in the
    SQL text; as in tools/init-db.sh, the transaction keeps that text out of the log even
    if the statement fails.
    """
    assert role.replace("_", "").isalnum(), role
    literal = "'" + password.replace("'", "''") + "'"
    async with admin.transaction():
        await admin.execute("SET LOCAL log_statement = 'none'")
        await admin.execute("SET LOCAL log_min_error_statement = 'panic'")
        await admin.execute("SET LOCAL log_min_duration_statement = -1")
        await admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD {literal}")


async def test_a_failed_role_creation_keeps_the_password_out_of_the_log(
    pg_server: pg.PgServer, admin: Any
) -> None:
    role = f"payments_api_patient_{secrets.token_hex(4)}"
    password = secrets.token_hex(32)
    await create_login_role(admin, role, password)
    try:
        with pytest.raises(asyncpg.DuplicateObjectError):
            await create_login_role(admin, role, password)
    finally:
        await admin.execute(f"DROP ROLE {role}")
    process = await asyncio.create_subprocess_exec(
        "docker",
        "logs",
        pg_server.container,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,  # the server logs to stderr
    )
    out, _ = await process.communicate()
    assert process.returncode == 0
    server_log = out.decode(errors="replace")
    assert f'role "{role}" already exists' in server_log  # the error itself is logged
    assert password not in server_log


@asynccontextmanager
async def patient_api_role(pg_server: pg.PgServer, admin: Any) -> AsyncIterator[str]:
    """The API role's privileges and password with :data:`PATIENT_LOCK_TIMEOUT`."""
    role = f"payments_api_patient_{secrets.token_hex(4)}"
    await create_login_role(admin, role, pg_server.passwords[pg.API_ROLE])
    try:
        settings = {**pg.ROLE_SETTINGS[pg.API_ROLE], "lock_timeout": PATIENT_LOCK_TIMEOUT}
        for name, value in settings.items():
            await admin.execute(f"ALTER ROLE {role} SET {name} = '{value}'")
        await admin.execute(f"GRANT CONNECT ON DATABASE {pg.DB_NAME} TO {role}")
        await admin.execute(f"GRANT USAGE ON SCHEMA public TO {role}")
        await admin.execute(f"GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA public TO {role}")
        yield role
    finally:
        await admin.execute(f"DROP OWNED BY {role}")
        await admin.execute(f"DROP ROLE {role}")


@pytest.mark.case("OPS-11")
async def test_exhausted_pool_answers_503_quickly_and_ready_recovers(
    pg_server: pg.PgServer, admin: Any, caplog: pytest.LogCaptureFixture
) -> None:
    async with patient_api_role(pg_server, admin) as role:
        await _exhaust_the_pool(pg_server, admin, caplog, role)


async def _exhaust_the_pool(
    pg_server: pg.PgServer, admin: Any, caplog: pytest.LogCaptureFixture, role: str
) -> None:
    # Two connections, no overflow, a one-second wait for a free one (spec §2.2 allows ≤ 3 s).
    settings = api_settings_for(
        pg_server,
        db_user=role,
        db_pool_size=2,
        db_pool_max_overflow=0,
        db_pool_timeout_seconds=1.0,
    )
    held = [new_key("busy") for _ in range(2)]
    burst_keys = [new_key("burst") for _ in range(10)]
    holders: list[Any] = []
    async with serving(settings) as c:
        existing = await post(c, key=new_key())
        location = existing.headers["Location"]
        try:
            for key in held:
                holders.append(await pg_server.connect())
                await hold_key(holders[-1], key)
            # Each of these takes a pooled connection and waits on a key lock with it.
            busy = [asyncio.create_task(timed(post(c, key=key))) for key in held]
            await wait_for_lock_waiters(admin, len(held))
            load = [
                *(post(c, key=key) for key in burst_keys),
                *(c.get(location, headers=AUTH) for _ in range(10)),
                *(c.get("/health/ready", headers=AUTH) for _ in range(10)),
            ]
            burst = await asyncio.wait_for(
                asyncio.gather(*(timed(request) for request in load)), REQUEST_CEILING_SECONDS
            )
            stuck = await asyncio.wait_for(asyncio.gather(*busy), REQUEST_CEILING_SECONDS)
        finally:
            for holder in holders:
                await holder.execute("ROLLBACK")
                await holder.close()

        live = await c.get("/health/live", headers=AUTH)
        ready = [await c.get("/health/ready", headers=AUTH) for _ in range(3)]
        recovered = await post(c, key=new_key())
        retried = [await post(c, key=key) for key in held]

    # Under load nothing hangs: every request is answered, all with a retryable 503.
    for response, elapsed in [*burst, *stuck]:
        assert_unavailable(response)
        assert elapsed < REQUEST_CEILING_SECONDS
    # Requests that never got a connection waited for the pool, not for a lock.
    assert max(elapsed for _, elapsed in burst) < 2.5
    for key in burst_keys:
        assert await count_by_key(admin, key) == 0
    events = {event["error_code"] for event in db_events(caplog.records)}
    assert {"pool_timeout", "lock_timeout"} <= events

    # The pool is whole again once the locks are gone.
    assert live.status_code == 200
    assert [(r.status_code, r.json()) for r in ready] == [(200, {"status": "ok"})] * 3
    assert recovered.status_code == 202
    for key, response in zip(held, retried, strict=True):
        assert response.status_code == 202
        assert response.headers["Idempotency-Replayed"] == "false"
        assert await count_by_key(admin, key) == 1
