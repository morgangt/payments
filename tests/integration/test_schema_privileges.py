"""Applied migration, role privileges and role timeouts (spec §2.2, §4, §7.3, §8.1)."""

from __future__ import annotations

from typing import Any
from uuid import uuid7

import asyncpg  # type: ignore[import-untyped]
import pytest

from payments.db.models import SCHEMA_REVISION
from payments.db.repo import PgPaymentRepository
from tests.integration import pg
from tests.integration.support import new_payment

pytestmark = pytest.mark.integration


@pytest.mark.case("DB-01")
async def test_upgrade_is_applied_once_and_repeatable(pg_server: pg.PgServer, admin: Any) -> None:
    tables = await admin.fetch(
        "SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'public' ORDER BY 1"
    )
    assert [(t["tablename"], t["tableowner"]) for t in tables] == [
        ("alembic_version", pg.MIGRATOR_ROLE),
        ("outbox", pg.MIGRATOR_ROLE),
        ("payments", pg.MIGRATOR_ROLE),
    ]

    await pg.alembic(pg_server, "upgrade", "head")  # a second run changes nothing

    assert await admin.fetch("SELECT version_num FROM alembic_version") == [(SCHEMA_REVISION,)]
    current = await pg.alembic(pg_server, "current")
    assert f"{SCHEMA_REVISION} (head)" in current


@pytest.mark.case("DB-03")
async def test_database_enforces_key_and_task_uniqueness(
    repo: PgPaymentRepository, pg_server: pg.PgServer
) -> None:
    payment = new_payment()
    await repo.create(payment)
    api = await pg_server.connect(pg.API_ROLE)
    try:
        with pytest.raises(asyncpg.UniqueViolationError) as key_clash:
            await api.execute(
                """
                INSERT INTO payments (id, idempotency_key, request_hash, amount, currency,
                    webhook_url, status, simulate_decline, process_attempts, created_at,
                    updated_at, webhook_status, webhook_attempts)
                VALUES ($1, $2, $3, 1, 'RUB', 'http://x', 'pending', false, 0, now(), now(),
                    'not_ready', 0)
                """,
                uuid7(),
                payment.idempotency_key,
                payment.request_hash,
            )
        task_id = uuid7()
        with pytest.raises(asyncpg.UniqueViolationError) as task_clash:
            await api.execute(
                """
                INSERT INTO outbox (id, payment_id, kind, attempt, payload, request_id,
                    created_at, available_at, publish_attempts, publish_after)
                VALUES ($1, $2, 'payment.process', 1, $3::jsonb, $4, now(), now(), 0, now())
                """,
                task_id,
                payment.payment_id,
                f'{{"version": 1, "message_id": "{task_id}", "payment_id": '
                f'"{payment.payment_id}", "kind": "payment.process", "attempt": 1}}',
                uuid7(),
            )
    finally:
        await api.close()

    assert key_clash.value.constraint_name == "uq_payments_idempotency_key"
    assert task_clash.value.constraint_name == "uq_outbox_payment_kind_attempt"


@pytest.mark.case("DB-05")
async def test_outbox_rows_need_their_payment(repo: PgPaymentRepository, admin: Any) -> None:
    payment = new_payment()
    await repo.create(payment)
    orphan_id, missing_payment = uuid7(), uuid7()
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await admin.execute(
            """
            INSERT INTO outbox (id, payment_id, kind, attempt, payload, request_id, created_at,
                available_at, publish_attempts, publish_after)
            VALUES ($1, $2, 'payment.process', 1, $3::jsonb, $4, now(), now(), 0, now())
            """,
            orphan_id,
            missing_payment,
            f'{{"message_id": "{orphan_id}", "payment_id": "{missing_payment}", '
            '"kind": "payment.process", "attempt": 1}',
            uuid7(),
        )
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await admin.execute("DELETE FROM payments WHERE id = $1", payment.payment_id)


_API_DENIED = (
    "DELETE FROM payments",
    "DELETE FROM outbox",
    "TRUNCATE payments",
    "UPDATE payments SET status = status",
    "UPDATE outbox SET handled_at = now()",
    "UPDATE alembic_version SET version_num = version_num",
    "CREATE TABLE extra (id int)",
    "ALTER TABLE payments ADD COLUMN extra int",
    "DROP TABLE outbox",
)
_WORKER_DENIED = (
    "DELETE FROM payments",
    "DELETE FROM outbox",
    "TRUNCATE outbox",
    "CREATE TABLE extra (id int)",
    "ALTER TABLE outbox ADD COLUMN extra int",
    "DROP TABLE payments",
)


async def _denied(conn: Any, statement: str) -> None:
    async with conn.transaction():
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await conn.execute(statement)


@pytest.mark.case("DB-07")
@pytest.mark.parametrize(
    ("role", "denied"),
    [(pg.API_ROLE, _API_DENIED), (pg.WORKER_ROLE, _WORKER_DENIED)],
    ids=["api", "worker"],
)
async def test_runtime_roles_have_no_ddl_and_no_delete(
    pg_server: pg.PgServer, role: str, denied: tuple[str, ...]
) -> None:
    conn = await pg_server.connect(role)
    try:
        for statement in denied:
            await _denied(conn, statement)
        # Both read the schema revision for their readiness checks.
        assert await conn.fetchval("SELECT version_num FROM alembic_version") == SCHEMA_REVISION
        assert await conn.fetchval("SELECT count(*) FROM payments") >= 0
    finally:
        await conn.close()


@pytest.mark.case("DB-07")
async def test_worker_may_update_what_the_api_may_not(
    repo: PgPaymentRepository, pg_server: pg.PgServer
) -> None:
    payment = new_payment()
    await repo.create(payment)
    worker = await pg_server.connect(pg.WORKER_ROLE)
    try:
        result = await worker.execute(
            "UPDATE payments SET updated_at = now() WHERE id = $1", payment.payment_id
        )
    finally:
        await worker.close()
    assert result == "UPDATE 1"


@pytest.mark.parametrize("role", [pg.API_ROLE, pg.WORKER_ROLE])
async def test_role_timeouts_come_from_the_role(pg_server: pg.PgServer, role: str) -> None:
    conn = await pg_server.connect(role)
    try:
        values = {name: await conn.fetchval(f"SHOW {name}") for name in pg.ROLE_SETTINGS[role]}
    finally:
        await conn.close()
    assert values == pg.ROLE_SETTINGS[role]
