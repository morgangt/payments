"""Databases of their own for the outbox and LISTEN integration tests (test plan §9.2).

:func:`postgres_server` gives the PostgreSQL test account of
:mod:`tests.integration.services`: a container with a random name and a random loopback port,
started per test module and removed afterwards, or the test stack's server inside ``qa``.

Each run gets its own database and its own roles with random suffixes, laid out like the
compose init script (spec §2.2, §7.3, §8.1): the schema owner applies migration 0001, the
worker role gets SELECT/INSERT/UPDATE through ``ALTER DEFAULT PRIVILEGES`` (SELECT only on
``alembic_version``, DELETE never) and the role timeouts of §2.2. The test account owns
nothing there itself; it acts for the roles it created (arranging rows, ending sessions).
"""

from __future__ import annotations

import json
import secrets
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final
from uuid import UUID

import asyncpg
from alembic import command
from pydantic import SecretStr
from sqlalchemy.engine import URL, Connection
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from payments.domain.constants import TaskKind
from payments.domain.messages import build_envelope
from tests.integration import services
from tests.integration.services import PgAccount, create_login_role, drop_database, drop_role
from tests.integration.services import quote as _quote
from tests.migration_support import alembic_config

WORKER_ROLE_SETTINGS: Final = {
    "lock_timeout": "5s",
    "statement_timeout": "10s",
    "idle_in_transaction_session_timeout": "15s",
    "timezone": "UTC",
}

# The test account of the server; the name is kept for the suites that import it.
PgServer = PgAccount


@dataclass(frozen=True, slots=True)
class OutboxDatabase:
    server: PgServer
    name: str
    migrator: str
    migrator_password: SecretStr
    worker: str
    worker_password: SecretStr

    def url(self, user: str, password: SecretStr) -> URL:
        return URL.create(
            "postgresql+asyncpg",
            username=user,
            password=password.get_secret_value(),
            host=self.server.host,
            port=self.server.port,
            database=self.name,
        )

    def worker_engine(self, pool_size: int = 4) -> AsyncEngine:
        """The runtime shape of §2.2: worker role, small pool, no echo, hidden parameters."""
        return create_async_engine(
            self.url(self.worker, self.worker_password),
            pool_size=pool_size,
            max_overflow=0,
            pool_timeout=3,
            echo=False,
            hide_parameters=True,
            connect_args={"server_settings": {"application_name": "payments-it-worker"}},
        )

    async def admin(self) -> asyncpg.Connection:
        """The test account in this database, for arranging rows and terminating backends."""
        return await self.server.connect(self.name)


@asynccontextmanager
async def postgres_server() -> AsyncIterator[PgServer]:
    async with services.pg_account() as account:
        yield account


async def _migrate(database: OutboxDatabase) -> None:
    engine = create_async_engine(
        database.url(database.migrator, database.migrator_password), poolclass=NullPool
    )
    config = alembic_config()

    def upgrade(connection: Connection) -> None:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")

    try:
        async with engine.begin() as connection:
            await connection.run_sync(upgrade)
    finally:
        await engine.dispose()


@asynccontextmanager
async def outbox_database(server: PgServer) -> AsyncIterator[OutboxDatabase]:
    suffix = secrets.token_hex(4)
    database = OutboxDatabase(
        server=server,
        name=f"payments_it_{suffix}",
        migrator=f"migrator_it_{suffix}",
        migrator_password=SecretStr(secrets.token_hex(32)),
        worker=f"worker_it_{suffix}",
        worker_password=SecretStr(secrets.token_hex(32)),
    )
    db, migrator, worker = (
        _quote(database.name),
        _quote(database.migrator),
        _quote(database.worker),
    )
    # Whatever setup step fails, the cleanup below drops what exists (IF EXISTS).
    try:
        admin = await server.connect()
        try:
            await create_login_role(
                admin, database.migrator, database.migrator_password.get_secret_value()
            )
            await create_login_role(
                admin,
                database.worker,
                database.worker_password.get_secret_value(),
                WORKER_ROLE_SETTINGS,
            )
            await admin.execute(f"CREATE DATABASE {db} OWNER {migrator}")
            await admin.execute(f"REVOKE ALL ON DATABASE {db} FROM PUBLIC")
            await admin.execute(f"GRANT CONNECT ON DATABASE {db} TO {worker}")
        finally:
            await admin.close()
        owner = await server.connect(database.name)
        try:
            await owner.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            await owner.execute(f"GRANT USAGE ON SCHEMA public TO {worker}")
            await owner.execute(
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {migrator} IN SCHEMA public "
                f"GRANT SELECT, INSERT, UPDATE ON TABLES TO {worker}"
            )
            await _migrate(database)
            await owner.execute(f"REVOKE INSERT, UPDATE ON alembic_version FROM {worker}")
        finally:
            await owner.close()
        yield database
    finally:
        admin = await server.connect()
        try:
            await drop_database(admin, database.name)
            await drop_role(admin, database.worker)
            await drop_role(admin, database.migrator)
        finally:
            await admin.close()


# --- arranging rows ----------------------------------------------------------------------


async def insert_payment(connection: asyncpg.Connection) -> UUID:
    payment_id = uuid.uuid7()
    await connection.execute(
        """
        INSERT INTO payments (id, idempotency_key, request_hash, amount, currency,
            webhook_url, status, simulate_decline, process_attempts, created_at, updated_at,
            webhook_status, webhook_attempts)
        VALUES ($1, $2, $3, 10.00, 'RUB', 'https://example.com/hook', 'pending', false, 0,
            now(), now(), 'not_ready', 0)
        """,
        payment_id,
        f"key-{payment_id}",
        secrets.token_bytes(32),
    )
    return payment_id


async def insert_task(
    connection: asyncpg.Connection,
    *,
    payment_id: UUID | None = None,
    attempt: int = 1,
    available_in: timedelta = timedelta(0),
    publish_after_in: timedelta | None = None,
    payload: dict[str, Any] | None = None,
) -> UUID:
    """A ``payment.process`` row as T1 writes it (``publish_after = available_at``).

    ``available_in``/``publish_after_in`` are offsets from ``now()`` of the database.
    """
    if payment_id is None:
        payment_id = await insert_payment(connection)
    task_id = uuid.uuid7()
    if payload is None:
        payload = build_envelope(
            kind=TaskKind.PAYMENT_PROCESS,
            message_id=str(task_id),
            payment_id=str(payment_id),
            attempt=attempt,
        ).model_dump(mode="json")
    await connection.execute(
        """
        INSERT INTO outbox (id, payment_id, kind, attempt, payload, request_id, created_at,
            available_at, publish_attempts, publish_after)
        VALUES ($1, $2, 'payment.process', $3, $4::jsonb, $5, now(), now() + $6,
            0, now() + $7)
        """,
        task_id,
        payment_id,
        attempt,
        _json(payload),
        uuid.uuid7(),
        available_in,
        publish_after_in if publish_after_in is not None else available_in,
    )
    return task_id


def _json(value: dict[str, Any]) -> str:
    return json.dumps(value)


async def outbox_row(connection: asyncpg.Connection, task_id: UUID) -> dict[str, Any]:
    row = await connection.fetchrow(
        """
        SELECT *, extract(epoch FROM publish_after - now())::float8 AS publish_in,
            extract(epoch FROM lease_until - now())::float8 AS lease_in
        FROM outbox WHERE id = $1
        """,
        task_id,
    )
    assert row is not None
    return dict(row)


async def terminate(connection: asyncpg.Connection, application_name: str) -> int:
    """``pg_terminate_backend`` for every session of ``application_name`` in this database."""
    terminated = await connection.fetchval(
        """
        SELECT count(*) FILTER (WHERE pg_terminate_backend(pid))
        FROM pg_stat_activity
        WHERE datname = current_database() AND application_name = $1
        """,
        application_name,
    )
    return int(terminated)


async def table_privileges(connection: asyncpg.Connection, role: str) -> dict[str, set[str]]:
    rows = await connection.fetch(
        """
        SELECT table_name, privilege_type FROM information_schema.role_table_grants
        WHERE grantee = $1 AND table_schema = 'public'
        """,
        role,
    )
    grants: dict[str, set[str]] = {}
    for row in rows:
        grants.setdefault(row["table_name"], set()).add(row["privilege_type"])
    return grants
