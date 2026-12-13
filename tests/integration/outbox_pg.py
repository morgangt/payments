"""Throwaway PostgreSQL 17 for the outbox and LISTEN integration tests (test plan §9.2).

A container with a random name and a random loopback port is started per test module and
removed afterwards. ``PAYMENTS_IT_PG_ADMIN_URL`` (``postgresql://user:password@host:port/db``)
points the tests at an existing server instead, for runners without Docker.

Each run gets its own database and its own roles with random suffixes, laid out like the
compose init script (spec §2.2, §7.3, §8.1): the schema owner applies migration 0001, the
worker role gets SELECT/INSERT/UPDATE through ``ALTER DEFAULT PRIVILEGES`` (SELECT only on
``alembic_version``, DELETE never) and the role timeouts of §2.2.
"""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import shutil
import subprocess
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final
from uuid import UUID

import asyncpg
from alembic import command
from pydantic import SecretStr
from sqlalchemy.engine import URL, Connection, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from payments.domain.constants import TaskKind
from payments.domain.messages import build_envelope
from tests.migration_support import alembic_config

IMAGE: Final = os.environ.get("PAYMENTS_IT_PG_IMAGE", "postgres:17.12-trixie")
ADMIN_URL_ENV: Final = "PAYMENTS_IT_PG_ADMIN_URL"
READY_TIMEOUT_SECONDS: Final = 60.0
WORKER_ROLE_SETTINGS: Final = {
    "lock_timeout": "5s",
    "statement_timeout": "10s",
    "idle_in_transaction_session_timeout": "15s",
    "timezone": "UTC",
}


@dataclass(frozen=True, slots=True)
class PgServer:
    host: str
    port: int
    user: str
    password: SecretStr
    database: str

    async def connect(self, database: str | None = None) -> asyncpg.Connection:
        return await asyncpg.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password.get_secret_value(),
            database=database or self.database,
        )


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
        """Superuser connection to this database, for arranging rows and terminating backends."""
        return await self.server.connect(self.name)


def _docker(*args: str, env: dict[str, str] | None = None) -> str:
    docker = shutil.which("docker")
    assert docker is not None, "integration tests need Docker or " + ADMIN_URL_ENV
    result = subprocess.run(
        [docker, *args], check=True, capture_output=True, text=True, timeout=120, env=env
    )
    return result.stdout.strip()


async def _wait_ready(server: PgServer) -> None:
    deadline = time.monotonic() + READY_TIMEOUT_SECONDS
    while True:
        try:
            connection = await server.connect()
        except OSError, asyncpg.PostgresError, asyncpg.InterfaceError:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(0.25)
            continue
        try:
            await connection.fetchval("SELECT 1")
            return
        finally:
            await connection.close()


@contextmanager
def _container() -> Iterator[PgServer]:
    name = f"payments-it-pg-{secrets.token_hex(6)}"
    password = secrets.token_hex(32)
    # The password travels in the environment of ``docker`` only, never in argv.
    _docker(
        "run",
        "--detach",
        "--rm",
        "--name",
        name,
        "--label",
        "payments.it=outbox",
        "--env",
        "POSTGRES_PASSWORD",
        "--publish",
        "127.0.0.1::5432",
        "--tmpfs",
        "/var/lib/postgresql/data",
        IMAGE,
        "-c",
        "fsync=off",
        "-c",
        "full_page_writes=off",
        env={**os.environ, "POSTGRES_PASSWORD": password},
    )
    try:
        host, _, port = _docker("port", name, "5432/tcp").splitlines()[0].rpartition(":")
        yield PgServer(host, int(port), "postgres", SecretStr(password), "postgres")
    finally:
        _docker("rm", "--force", "--volumes", name)


@asynccontextmanager
async def postgres_server() -> AsyncIterator[PgServer]:
    external = os.environ.get(ADMIN_URL_ENV)
    if external:
        url = make_url(external)
        assert url.host and url.username and url.password is not None
        yield PgServer(
            url.host,
            url.port or 5432,
            url.username,
            SecretStr(str(url.password)),
            url.database or "postgres",
        )
        return
    with _container() as server:
        await _wait_ready(server)
        yield server


def _quote(identifier: str) -> str:
    assert identifier.replace("_", "").isalnum()
    return f'"{identifier}"'


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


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
    admin = await server.connect()
    try:
        await admin.execute(
            f"CREATE ROLE {migrator} LOGIN PASSWORD "
            f"{_literal(database.migrator_password.get_secret_value())}"
        )
        await admin.execute(
            f"CREATE ROLE {worker} LOGIN PASSWORD "
            f"{_literal(database.worker_password.get_secret_value())}"
        )
        for name, value in WORKER_ROLE_SETTINGS.items():
            await admin.execute(f"ALTER ROLE {worker} SET {name} = {_literal(value)}")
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
    try:
        yield database
    finally:
        admin = await server.connect()
        try:
            await admin.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
            await admin.execute(f"DROP ROLE IF EXISTS {worker}")
            await admin.execute(f"DROP ROLE IF EXISTS {migrator}")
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
