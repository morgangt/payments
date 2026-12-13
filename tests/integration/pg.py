"""The session database of the integration suite.

The test account of :mod:`tests.integration.services` (a throwaway container's or the test
stack's) creates the database :data:`DB_NAME` and the login roles the services use, laid out
the way the init script of spec §8.1 does it (role settings of §2.2, default privileges of the
schema owner), applies the migrations with ``alembic upgrade head`` as the schema owner, and
drops all of it at the end. Nothing is shared with the stack's own ``payments`` database or its
roles: the names here are the suite's own, and a run first removes what an interrupted one left.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import asyncpg

from tests.integration import services
from tests.integration.services import PgAccount, create_login_role, drop_database, drop_role

ROOT: Final = Path(__file__).resolve().parents[2]
DB_NAME: Final = "payments_it"
# Local listeners of the tests (API processes, closed ports) bind here.
HOST: Final = services.LOOPBACK

API_ROLE: Final = "payments_api_it"
WORKER_ROLE: Final = "payments_worker_it"
MIGRATOR_ROLE: Final = "migrator_it"
# Same privileges as the API role, statement_timeout far below lock_timeout: lets a test
# observe a statement timeout without waiting seconds.
SLOW_API_ROLE: Final = "payments_api_slow_it"
SLOW_STATEMENT_TIMEOUT_MS: Final = 300
ROLES: Final = (MIGRATOR_ROLE, API_ROLE, WORKER_ROLE, SLOW_API_ROLE)

# Spec §2.2: role timeouts are set with ALTER ROLE, not by the application.
ROLE_SETTINGS: Final = {
    API_ROLE: {
        "lock_timeout": "3s",
        "statement_timeout": "5s",
        "idle_in_transaction_session_timeout": "15s",
        "timezone": "UTC",
    },
    WORKER_ROLE: {
        "lock_timeout": "5s",
        "statement_timeout": "10s",
        "idle_in_transaction_session_timeout": "15s",
        "timezone": "UTC",
    },
    SLOW_API_ROLE: {
        "lock_timeout": "3s",
        "statement_timeout": f"{SLOW_STATEMENT_TIMEOUT_MS}ms",
        "idle_in_transaction_session_timeout": "15s",
        "timezone": "UTC",
    },
}


def _secret() -> str:
    return secrets.token_hex(32)


@dataclass(frozen=True, slots=True)
class PgServer:
    """The session database: the test account plus the roles it created for the services."""

    account: PgAccount
    passwords: dict[str, str]
    secrets_dir: Path

    @property
    def host(self) -> str:
        return self.account.host

    @property
    def port(self) -> int:
        return self.account.port

    @property
    def container(self) -> str | None:
        """The server's container (``docker`` mode), for ``docker_host`` tests only."""
        return self.account.container

    async def connect(self, role: str | None = None, database: str = DB_NAME) -> asyncpg.Connection:
        """As ``role``; without one as the test account, which may act for every role here."""
        if role is None:
            return await self.account.connect(database)
        return await asyncpg.connect(
            host=self.host,
            port=self.port,
            user=role,
            password=self.passwords[role],
            database=database,
        )

    def env(self, user: str = API_ROLE) -> dict[str, str]:
        """Environment of a process pointed at this database as ``user`` (the API's role)."""
        return {
            "PATH": os.environ.get("PATH", ""),
            "APP_ENV": "test",
            "DB_HOST": self.host,
            "DB_PORT": str(self.port),
            "DB_NAME": DB_NAME,
            "DB_USER": user,
            "SECRETS_DIR": str(self.secrets_dir),
        }


async def _run(*args: str, env: dict[str, str] | None = None) -> str:
    process = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
        cwd=ROOT,
    )
    out, err = await process.communicate()
    if process.returncode != 0:
        raise RuntimeError(f"{args[0]} {args[1]} failed: {err.decode(errors='replace')[-2000:]}")
    return out.decode()


async def _drop(account: PgAccount) -> None:
    connection = await account.connect()
    try:
        await drop_database(connection, DB_NAME)
        for role in ROLES:
            await drop_role(connection, role)
    finally:
        await connection.close()


async def create(account: PgAccount, secrets_dir: Path) -> PgServer:
    """Roles, database and default privileges as in the init script (spec §2.2, §8.1)."""
    server = PgServer(
        account=account,
        passwords={MIGRATOR_ROLE: _secret(), API_ROLE: _secret(), WORKER_ROLE: _secret()},
        secrets_dir=secrets_dir,
    )
    p = server.passwords
    await _drop(account)  # whatever an interrupted run left
    conn = await account.connect()
    try:
        await create_login_role(conn, MIGRATOR_ROLE, p[MIGRATOR_ROLE])
        for role in (API_ROLE, WORKER_ROLE):
            await create_login_role(conn, role, p[role], ROLE_SETTINGS[role])
        await create_login_role(conn, SLOW_API_ROLE, p[API_ROLE], ROLE_SETTINGS[SLOW_API_ROLE])
        await conn.execute(f"CREATE DATABASE {DB_NAME}")
        await conn.execute(f"REVOKE ALL ON DATABASE {DB_NAME} FROM PUBLIC")
        await conn.execute(f"GRANT CONNECT ON DATABASE {DB_NAME} TO {', '.join(ROLES)}")
    finally:
        await conn.close()
    conn = await server.connect()
    try:
        await conn.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
        await conn.execute(f"GRANT USAGE, CREATE ON SCHEMA public TO {MIGRATOR_ROLE}")
        await conn.execute(
            f"GRANT USAGE ON SCHEMA public TO {API_ROLE}, {WORKER_ROLE}, {SLOW_API_ROLE}"
        )
        defaults = f"ALTER DEFAULT PRIVILEGES FOR ROLE {MIGRATOR_ROLE} IN SCHEMA public"
        await conn.execute(f"{defaults} GRANT SELECT, INSERT ON TABLES TO {API_ROLE}")
        await conn.execute(f"{defaults} GRANT SELECT, INSERT ON TABLES TO {SLOW_API_ROLE}")
        await conn.execute(f"{defaults} GRANT SELECT, INSERT, UPDATE ON TABLES TO {WORKER_ROLE}")
    finally:
        await conn.close()
    return server


async def drop(server: PgServer) -> None:
    await _drop(server.account)


def write_secrets(server: PgServer, api_key: str) -> None:
    files = {
        "api_key": api_key,
        "db_api_password": server.passwords[API_ROLE],
        "db_worker_password": server.passwords[WORKER_ROLE],
        "db_migrator_password": server.passwords[MIGRATOR_ROLE],
    }
    for name, value in files.items():
        path = server.secrets_dir / name
        path.write_text(value, encoding="utf-8")
        path.chmod(0o600)


async def alembic(server: PgServer, *args: str) -> str:
    """Run the real ``alembic`` CLI as the schema owner, like the ``migrate`` service."""
    return await _run(
        sys.executable,
        "-m",
        "alembic",
        "-c",
        str(ROOT / "migrations" / "alembic.ini"),
        *args,
        env=server.env(MIGRATOR_ROLE),
    )
