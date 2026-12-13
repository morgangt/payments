"""A throwaway PostgreSQL 17 for the integration suite.

Each test session starts its own container with a random name, a random loopback port and
random passwords, prepares the roles the way the init script of spec §8.1 does, applies the
migrations with ``alembic upgrade head`` as the schema owner and removes the container at the
end. Nothing is shared with a developer's compose stack.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import asyncpg  # type: ignore[import-untyped]

ROOT: Final = Path(__file__).resolve().parents[2]
IMAGE: Final = "postgres:17"
DB_NAME: Final = "payments"
HOST: Final = "127.0.0.1"
START_DEADLINE_SECONDS: Final = 60.0

API_ROLE: Final = "payments_api"
WORKER_ROLE: Final = "payments_worker"
MIGRATOR_ROLE: Final = "migrator"
# Same privileges as the API role, statement_timeout far below lock_timeout: lets a test
# observe a statement timeout without waiting seconds.
SLOW_API_ROLE: Final = "payments_api_slow"
SLOW_STATEMENT_TIMEOUT_MS: Final = 300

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
    container: str
    port: int
    admin_password: str
    passwords: dict[str, str]
    secrets_dir: Path

    async def connect(self, role: str = "postgres", database: str = DB_NAME) -> asyncpg.Connection:
        password = self.admin_password if role == "postgres" else self.passwords[role]
        return await asyncpg.connect(
            host=HOST, port=self.port, user=role, password=password, database=database
        )

    def env(self) -> dict[str, str]:
        """Environment of a service process pointed at this database."""
        return {
            "PATH": os.environ.get("PATH", ""),
            "APP_ENV": "test",
            "DB_HOST": HOST,
            "DB_PORT": str(self.port),
            "DB_NAME": DB_NAME,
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


async def remove(container: str) -> None:
    process = await asyncio.create_subprocess_exec(
        "docker",
        "rm",
        "-f",
        "-v",
        container,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    await process.wait()


async def docker(*args: str) -> str:
    return await _run("docker", *args)


async def start(secrets_dir: Path) -> PgServer:
    """Start the container and return once it accepts connections. Caller removes it."""
    container = f"payments-it-{secrets.token_hex(6)}"
    admin_password = _secret()
    await docker(
        "run",
        "-d",
        "--rm",
        "--name",
        container,
        "-e",
        f"POSTGRES_PASSWORD={admin_password}",
        "-p",
        f"{HOST}::5432",
        "--tmpfs",
        "/var/lib/postgresql/data",
        IMAGE,
        "-c",
        "fsync=off",
        "-c",
        "max_connections=200",
    )
    try:
        mapping = (await docker("port", container, "5432/tcp")).splitlines()[0]
        port = int(mapping.rsplit(":", 1)[1])
        server = PgServer(
            container=container,
            port=port,
            admin_password=admin_password,
            passwords={MIGRATOR_ROLE: _secret(), API_ROLE: _secret(), WORKER_ROLE: _secret()},
            secrets_dir=secrets_dir,
        )
        await _wait_ready(server)
    except BaseException:
        await remove(container)
        raise
    return server


async def _wait_ready(server: PgServer) -> None:
    deadline = time.monotonic() + START_DEADLINE_SECONDS
    while True:
        try:
            conn = await server.connect(database="postgres")
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            if time.monotonic() > deadline:
                raise RuntimeError(f"PostgreSQL did not start: {type(exc).__name__}") from None
            await asyncio.sleep(0.2)
            continue
        await conn.close()
        return


async def bootstrap(server: PgServer) -> None:
    """Roles, database and default privileges as in the init script (spec §2.2, §8.1)."""
    p = server.passwords
    conn = await server.connect(database="postgres")
    try:
        await conn.execute(f"CREATE ROLE {MIGRATOR_ROLE} LOGIN PASSWORD '{p[MIGRATOR_ROLE]}'")
        await conn.execute(f"CREATE ROLE {API_ROLE} LOGIN PASSWORD '{p[API_ROLE]}'")
        await conn.execute(f"CREATE ROLE {WORKER_ROLE} LOGIN PASSWORD '{p[WORKER_ROLE]}'")
        await conn.execute(f"CREATE ROLE {SLOW_API_ROLE} LOGIN PASSWORD '{p[API_ROLE]}'")
        for role, settings in ROLE_SETTINGS.items():
            for name, value in settings.items():
                await conn.execute(f"ALTER ROLE {role} SET {name} = '{value}'")
        await conn.execute(f"CREATE DATABASE {DB_NAME}")
        await conn.execute(f"REVOKE ALL ON DATABASE {DB_NAME} FROM PUBLIC")
        await conn.execute(
            f"GRANT CONNECT ON DATABASE {DB_NAME} "
            f"TO {MIGRATOR_ROLE}, {API_ROLE}, {WORKER_ROLE}, {SLOW_API_ROLE}"
        )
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
    """Run the real ``alembic`` CLI as the migrator role, like the ``migrate`` service."""
    return await _run(
        sys.executable,
        "-m",
        "alembic",
        "-c",
        str(ROOT / "migrations" / "alembic.ini"),
        *args,
        env=server.env(),
    )
