"""The ``migrate`` service's command on an empty database: what its log says (spec §7.3, §8.1)."""

from __future__ import annotations

import asyncio
import json
import secrets
import sys
from collections.abc import AsyncIterator

import pytest

from payments.db.models import SCHEMA_REVISION
from tests.integration import pg

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]


@pytest.fixture
async def empty_database(pg_server: pg.PgServer) -> AsyncIterator[str]:
    """A new database in the session server, prepared like ``payments`` but without tables."""
    name = f"payments_migrate_{secrets.token_hex(4)}"
    admin = await pg_server.connect(database="postgres")
    try:
        await admin.execute(f"CREATE DATABASE {name}")
        await admin.execute(f"GRANT CONNECT ON DATABASE {name} TO {pg.MIGRATOR_ROLE}")
    finally:
        await admin.close()
    schema = await pg_server.connect(database=name)
    try:
        await schema.execute(f"GRANT USAGE, CREATE ON SCHEMA public TO {pg.MIGRATOR_ROLE}")
    finally:
        await schema.close()
    try:
        yield name
    finally:
        admin = await pg_server.connect(database="postgres")
        try:
            await admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
        finally:
            await admin.close()


async def upgrade(server: pg.PgServer, database: str) -> str:
    """``alembic upgrade head`` exactly as the service runs it; returns stdout."""
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "alembic",
        "-c",
        str(pg.ROOT / "migrations" / "alembic.ini"),
        "upgrade",
        "head",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env={**server.env(pg.MIGRATOR_ROLE), "DB_NAME": database},
        cwd=pg.ROOT,
    )
    out, err = await process.communicate()
    assert (process.returncode, err) == (0, b"")
    return out.decode()


async def test_each_applied_revision_is_one_json_line(
    pg_server: pg.PgServer, empty_database: str
) -> None:
    first = await upgrade(pg_server, empty_database)
    again = await upgrade(pg_server, empty_database)

    entries = [json.loads(line) for line in first.splitlines()]
    # Alembic's own lines are held back: only the revision, by its id.
    assert [(e["service"], e["action"], e["revision"]) for e in entries] == [
        ("migrate", "migration.applied", SCHEMA_REVISION)
    ]
    assert again == ""
