"""Downgrade and upgrade on a throwaway database (spec §4, §8.1, Appendix D; test plan DB-02).

The migrations run through the real ``alembic`` CLI and ``migrations/env.py``, as the
``migrate`` service runs them: the schema owner role, the password from its secret file
(:mod:`payments.db.migrate`). The database is a fresh one of the session server with roles of
its own, so dropping the tables never touches the database the other tests use.

The comparison is a snapshot of the system catalog, not of the migration source: tables,
columns with types, defaults and nullability, every constraint as PostgreSQL prints it back,
every index definition, owners and table privileges, plus anything the migration must not
create (sequences, views, functions, triggers). After ``downgrade base`` only the empty
``alembic_version`` is left; after ``upgrade head`` the snapshot equals the original.
"""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import asyncpg
import pytest

from payments.db.models import SCHEMA_REVISION
from tests.integration import pg
from tests.integration.outbox_pg import OutboxDatabase
from tests.integration.worker_pg import worker_database

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]

ROOT = Path(__file__).resolve().parents[2]
APPLICATION_TABLES = ("outbox", "payments")
CLI_SECONDS = 60.0

type Snapshot = dict[str, list[tuple[Any, ...]]]

# Every query is restricted to the ``public`` schema and sorted, so equal schemas give equal
# snapshots whatever the OIDs and the creation order.
_CATALOG: dict[str, str] = {
    "relations": """
        SELECT c.relname, c.relkind::text, pg_get_userbyid(c.relowner), c.relpersistence::text,
            c.relrowsecurity
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public'
        ORDER BY 1
    """,
    "columns": """
        SELECT c.relname, a.attnum, a.attname, format_type(a.atttypid, a.atttypmod),
            a.attnotnull, pg_get_expr(d.adbin, d.adrelid), a.attidentity::text,
            a.attgenerated::text, coll.collname
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
        LEFT JOIN pg_collation coll ON coll.oid = a.attcollation AND a.attcollation <> 0
        WHERE n.nspname = 'public' AND c.relkind = 'r' AND a.attnum > 0
            AND NOT a.attisdropped
        ORDER BY 1, 2
    """,
    "constraints": """
        SELECT c.relname, con.conname, con.contype::text, pg_get_constraintdef(con.oid),
            con.condeferrable, con.convalidated
        FROM pg_constraint con
        JOIN pg_class c ON c.oid = con.conrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public'
        ORDER BY 1, 2
    """,
    "indexes": """
        SELECT tablename, indexname, indexdef FROM pg_indexes
        WHERE schemaname = 'public'
        ORDER BY 1, 2
    """,
    "privileges": """
        SELECT c.relname, pg_get_userbyid(acl.grantee), acl.privilege_type, acl.is_grantable
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace,
            aclexplode(c.relacl) AS acl
        WHERE n.nspname = 'public'
        ORDER BY 1, 2, 3
    """,
    "functions": """
        SELECT p.proname, pg_get_function_identity_arguments(p.oid)
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = 'public'
        ORDER BY 1, 2
    """,
    "triggers": """
        SELECT c.relname, t.tgname
        FROM pg_trigger t
        JOIN pg_class c ON c.oid = t.tgrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND NOT t.tgisinternal
        ORDER BY 1, 2
    """,
}
# Role names differ between databases (each throwaway database has its own); the structure
# must not.
_STRUCTURE = ("relations", "columns", "constraints", "indexes", "functions", "triggers")


async def snapshot(connection: asyncpg.Connection) -> Snapshot:
    return {
        name: [tuple(row) for row in await connection.fetch(query)]
        for name, query in _CATALOG.items()
    }


def structure(shot: Snapshot) -> Snapshot:
    """The snapshot without owners and grantees, to compare databases with different roles."""
    result = {name: shot[name] for name in _STRUCTURE}
    result["relations"] = [(name, kind, *rest) for name, kind, _owner, *rest in shot["relations"]]
    return result


async def alembic(database: OutboxDatabase, secrets_dir: Path, *args: str) -> str:
    """The real CLI, configured like the ``migrate`` service, pointed at ``database``."""
    env = {
        "PATH": os.environ.get("PATH", ""),
        "APP_ENV": "test",
        "DB_HOST": database.server.host,
        "DB_PORT": str(database.server.port),
        "DB_NAME": database.name,
        "DB_USER": database.migrator,
        "SECRETS_DIR": str(secrets_dir),
    }
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "alembic",
        "-c",
        str(ROOT / "migrations" / "alembic.ini"),
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
        cwd=ROOT,
    )
    out, err = await asyncio.wait_for(process.communicate(), CLI_SECONDS)
    assert process.returncode == 0, err.decode(errors="replace")[-2000:]
    output = out.decode() + err.decode()
    assert database.migrator_password.get_secret_value() not in output
    return output


@pytest.fixture
async def throwaway(pg_server: pg.PgServer) -> AsyncIterator[OutboxDatabase]:
    """A fresh database at ``head`` with its own schema owner and worker role; dropped after."""
    async with worker_database(pg_server) as database:
        yield database


@pytest.fixture
def migrator_secrets(throwaway: OutboxDatabase, tmp_path: Path) -> Path:
    path = tmp_path / "secrets"
    path.mkdir(mode=0o700)
    secret = path / "db_migrator_password"
    secret.write_text(throwaway.migrator_password.get_secret_value(), encoding="utf-8")
    secret.chmod(0o600)
    return path


@pytest.mark.case("DB-02")
async def test_downgrade_then_upgrade_reproduces_the_schema(
    throwaway: OutboxDatabase, migrator_secrets: Path, admin: Any
) -> None:
    connection = await throwaway.admin()
    try:
        original = await snapshot(connection)
        tables = sorted(row[0] for row in original["relations"] if row[1] == "r")
        assert tables == ["alembic_version", *APPLICATION_TABLES]
        assert original["functions"] == original["triggers"] == []
        assert {row[1] for row in original["relations"]} == {"r", "i"}  # no sequences, views
        assert f"{SCHEMA_REVISION} (head)" in await alembic(throwaway, migrator_secrets, "current")

        for _ in range(2):  # the round trip is repeatable, not just possible once
            await alembic(throwaway, migrator_secrets, "downgrade", "base")
            emptied = await snapshot(connection)
            assert [row[0] for row in emptied["relations"]] == [
                "alembic_version",
                "alembic_version_pkc",
            ]
            assert [row[1] for row in emptied["constraints"]] == ["alembic_version_pkc"]
            assert await connection.fetchval("SELECT count(*) FROM alembic_version") == 0
            assert SCHEMA_REVISION not in await alembic(throwaway, migrator_secrets, "current")

            await alembic(throwaway, migrator_secrets, "upgrade", "head")
            assert await snapshot(connection) == original
            assert await connection.fetch("SELECT version_num FROM alembic_version") == [
                (SCHEMA_REVISION,)
            ]
    finally:
        await connection.close()

    # The same structure as the session database, migrated once from scratch by the CLI.
    assert structure(original) == structure(await snapshot(admin))
