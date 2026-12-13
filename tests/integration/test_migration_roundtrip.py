"""Downgrade and upgrade on a throwaway database (spec §4, §8.1, Appendix D; test plan DB-02).

The migrations run through the real ``alembic`` CLI and ``migrations/env.py``, as the
``migrate`` service runs them: the schema owner role, the password from its secret file
(:mod:`payments.db.migrate`). The database is a fresh one of the session server with roles of
its own, so dropping the tables never touches the database the other tests use.

The comparison is a snapshot of the system catalog, not of the migration source: tables
with their storage options and row security, columns with types, defaults and nullability,
every constraint as PostgreSQL prints it back, every index definition, owners, table and
column privileges, comments, row security policies and the types of ``public``, plus anything
the migration must not create (sequences, views, functions, triggers). After
``downgrade base`` only the empty ``alembic_version`` is left; after ``upgrade head`` the
snapshot equals the original.

The session database has other role names, so it is compared with every role replaced by
the part it plays (:func:`portable`): owner, worker, API.
"""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import AsyncIterator, Mapping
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
PUBLIC = "PUBLIC"

type Snapshot = dict[str, list[tuple[Any, ...]]]

# Every query is restricted to the ``public`` schema and sorted, so equal schemas give equal
# snapshots whatever the OIDs and the creation order.
_CATALOG: dict[str, str] = {
    "relations": """
        SELECT c.relname, c.relkind::text, pg_get_userbyid(c.relowner), c.relpersistence::text,
            c.relrowsecurity, c.relforcerowsecurity, c.reloptions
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
        SELECT c.relname, pg_get_userbyid(acl.grantor), coalesce(g.rolname, 'PUBLIC'),
            acl.privilege_type, acl.is_grantable
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace,
            aclexplode(c.relacl) AS acl LEFT JOIN pg_roles g ON g.oid = acl.grantee
        WHERE n.nspname = 'public'
        ORDER BY 1, 3, 4, 2
    """,
    "column_privileges": """
        SELECT c.relname, a.attname, pg_get_userbyid(acl.grantor),
            coalesce(g.rolname, 'PUBLIC'), acl.privilege_type, acl.is_grantable
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace,
            aclexplode(a.attacl) AS acl LEFT JOIN pg_roles g ON g.oid = acl.grantee
        WHERE n.nspname = 'public' AND NOT a.attisdropped
        ORDER BY 1, 2, 4, 5, 3
    """,
    "policies": """
        SELECT c.relname, p.polname, p.polcmd::text, p.polpermissive,
            pg_get_expr(p.polqual, p.polrelid), pg_get_expr(p.polwithcheck, p.polrelid),
            ARRAY(SELECT coalesce(g.rolname, 'PUBLIC') FROM unnest(p.polroles) AS r
                LEFT JOIN pg_roles g ON g.oid = r ORDER BY 1)
        FROM pg_policy p
        JOIN pg_class c ON c.oid = p.polrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public'
        ORDER BY 1, 2
    """,
    "comments": """
        SELECT o.type, o.identity, d.description
        FROM pg_description d, pg_identify_object(d.classoid, d.objoid, d.objsubid) AS o
        WHERE o.schema = 'public'
        ORDER BY 1, 2
    """,
    "types": """
        SELECT t.typname, t.typtype::text, pg_get_userbyid(t.typowner),
            format_type(t.typbasetype, t.typtypmod), t.typnotnull,
            ARRAY(SELECT e.enumlabel::text FROM pg_enum e WHERE e.enumtypid = t.oid
                ORDER BY e.enumsortorder)
        FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
        WHERE n.nspname = 'public'
        ORDER BY 1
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
# Where the role names are in each row: a name, or a list of them (the roles of a policy).
# PUBLIC (OID 0) has no row in ``pg_roles``; the queries name it ``PUBLIC``.
_ROLE_COLUMNS: dict[str, tuple[int, ...]] = {
    "relations": (2,),
    "privileges": (1, 2),
    "column_privileges": (2, 3),
    "policies": (6,),
    "types": (2,),
}


async def snapshot(connection: asyncpg.Connection) -> Snapshot:
    return {
        name: [tuple(row) for row in await connection.fetch(query)]
        for name, query in _CATALOG.items()
    }


def portable(shot: Snapshot, roles: Mapping[str, str]) -> Snapshot:
    """The snapshot with every role named by the part it plays, to compare databases whose
    roles have other names; a role missing from ``roles`` is a ``KeyError``, never skipped.
    """
    parts = {**roles, PUBLIC: PUBLIC}

    def part(role: str, section: str) -> str:
        if role not in parts:
            raise KeyError(f"unknown role {role} in {section}")
        return parts[role]

    result: Snapshot = {}
    for section, rows in shot.items():
        mapped = []
        for row in rows:
            values = list(row)
            for i in _ROLE_COLUMNS.get(section, ()):
                value = values[i]
                values[i] = (
                    sorted(part(role, section) for role in value)
                    if isinstance(value, list)
                    else part(value, section)
                )
            mapped.append(tuple(values))
        result[section] = sorted(mapped, key=repr)  # the order by role name no longer holds
    return result


# The parts of the two databases' roles. The session database has two API roles (§2.2 and
# the slow one of the timeout tests); the throwaway database has none.
THROWAWAY_PARTS = ("owner", "worker")
SESSION_PARTS: Mapping[str, str] = {
    pg.MIGRATOR_ROLE: "owner",
    pg.WORKER_ROLE: "worker",
    pg.API_ROLE: "api",
    pg.SLOW_API_ROLE: "api_slow",
}
API_PARTS = frozenset({"api", "api_slow"})
# Granted to the worker by the session harness's default privileges and revoked after the
# migration by the throwaway one (``outbox_pg``): the harnesses differ, not the migration.
HARNESS_GRANTS = frozenset(
    ("alembic_version", "owner", "worker", privilege, False) for privilege in ("INSERT", "UPDATE")
)


def throwaway_parts(database: OutboxDatabase) -> dict[str, str]:
    return dict(zip((database.migrator, database.worker), THROWAWAY_PARTS, strict=True))


def without_harness_grants(session: Snapshot) -> Snapshot:
    """The session snapshot without what only its harness grants: the API roles' grants
    and the worker's INSERT and UPDATE on ``alembic_version``. Nothing else is dropped: the
    worker's SELECT there and any grant to PUBLIC are compared.
    """
    privileges = session["privileges"]
    assert set(privileges) >= HARNESS_GRANTS, "the session harness no longer grants these"
    kept = [row for row in privileges if row[2] not in API_PARTS and row not in HARNESS_GRANTS]
    return {**session, "privileges": kept}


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

    # The same schema as the session database, migrated once from scratch by the CLI, with
    # the same grants for the same parts, except what only the session harness grants.
    ours = portable(original, throwaway_parts(throwaway))
    session = portable(await snapshot(admin), SESSION_PARTS)
    api_grants = {row for row in session["privileges"] if row[2] in API_PARTS}
    assert api_grants == {
        (table, "owner", api, privilege, False)
        for table in ("alembic_version", *APPLICATION_TABLES)
        for api in API_PARTS
        for privilege in ("INSERT", "SELECT")
    }
    assert ours == without_harness_grants(session)
    assert {row[2] for row in ours["privileges"]} == {"owner", "worker"}
    assert ("alembic_version", "owner", "worker", "SELECT", False) in ours["privileges"]


def test_an_unknown_role_is_named_with_its_section() -> None:
    shot: Snapshot = {"privileges": [("payments", "owner", "intruder", "SELECT", False)]}
    with pytest.raises(KeyError, match="unknown role intruder in privileges"):
        portable(shot, {"owner": "owner"})


# Changes the migration could make, run as the schema owner; ``{worker}`` is the worker role.
# Each must show up in its part of the snapshot and nowhere else, and still separate the
# database from the session one after :func:`without_harness_grants`.
_CHANGES = {
    "comment": ("comments", "COMMENT ON COLUMN payments.amount IS 'minor units'"),
    "storage-option": ("relations", "ALTER TABLE outbox SET (fillfactor = 70)"),
    "forced-row-security": ("relations", "ALTER TABLE payments FORCE ROW LEVEL SECURITY"),
    "table-grant": ("privileges", "GRANT DELETE ON outbox TO {worker}"),
    "alembic-version-to-public": ("privileges", "GRANT SELECT ON alembic_version TO PUBLIC"),
    "alembic-version-to-worker": ("privileges", "GRANT DELETE ON alembic_version TO {worker}"),
    "column-grant": ("column_privileges", "GRANT UPDATE (description) ON payments TO PUBLIC"),
    "policy": ("policies", "CREATE POLICY own_rows ON payments USING (true)"),
    "type": ("types", "CREATE TYPE public.mood AS ENUM ('calm')"),
}


@pytest.mark.case("DB-02")
@pytest.mark.parametrize(("section", "ddl"), _CHANGES.values(), ids=list(_CHANGES))
async def test_snapshot_sees_a_change_the_migration_could_make(
    throwaway: OutboxDatabase, admin: Any, section: str, ddl: str
) -> None:
    connection = await throwaway.admin()
    try:
        original = await snapshot(connection)
        tx = connection.transaction()
        await tx.start()
        try:
            await connection.execute(f'SET LOCAL ROLE "{throwaway.migrator}"')
            await connection.execute(ddl.format(worker=f'"{throwaway.worker}"'))
            changed = await snapshot(connection)
        finally:
            await tx.rollback()
        assert await snapshot(connection) == original
    finally:
        await connection.close()

    assert [name for name in original if changed[name] != original[name]] == [section]
    ours = portable(changed, throwaway_parts(throwaway))
    session = without_harness_grants(portable(await snapshot(admin), SESSION_PARTS))
    assert [name for name in ours if ours[name] != session[name]] == [section]
