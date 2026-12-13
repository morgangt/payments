"""The read-only diagnostics role as the init scripts really create it (spec §7.3, §8.1, §8.2).

``tools/init-db.sh`` and ``tools/init-db.sql`` run unchanged, the way compose.yaml runs them:
a throwaway PostgreSQL container from the compose image, as uid 10001, with the scripts in
``/docker-entrypoint-initdb.d`` and ``/etc/postgresql``, random secrets in ``/run/secrets`` and
``DB_DIAG_ROLE=true``; then migration 0001 as the schema owner. Every role of that cluster,
``payments_diag`` included, lives and dies with the container: nothing is shared with the
session's database or a developer's stack.

The files go into the container as one tar archive with their owner and mode set in it (no
bind mount): the secrets never touch the host's disk outside the test's temporary directory.

``ALTER DEFAULT PRIVILEGES`` cannot grant columns, and the tables do not exist yet when the
init script runs, so the role gets whole tables. Instead of column grants, what it may read is
pinned here and in ``tools/stack_check.sh``: SELECT on ``payments`` and ``outbox`` and
nothing else in schema ``app``, so a table added by a later migration fails this test until
its exposure to diagnostics is decided.

What keeps the role from writing are its privileges, large objects included. Read-only
transactions and the timeouts are only defaults: a session may change them, and PostgreSQL lets
a role ``ALTER ROLE ... SET`` its own. So the role settings are pinned from the administrator's
side (as in ``tools/stack_check.sh``), and a role that changed its own shows up there.
"""

from __future__ import annotations

import asyncio
import io
import os
import secrets
import shutil
import subprocess
import tarfile
import time
import uuid
from collections.abc import AsyncIterator, Iterator, Mapping
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import asyncpg
import pytest
from alembic import command
from pydantic import SecretStr
from sqlalchemy.engine import URL, Connection
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from payments.settings import DiagSettings
from payments.tools import diag
from tests.integration.services import PG_IMAGE
from tests.migration_support import ROOT, alembic_config

# Starts a cluster of its own from the init scripts: Docker on the host, never in qa (§8.3).
pytestmark = [pytest.mark.integration, pytest.mark.docker_host, pytest.mark.timeout(180)]

APP_UID: Final = 10001
DATABASE: Final = "payments"
ADMIN: Final = "payments_admin"
DIAG: Final = "payments_diag"
SECRET_NAMES: Final = (
    "db_admin_password",
    "db_migrator_password",
    "db_api_password",
    "db_worker_password",
    "db_diag_password",
)
READY_TIMEOUT_SECONDS: Final = 90.0
CONNECTION_LIMIT: Final = 3
PRIVILEGES: Final = ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER")
# The settings tools/init-db.sh gives each role, for every database ("*"); nothing else.
ROLE_SETTINGS: Final = {
    ("migrator", "*"): ["TimeZone=UTC", "search_path=app"],
    ("payments_api", "*"): [
        "TimeZone=UTC",
        "idle_in_transaction_session_timeout=15s",
        "lock_timeout=3s",
        "search_path=app",
        "statement_timeout=5s",
    ],
    ("payments_worker", "*"): [
        "TimeZone=UTC",
        "idle_in_transaction_session_timeout=15s",
        "lock_timeout=5s",
        "search_path=app",
        "statement_timeout=10s",
    ],
    (DIAG, "*"): [
        "TimeZone=UTC",
        "default_transaction_read_only=on",
        "idle_in_transaction_session_timeout=30s",
        "lock_timeout=5s",
        "search_path=app",
        "statement_timeout=5s",
    ],
}
CONNECTION_LIMITS: Final = {"migrator": -1, "payments_api": -1, "payments_worker": -1, DIAG: 3}
# Server-side large-object functions that create, open or change one.
LO_WRITERS: Final = (
    "lo_creat",
    "lo_create",
    "lo_from_bytea",
    "lo_import",
    "lo_open",
    "lo_put",
    "lowrite",
    "lo_truncate",
    "lo_truncate64",
    "lo_unlink",
)


@dataclass(frozen=True, slots=True)
class Cluster:
    host: str
    port: int
    passwords: Mapping[str, str]  # secret file name -> value
    secrets_dir: Path  # host copy of db_diag_password only, for DiagSettings

    async def connect(self, user: str, secret: str, database: str = DATABASE) -> asyncpg.Connection:
        return await asyncpg.connect(
            host=self.host,
            port=self.port,
            user=user,
            password=self.passwords[secret],
            database=database,
        )

    async def admin(self, database: str = DATABASE) -> asyncpg.Connection:
        return await self.connect(ADMIN, "db_admin_password", database)

    async def as_diag(self) -> asyncpg.Connection:
        return await self.connect(DIAG, "db_diag_password")


def _docker(*args: str, stdin: bytes | None = None) -> str:
    docker = shutil.which("docker")
    assert docker is not None, "this test needs Docker"
    result = subprocess.run(
        [docker, *args], input=stdin, check=True, capture_output=True, timeout=120
    )
    return result.stdout.decode().strip()


def _add(archive: tarfile.TarFile, name: str, data: bytes | None, mode: int, uid: int) -> None:
    info = tarfile.TarInfo(name)
    info.uid = info.gid = uid
    info.mode = mode
    info.mtime = int(time.time())
    if data is None:
        info.type = tarfile.DIRTYPE
        archive.addfile(info)
    else:
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))


def _files(passwords: Mapping[str, str]) -> bytes:
    """The mounts of the postgres service of compose.yaml, as a tar archive for ``docker cp``."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        _add(archive, "run/secrets", None, 0o700, APP_UID)
        for name, value in passwords.items():
            _add(archive, f"run/secrets/{name}", value.encode(), 0o600, APP_UID)
        script = (ROOT / "tools" / "init-db.sh").read_bytes()
        _add(archive, "docker-entrypoint-initdb.d/10-init-db.sh", script, 0o555, 0)
        _add(archive, "etc/postgresql", None, 0o755, 0)
        sql = (ROOT / "tools" / "init-db.sql").read_bytes()
        _add(archive, "etc/postgresql/init-db.sql", sql, 0o444, 0)
    return buffer.getvalue()


@contextmanager
def _container(passwords: Mapping[str, str]) -> Iterator[tuple[str, str, int]]:
    name = f"payments-it-initdb-{secrets.token_hex(6)}"
    tmpfs = f"rw,nosuid,nodev,uid={APP_UID},gid={APP_UID},mode=0700"
    _docker(
        "create",
        "--name",
        name,
        "--label",
        "payments.it=initdb",
        "--user",
        f"{APP_UID}:{APP_UID}",
        "--env",
        f"POSTGRES_USER={ADMIN}",
        "--env",
        "POSTGRES_PASSWORD_FILE=/run/secrets/db_admin_password",
        "--env",
        f"POSTGRES_DB={DATABASE}",
        "--env",
        "PGDATA=/var/lib/postgresql/data/pgdata",
        "--env",
        "POSTGRES_INITDB_ARGS=--auth-local=scram-sha-256 --auth-host=scram-sha-256",
        "--env",
        "DB_DIAG_ROLE=true",
        "--tmpfs",
        f"/var/lib/postgresql/data:{tmpfs}",
        "--tmpfs",
        f"/var/run/postgresql:{tmpfs}",
        "--publish",
        "127.0.0.1::5432",
        PG_IMAGE,
        "-c",
        "fsync=off",
    )
    try:
        _docker("cp", "--archive", "-", f"{name}:/", stdin=_files(passwords))
        _docker("start", name)
        host, _, port = _docker("port", name, "5432/tcp").splitlines()[0].rpartition(":")
        yield name, host, int(port)
    finally:
        _docker("rm", "--force", "--volumes", name)


async def _wait_ready(name: str, cluster: Cluster) -> None:
    """TCP answers only after the entrypoint's init run (its temporary server has no TCP)."""
    deadline = time.monotonic() + READY_TIMEOUT_SECONDS
    while True:
        try:
            connection = await cluster.admin()
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            running = _docker("inspect", "--format", "{{.State.Running}}", name)
            if running != "true" or time.monotonic() > deadline:
                logs = _docker("logs", "--tail", "30", name)
                raise AssertionError(
                    f"init did not finish ({type(exc).__name__}):\n{logs}"
                ) from None
            await asyncio.sleep(0.25)
            continue
        await connection.close()
        return


async def _migrate(cluster: Cluster) -> None:
    """``alembic upgrade head`` as the schema owner, whose search_path is ``app``."""
    url = URL.create(
        "postgresql+asyncpg",
        username="migrator",
        password=cluster.passwords["db_migrator_password"],
        host=cluster.host,
        port=cluster.port,
        database=DATABASE,
    )
    engine = create_async_engine(url, poolclass=NullPool)
    config = alembic_config()

    def upgrade(connection: Connection) -> None:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")

    try:
        async with engine.begin() as connection:
            await connection.run_sync(upgrade)
    finally:
        await engine.dispose()


@pytest.fixture(scope="module")
async def cluster(tmp_path_factory: pytest.TempPathFactory) -> AsyncIterator[Cluster]:
    passwords = {name: secrets.token_hex(32) for name in SECRET_NAMES}
    secrets_dir = tmp_path_factory.mktemp("diag-secrets")
    secrets_dir.chmod(0o700)
    path = secrets_dir / "db_diag_password"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="ascii") as file:
        file.write(passwords["db_diag_password"])
    with _container(passwords) as (name, host, port):
        cluster = Cluster(host, port, passwords, secrets_dir)
        await _wait_ready(name, cluster)
        await _migrate(cluster)
        yield cluster


@asynccontextmanager
async def _as_diag(cluster: Cluster) -> AsyncIterator[asyncpg.Connection]:
    connection = await cluster.as_diag()
    try:
        yield connection
    finally:
        await connection.close()


# --- the role and its session ----------------------------------------------------------------


async def test_the_role_logs_in_with_no_elevated_attribute_and_a_connection_limit(
    cluster: Cluster,
) -> None:
    admin = await cluster.admin()
    try:
        row = await admin.fetchrow(
            """
            SELECT rolcanlogin, rolsuper, rolinherit, rolcreatedb, rolcreaterole,
                   rolreplication, rolbypassrls, rolconnlimit
              FROM pg_roles WHERE rolname = $1
            """,
            DIAG,
        )
        member_of = await admin.fetchval(
            "SELECT count(*) FROM pg_auth_members WHERE member = $1::regrole", DIAG
        )
    finally:
        await admin.close()
    assert row is not None
    assert dict(row) == {
        "rolcanlogin": True,
        "rolsuper": False,
        "rolinherit": True,
        "rolcreatedb": False,
        "rolcreaterole": False,
        "rolreplication": False,
        "rolbypassrls": False,
        "rolconnlimit": CONNECTION_LIMIT,
    }
    assert member_of == 0  # nothing inherited from another role


async def test_the_session_is_read_only_and_bounded_by_default(cluster: Cluster) -> None:
    async with _as_diag(cluster) as connection:
        row = await connection.fetchrow(
            """
            SELECT current_setting('default_transaction_read_only') AS read_only,
                   current_setting('statement_timeout') AS statement_timeout,
                   current_setting('lock_timeout') AS lock_timeout,
                   current_setting('idle_in_transaction_session_timeout') AS idle,
                   current_setting('TimeZone') AS timezone,
                   current_setting('search_path') AS search_path
            """
        )
    assert row is not None
    assert dict(row) == {
        "read_only": "on",
        "statement_timeout": "5s",
        "lock_timeout": "5s",
        "idle": "30s",
        "timezone": "UTC",
        "search_path": "app",
    }


async def test_no_more_connections_than_the_limit(cluster: Cluster) -> None:
    held = [await cluster.as_diag() for _ in range(CONNECTION_LIMIT)]
    try:
        with pytest.raises(asyncpg.TooManyConnectionsError, match="too many connections for role"):
            await cluster.as_diag()
    finally:
        for connection in held:
            await connection.close()
    async with _as_diag(cluster) as connection:  # the slots are free again
        assert await connection.fetchval("SELECT 1") == 1


async def _role_settings(admin: asyncpg.Connection) -> dict[tuple[str, str], list[str]]:
    """Every row of pg_db_role_setting: (role or "*", database or "*") -> sorted settings."""
    rows = await admin.fetch(
        """
        SELECT coalesce(r.rolname, '*') AS role, coalesce(d.datname, '*') AS database, s.setconfig
          FROM pg_db_role_setting s
          LEFT JOIN pg_roles r ON r.oid = s.setrole
          LEFT JOIN pg_database d ON d.oid = s.setdatabase
        """
    )
    return {(row["role"], row["database"]): sorted(row["setconfig"]) for row in rows}


async def test_role_settings_are_exactly_the_defaults_of_the_init_script(
    cluster: Cluster,
) -> None:
    """No per-database override, no database-wide setting, nothing changed or added."""
    admin = await cluster.admin()
    try:
        settings = await _role_settings(admin)
        limits = await admin.fetch(
            "SELECT rolname, rolconnlimit FROM pg_roles WHERE rolname = ANY($1::text[])",
            list(CONNECTION_LIMITS),
        )
    finally:
        await admin.close()
    assert settings == ROLE_SETTINGS
    assert dict(tuple(row) for row in limits) == CONNECTION_LIMITS


@pytest.mark.parametrize(
    ("statement", "changed", "restore"),
    [
        (
            "ALTER ROLE payments_diag SET statement_timeout = 0",
            (DIAG, "*"),
            "ALTER ROLE payments_diag SET statement_timeout = '5s'",
        ),
        (
            "ALTER ROLE payments_diag IN DATABASE payments SET default_transaction_read_only = off",
            (DIAG, DATABASE),
            "ALTER ROLE payments_diag IN DATABASE payments RESET ALL",
        ),
    ],
    ids=["own-default", "per-database-override"],
)
async def test_a_role_that_changes_its_own_defaults_is_caught(
    cluster: Cluster, statement: str, changed: tuple[str, str], restore: str
) -> None:
    """PostgreSQL lets any role ALTER ROLE ... SET on itself; the pinned settings notice it."""
    async with _as_diag(cluster) as connection:
        await connection.execute("BEGIN READ WRITE")
        await connection.execute(statement)
        await connection.execute("COMMIT")
    admin = await cluster.admin()
    try:
        tampered = await _role_settings(admin)
    finally:
        await admin.execute(restore)
        restored = await _role_settings(admin)
        await admin.close()
    assert tampered != ROLE_SETTINGS
    assert tampered[changed] != ROLE_SETTINGS.get(changed)
    assert restored == ROLE_SETTINGS


# --- privileges ---------------------------------------------------------------------------


@pytest.mark.case("DB-07")
async def test_select_on_payments_and_outbox_is_all_it_holds_in_schema_app(
    cluster: Cluster,
) -> None:
    admin = await cluster.admin()
    try:
        relations = await admin.fetch(
            """
            SELECT c.relname, c.relkind::text, p.privilege
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
             CROSS JOIN unnest($2::text[]) AS p(privilege)
             WHERE n.nspname = 'app' AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
               AND has_table_privilege($1, c.oid, p.privilege)
             ORDER BY 1, 3
            """,
            DIAG,
            list(PRIVILEGES),
        )
        columns = await admin.fetchval(
            """
            SELECT count(*)
              FROM pg_attribute a
              JOIN pg_class c ON c.oid = a.attrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace,
                   aclexplode(a.attacl) x
             WHERE n.nspname = 'app' AND x.grantee = $1::regrole
            """,
            DIAG,
        )
        sequences = await admin.fetchval(
            """
            SELECT count(*)
              FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'app' AND c.relkind = 'S'
               AND (has_sequence_privilege($1, c.oid, 'USAGE')
                    OR has_sequence_privilege($1, c.oid, 'SELECT')
                    OR has_sequence_privilege($1, c.oid, 'UPDATE'))
            """,
            DIAG,
        )
        tables = await admin.fetchval(
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'app' AND tablename <> $1",
            "alembic_version",
        )
    finally:
        await admin.close()
    # Every relation of the schema, so a table of a later migration shows up here.
    assert [tuple(row) for row in relations] == [
        ("outbox", "r", "SELECT"),
        ("payments", "r", "SELECT"),
    ]
    assert tables == 2
    assert (columns, sequences) == (0, 0)


@pytest.mark.case("DB-07")
async def test_no_create_or_temp_on_the_database_and_no_create_on_any_schema(
    cluster: Cluster,
) -> None:
    admin = await cluster.admin()
    try:
        row = await admin.fetchrow(
            """
            SELECT has_database_privilege($1, 'payments', 'CONNECT') AS connect,
                   has_database_privilege($1, 'payments', 'CREATE') AS create_schema,
                   has_database_privilege($1, 'payments', 'TEMP') AS temp,
                   has_schema_privilege($1, 'app', 'USAGE') AS app_usage,
                   has_schema_privilege($1, 'app', 'CREATE') AS app_create,
                   has_schema_privilege($1, 'public', 'USAGE') AS public_usage,
                   has_schema_privilege($1, 'public', 'CREATE') AS public_create,
                   has_database_privilege($1, 'postgres', 'CONNECT') AS maintenance,
                   has_database_privilege($1, 'template1', 'CONNECT') AS template
            """,
            DIAG,
        )
    finally:
        await admin.close()
    assert row is not None
    assert dict(row) == {
        "connect": True,
        "create_schema": False,
        "temp": False,
        "app_usage": True,
        "app_create": False,
        "public_usage": False,
        "public_create": False,
        "maintenance": False,
        "template": False,
    }


async def _large_object_writers(admin: asyncpg.Connection) -> list[tuple[str, str]]:
    """(role, function) for every role but a superuser that may run a large-object writer."""
    rows = await admin.fetch(
        """
        SELECT r.rolname, p.oid::regprocedure::text
          FROM pg_roles r CROSS JOIN pg_proc p
         WHERE NOT r.rolsuper AND r.rolname !~ '^pg_' AND p.proname = ANY($1::text[])
           AND has_function_privilege(r.oid, p.oid, 'EXECUTE')
         ORDER BY 1, 2
        """,
        list(LO_WRITERS),
    )
    return [tuple(row) for row in rows]


@pytest.mark.case("DB-07")
async def test_no_role_may_create_or_write_large_objects_in_any_database(
    cluster: Cluster,
) -> None:
    """Also in template1 and so in a database created later (the integration tests' ones)."""
    admin = await cluster.admin()
    try:
        assert (
            await admin.fetchval(
                "SELECT count(*) FROM pg_proc WHERE proname = ANY($1::text[])", list(LO_WRITERS)
            )
            == len(LO_WRITERS) + 1
        )  # lo_import has two signatures
        await admin.execute("CREATE DATABASE lo_check")
        found: dict[str, list[tuple[str, str]]] = {}
        for database in (DATABASE, "postgres", "template1", "lo_check"):
            connection = await cluster.admin(database)
            try:
                found[database] = await _large_object_writers(connection)
            finally:
                await connection.close()
    finally:
        await admin.execute("DROP DATABASE IF EXISTS lo_check")
        await admin.close()
    assert found == {database: [] for database in found}


@pytest.mark.case("DB-07")
async def test_it_reads_the_tables_and_nothing_else(cluster: Cluster) -> None:
    async with _as_diag(cluster) as connection:
        assert await connection.fetchval("SELECT count(*) FROM payments") == 0
        assert await connection.fetchval("SELECT count(*) FROM outbox") == 0
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await connection.fetchval("SELECT version_num FROM alembic_version")


@pytest.mark.case("DB-07")
@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE payments SET updated_at = now()",
        "DELETE FROM outbox",
        "TRUNCATE outbox",
        "INSERT INTO alembic_version VALUES ('x')",
        "CREATE TEMP TABLE diag_scratch (i int)",
        "CREATE TABLE app.diag_scratch (i int)",
        "CREATE TABLE public.diag_scratch (i int)",
        "CREATE SCHEMA diag_scratch",
        "ALTER TABLE payments ADD COLUMN diag_scratch int",
        "SELECT lo_create(0)",
        "SELECT lo_creat(-1)",
        "SELECT lo_from_bytea(0, 'diag')",
    ],
)
async def test_it_cannot_write_even_in_a_read_write_transaction(
    cluster: Cluster, statement: str
) -> None:
    # EXECUTE is checked before a function runs; any other statement meets the session default.
    first: type[asyncpg.PostgresError] = (
        asyncpg.InsufficientPrivilegeError
        if statement.startswith("SELECT lo_")
        else asyncpg.ReadOnlySQLTransactionError
    )
    async with _as_diag(cluster) as connection:
        with pytest.raises(first):
            await connection.execute(statement)
        await connection.execute("BEGIN READ WRITE")
        try:
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await connection.execute(statement)
        finally:
            await connection.execute("ROLLBACK")


async def test_the_diagnostics_cli_runs_with_its_defaults_as_this_role(cluster: Cluster) -> None:
    """The queries of ``payments.tools.diag`` need nothing beyond what the role has."""
    settings = DiagSettings(
        secrets_dir=cluster.secrets_dir,
        db_host=cluster.host,
        db_port=cluster.port,
        db_name=DATABASE,
    )
    assert settings.diag_db_user == DIAG
    password = settings.load_db_password()
    assert password == SecretStr(cluster.passwords["db_diag_password"])
    engine = diag.diag_engine(settings, password)
    try:
        database = diag.PostgresDatabase(engine)
        summary = await database.summary(stuck_limit=5, window_seconds=600)
        matches = await database.payments(uuid.uuid7())
    finally:
        await engine.dispose()
    assert summary.payments.total == 0
    assert matches.reports == ()
