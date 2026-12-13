"""Who may log in from the data network, as the test stack's PostgreSQL really decides it.

``tools/init-db.sh`` (with ``DB_TEST_ROLE=true``), ``tools/init-db.sql`` and
``tools/pg_hba.conf`` run unchanged, the way compose.test.yaml runs them: a throwaway container
from the compose image, as uid 10001, with ``-c hba_file=...``. The client connects through the
published port, so the server sees the address of the Docker bridge: its own subnet, the data
network of the stack (``samenet``). An application role is admitted from there, the
administrator only over loopback inside the container.

``payments_test`` administers the group ``payments_it`` (it creates the integration suites'
login roles in it), so it can also make the administrator a member. That must not admit the
administrator from the network: pg_hba.conf rejects it before the group's line. What else
the ADMIN OPTION allows (handing the group to any role, a predefined one included; making it a
login role with a password; giving it CREATEDB or CREATEROLE; lifting its connection limit;
dropping INHERIT; VALID UNTIL; renaming it) the pins of ``tools/stack_check.sh`` catch, and they
run here with its very SQL.
"""

from __future__ import annotations

import asyncio
import io
import secrets
import shutil
import subprocess
import tarfile
import time
from collections.abc import AsyncIterator, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Final

import asyncpg
import pytest

from tests.integration.services import PG_IMAGE, create_login_role
from tests.migration_support import ROOT
from tests.stack_check_values import stack_check_value

# Starts a cluster of its own from the init scripts: Docker on the host, never in qa (§8.3).
pytestmark = [pytest.mark.integration, pytest.mark.docker_host, pytest.mark.timeout(180)]

APP_UID: Final = 10001
DATABASE: Final = "payments"
ADMIN: Final = "payments_admin"
TESTER: Final = "payments_test"
SECRET_NAMES: Final = (
    "db_admin_password",
    "db_migrator_password",
    "db_api_password",
    "db_worker_password",
    "db_test_password",
)
READY_TIMEOUT_SECONDS: Final = 90.0


@dataclass(frozen=True, slots=True)
class Cluster:
    name: str
    host: str
    port: int
    passwords: Mapping[str, str]  # secret file name -> value

    async def connect(
        self, user: str, password: str, database: str = "postgres"
    ) -> asyncpg.Connection:
        return await asyncpg.connect(
            host=self.host, port=self.port, user=user, password=password, database=database
        )

    async def tester(self) -> asyncpg.Connection:
        return await self.connect(TESTER, self.passwords["db_test_password"])

    async def admin_from_the_network(self) -> asyncpg.Connection:
        return await self.connect(ADMIN, self.passwords["db_admin_password"])

    def admin_sql(self, sql: str) -> str:
        """As the administrator over loopback inside the container, where it may log in."""
        return _docker(
            "exec",
            self.name,
            "sh",
            "-c",
            'PGPASSWORD="$(cat /run/secrets/db_admin_password)" '
            'exec psql -X -q -At -v ON_ERROR_STOP=1 -h 127.0.0.1 -U "$0" -d "$1" -c "$2"',
            ADMIN,
            DATABASE,
            sql,
        )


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
    """The mounts of the postgres service of compose.test.yaml, as a tar for ``docker cp``."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        _add(archive, "run/secrets", None, 0o700, APP_UID)
        for name, value in passwords.items():
            _add(archive, f"run/secrets/{name}", value.encode(), 0o600, APP_UID)
        script = (ROOT / "tools" / "init-db.sh").read_bytes()
        _add(archive, "docker-entrypoint-initdb.d/10-init-db.sh", script, 0o555, 0)
        _add(archive, "etc/postgresql", None, 0o755, 0)
        for name in ("init-db.sql", "pg_hba.conf"):
            _add(archive, f"etc/postgresql/{name}", (ROOT / "tools" / name).read_bytes(), 0o444, 0)
    return buffer.getvalue()


@contextmanager
def _container(passwords: Mapping[str, str]) -> Iterator[tuple[str, str, int]]:
    name = f"payments-it-hba-{secrets.token_hex(6)}"
    tmpfs = f"rw,nosuid,nodev,uid={APP_UID},gid={APP_UID},mode=0700"
    _docker(
        "create",
        "--name",
        name,
        "--label",
        "payments.it=hba",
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
        "DB_TEST_ROLE=true",
        "--tmpfs",
        f"/var/lib/postgresql/data:{tmpfs}",
        "--tmpfs",
        f"/var/run/postgresql:{tmpfs}",
        "--publish",
        "127.0.0.1::5432",
        PG_IMAGE,
        "-c",
        "hba_file=/etc/postgresql/pg_hba.conf",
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


async def _wait_ready(cluster: Cluster) -> None:
    """The init run's temporary server has no TCP: the tester gets in once it is done."""
    deadline = time.monotonic() + READY_TIMEOUT_SECONDS
    while True:
        try:
            connection = await cluster.tester()
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            running = _docker("inspect", "--format", "{{.State.Running}}", cluster.name)
            if running != "true" or time.monotonic() > deadline:
                logs = _docker("logs", "--tail", "30", cluster.name)
                raise AssertionError(
                    f"init did not finish ({type(exc).__name__}):\n{logs}"
                ) from None
            await asyncio.sleep(0.25)
            continue
        await connection.close()
        return


@pytest.fixture(scope="module")
async def cluster() -> AsyncIterator[Cluster]:
    passwords = {name: secrets.token_hex(32) for name in SECRET_NAMES}
    with _container(passwords) as (name, host, port):
        cluster = Cluster(name, host, port, passwords)
        await _wait_ready(cluster)
        yield cluster


async def _admin_login(cluster: Cluster) -> None:
    connection = await cluster.admin_from_the_network()
    await connection.close()


async def _rejected_by_pg_hba(cluster: Cluster) -> str:
    with pytest.raises(asyncpg.InvalidAuthorizationSpecificationError) as caught:
        await _admin_login(cluster)
    return str(caught.value)


async def test_a_role_of_the_suites_is_admitted_from_the_data_network(cluster: Cluster) -> None:
    """The control: the client's address is the data network, where payments_it gets in.

    pg_hba.conf lets the role through; it then lacks CONNECT on the database, which only a
    role past authentication is told."""
    role, password = f"hba_it_{secrets.token_hex(4)}", secrets.token_hex(32)
    tester = await cluster.tester()
    try:
        await create_login_role(tester, role, password)
        with pytest.raises(asyncpg.InsufficientPrivilegeError, match="for database"):
            await cluster.connect(role, password)
    finally:
        await tester.execute(f"DROP ROLE IF EXISTS {role}")
        await tester.close()


async def test_the_administrator_is_rejected_from_the_data_network(cluster: Cluster) -> None:
    assert "pg_hba.conf rejects connection" in await _rejected_by_pg_hba(cluster)


async def test_membership_in_payments_it_does_not_admit_the_administrator(
    cluster: Cluster,
) -> None:
    tester = await cluster.tester()
    try:
        # payments_test may do this: it holds ADMIN OPTION on the group.
        await tester.execute(f"GRANT payments_it TO {ADMIN}")
        try:
            assert (
                cluster.admin_sql(f"SELECT pg_has_role('{ADMIN}', 'payments_it', 'MEMBER')") == "t"
            )
            assert "pg_hba.conf rejects connection" in await _rejected_by_pg_hba(cluster)
        finally:
            await tester.execute(f"REVOKE payments_it FROM {ADMIN}")
    finally:
        await tester.close()
    # Over loopback inside the container the administrator still gets in.
    assert cluster.admin_sql("SELECT current_user") == ADMIN


# Every membership in a role outside pg_*, as role|member|admin|inherit|set, one per line.
MEMBERSHIPS_SQL: Final = stack_check_value("MEMBERSHIPS_SQL")
# tools/init-db.sh with DB_TEST_ROLE=true; tools/stack_check.sh pins the same rows.
MEMBERSHIPS: Final = (
    "migrator|payments_test|f|f|t",
    "payments_api|payments_test|f|f|t",
    "payments_it|payments_test|t|f|f",
    "payments_worker|payments_test|f|f|t",
)


async def test_memberships_are_exactly_those_of_the_init_script(cluster: Cluster) -> None:
    assert cluster.admin_sql(MEMBERSHIPS_SQL).splitlines() == list(MEMBERSHIPS)


async def test_the_group_handed_to_a_predefined_role_shows_up_in_the_pin(
    cluster: Cluster,
) -> None:
    """Only the granted role is filtered by name, never the member."""
    tester = await cluster.tester()
    try:
        await tester.execute("GRANT payments_it TO pg_monitor")
        try:
            rows = cluster.admin_sql(MEMBERSHIPS_SQL).splitlines()
        finally:
            await tester.execute("REVOKE payments_it FROM pg_monitor")
    finally:
        await tester.close()
    assert "payments_it|pg_monitor|f|t|t" in rows
    assert cluster.admin_sql(MEMBERSHIPS_SQL).splitlines() == list(MEMBERSHIPS)


@pytest.mark.parametrize(
    ("change", "undo"),
    [
        (
            "ALTER ROLE payments_it LOGIN PASSWORD 'from-the-tester'",
            "ALTER ROLE payments_it NOLOGIN PASSWORD NULL",
        ),
        ("ALTER ROLE payments_it LOGIN", "ALTER ROLE payments_it NOLOGIN"),
        (
            "ALTER ROLE payments_it PASSWORD 'from-the-tester'",
            "ALTER ROLE payments_it PASSWORD NULL",
        ),
        ("ALTER ROLE payments_it CREATEDB", "ALTER ROLE payments_it NOCREATEDB"),
        ("ALTER ROLE payments_it CREATEROLE", "ALTER ROLE payments_it NOCREATEROLE"),
        (
            "ALTER ROLE payments_it CONNECTION LIMIT 1000",
            "ALTER ROLE payments_it CONNECTION LIMIT -1",
        ),
        ("ALTER ROLE payments_it NOINHERIT", "ALTER ROLE payments_it INHERIT"),
        (
            "ALTER ROLE payments_it VALID UNTIL '2100-01-01 00:00:00+00'",
            "ALTER ROLE payments_it VALID UNTIL 'infinity'",
        ),
        ("ALTER ROLE payments_it RENAME TO payments_it_renamed", None),
    ],
    ids=[
        "login-password",
        "login",
        "password",
        "createdb",
        "createrole",
        "connection-limit",
        "noinherit",
        "valid-until",
        "rename",
    ],
)
async def test_the_tester_may_alter_the_group_and_the_pin_catches_it(
    cluster: Cluster, change: str, undo: str | None
) -> None:
    """ADMIN OPTION on payments_it lets payments_test change the group itself; every such
    change shows up in the role pin of the test stack."""
    assert _roles(cluster) == _TEST_ROLES
    tester = await cluster.tester()
    try:
        await tester.execute(change)
        try:
            changed = _roles(cluster)
        finally:
            await tester.execute(undo or "ALTER ROLE payments_it_renamed RENAME TO payments_it")
            if "VALID UNTIL" in change:  # 'infinity' is not "none": back to NULL as init-db.sh
                cluster.admin_sql(
                    "UPDATE pg_authid SET rolvaliduntil = NULL WHERE rolname = 'payments_it'"
                )
    finally:
        await tester.close()
    assert changed != _TEST_ROLES
    assert _roles(cluster) == _TEST_ROLES


@pytest.mark.parametrize(
    ("attribute", "undo"),
    [("SUPERUSER", "NOSUPERUSER"), ("REPLICATION", "NOREPLICATION"), ("BYPASSRLS", "NOBYPASSRLS")],
)
async def test_the_attributes_only_a_superuser_grants_are_pinned_as_well(
    cluster: Cluster, attribute: str, undo: str
) -> None:
    """Out of payments_test's reach, but a change by hand still fails the pin."""
    for role in ("payments_it", "payments_api"):
        cluster.admin_sql(f"ALTER ROLE {role} {attribute}")
        try:
            changed = _roles(cluster)
        finally:
            cluster.admin_sql(f"ALTER ROLE {role} {undo}")
        assert changed != _TEST_ROLES
    assert _roles(cluster) == _TEST_ROLES


async def test_the_tester_cannot_grant_what_only_a_superuser_grants(cluster: Cluster) -> None:
    tester = await cluster.tester()
    try:
        for attribute in ("SUPERUSER", "REPLICATION", "BYPASSRLS"):
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await tester.execute(f"ALTER ROLE payments_it {attribute}")
    finally:
        await tester.close()
    assert _roles(cluster) == _TEST_ROLES


_TEST_ROLES: Final = stack_check_value("TEST_ROLES")


def _roles(cluster: Cluster) -> str:
    """``ROLES_SQL`` of tools/stack_check.sh: every attribute of every role."""
    return cluster.admin_sql(stack_check_value("ROLES_SQL"))


async def test_role_settings_match_the_pin_of_the_test_stack(cluster: Cluster) -> None:
    """``ROLE_SETTINGS_SQL`` of tools/stack_check.sh on a cluster with the test role."""
    pins = {
        "migrator": "MIGRATOR_SETTINGS",
        "payments_api": "API_SETTINGS",
        "payments_test": "TEST_SETTINGS",
        "payments_worker": "WORKER_SETTINGS",
    }
    assert cluster.admin_sql(stack_check_value("ROLE_SETTINGS_SQL")).splitlines() == [
        f"{role}|*|{stack_check_value(name)}" for role, name in pins.items()
    ]


async def test_a_membership_added_by_the_tester_shows_up_in_the_pin(cluster: Cluster) -> None:
    """payments_test may hand its own roles (or payments_it) to the stack's roles; nothing
    stops that inside PostgreSQL, so the exact list above (and stack_check.sh) catches it."""
    role = f"hba_own_{secrets.token_hex(4)}"
    tester = await cluster.tester()
    try:
        await tester.execute(f"CREATE ROLE {role} NOLOGIN")
        await tester.execute(f"GRANT {role} TO payments_api")
        try:
            rows = cluster.admin_sql(MEMBERSHIPS_SQL).splitlines()
            assert f"{role}|payments_api|f|t|t" in rows
            assert rows != list(MEMBERSHIPS)
        finally:
            await tester.execute(f"DROP ROLE {role}")
    finally:
        await tester.close()
    assert cluster.admin_sql(MEMBERSHIPS_SQL).splitlines() == list(MEMBERSHIPS)
