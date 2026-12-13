"""Where the integration suites find PostgreSQL and RabbitMQ (spec §8.3, test plan §9.2).

``PAYMENTS_IT_SERVICES`` chooses the source explicitly; nothing falls back to the other one:

``docker`` (the default: a developer machine or the host side of CI)
    throwaway containers of the images ``compose.test.yaml`` pins, on random loopback ports,
    removed at the end. Only these runs may also select ``docker_host`` tests.
``external`` (the ``qa`` container; ``compose.test.yaml`` sets it)
    the ``postgres`` and ``rabbitmq`` services of the test stack, reached by name. Nothing in
    the suite starts, stops or inspects a container (§8.3: scripts in qa do not manage Docker).

Either way the suites act only through the *test accounts*, never as a superuser: in the test
stack ``payments_test`` of ``tools/init-db.sh`` and of ``tools/rabbitmq-definitions-test.json``;
in a container the same accounts, created the same way before the superuser's password is
dropped. A suite that passes on a developer machine thus asks for no right the test stack does
not grant.

PostgreSQL: the account may create databases and roles (never a superuser, and since
PostgreSQL 16 it manages only the roles it created). Every suite creates its own databases and
its own login roles with :func:`create_login_role`: they join the group ``payments_it``, which
``tools/pg_hba.conf`` admits from the data network, and ``createrole_self_grant`` gives the
account SET and INHERIT on them, so it can act for them (arrange rows, change grants, end their
sessions). It never acts for ``migrator``, ``payments_api`` or ``payments_worker`` of the stack,
whose passwords it does not know either.

RabbitMQ: the account has the ``administrator`` tag; every test gets a vhost of its own and the
suite reads queues, bindings and connections through the management API.

``external`` takes, besides ``PAYMENTS_IT_SERVICES``:

* ``PAYMENTS_IT_PG_HOST`` (required), ``PAYMENTS_IT_PG_PORT`` (5432), ``PAYMENTS_IT_PG_USER``
  (``payments_test``), ``PAYMENTS_IT_PG_PASSWORD_FILE`` (``/run/secrets/db_test_password``);
* ``PAYMENTS_IT_AMQP_HOST`` (required), ``PAYMENTS_IT_AMQP_PORT`` (5672),
  ``PAYMENTS_IT_AMQP_MANAGEMENT_PORT`` (15672), ``PAYMENTS_IT_AMQP_USER`` (``payments_test``),
  ``PAYMENTS_IT_AMQP_PASSWORD_FILE`` (``/run/secrets/amqp_test_password``).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import os
import re
import secrets
import shutil
import subprocess
import time
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal

import asyncpg
from pydantic import SecretStr

type Mode = Literal["docker", "external"]

MODE_ENV: Final = "PAYMENTS_IT_SERVICES"
LOOPBACK: Final = "127.0.0.1"
# Images of compose.test.yaml: the containers run what the test stack runs.
PG_IMAGE: Final = os.environ.get(
    "PAYMENTS_IT_PG_IMAGE",
    "postgres:17.12-trixie@sha256:97fb53376be3e4fb1a8a61421daa69dcc3bf2fa39bda3259f5245f9a455af1a9",
)
RABBITMQ_IMAGE: Final = os.environ.get(
    "PAYMENTS_IT_RABBITMQ_IMAGE",
    "rabbitmq:4.4.1-management@sha256:73dca939cbad888a3111f3db20800f1d30d6c66cae55339423bbfa4e7a425fb7",
)
TEST_ACCOUNT: Final = "payments_test"
# Group of every login role a suite creates: pg_hba.conf of the test stack admits its members.
TEST_GROUP: Final = "payments_it"
PG_READY_SECONDS: Final = 60.0
# The test account's default search_path in the stack is ``app``; the databases of the suites
# keep their tables in ``public``, where the roles the suites create see them too.
SUITE_SCHEMA: Final = "public"


class ServicesError(RuntimeError):
    """The services cannot be used as configured; the message names variables, not values."""


def mode(environ: Mapping[str, str] | None = None) -> Mode:
    value = (os.environ if environ is None else environ).get(MODE_ENV, "docker")
    if value == "docker":
        return "docker"
    if value == "external":
        return "external"
    raise ServicesError(f"{MODE_ENV} must be docker or external")


def setting(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if not value:
        raise ServicesError(f"{MODE_ENV}=external needs {name}")
    return value


def port_setting(name: str, default: int) -> int:
    value = setting(name, str(default))
    if not value.isdigit() or not 0 < int(value) < 65536:
        raise ServicesError(f"{name} must be a TCP port")
    return int(value)


def password_setting(name: str, default: str) -> SecretStr:
    path = Path(setting(name, default))
    try:
        value = path.read_text(encoding="utf-8").rstrip()
    except OSError:
        raise ServicesError(f"{name}: the password file is missing or unreadable") from None
    if not value:
        raise ServicesError(f"{name}: the password file is empty")
    return SecretStr(value)


def docker(*args: str, env: Mapping[str, str] | None = None, timeout: float = 120) -> str:
    """``docker`` with ``args``; only ``docker`` mode (and ``docker_host`` tests) get here."""
    if mode() != "docker":
        raise ServicesError(f"Docker is not used with {MODE_ENV}={mode()}")
    binary = shutil.which("docker")
    if binary is None:
        raise ServicesError(f"{MODE_ENV}=docker needs the docker CLI")
    result = subprocess.run(
        [binary, *args],
        check=True,
        capture_output=True,
        text=True,
        timeout=timeout,
        env=None if env is None else {**os.environ, **env},
    )
    return result.stdout.strip()


def published_port(container: str, port: str) -> tuple[str, int]:
    host, _, number = docker("port", container, port).splitlines()[0].rpartition(":")
    return host, int(number)


def quote(identifier: str) -> str:
    """An identifier the suites generate: letters, digits and ``_`` only."""
    assert identifier and identifier.replace("_", "").isalnum(), identifier
    return f'"{identifier}"'


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


# --- PostgreSQL ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PgAccount:
    """A login to the server; ``database`` is the one :meth:`connect` uses by default.

    ``search_path``, when set, replaces the role's default in every session of :meth:`connect`.
    """

    host: str
    port: int
    user: str
    password: SecretStr
    database: str = "postgres"
    search_path: str | None = None
    # The server's container in ``docker`` mode, for ``docker_host`` tests only.
    container: str | None = None

    async def connect(self, database: str | None = None) -> asyncpg.Connection:
        return await asyncpg.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password.get_secret_value(),
            database=database or self.database,
            server_settings=None if self.search_path is None else {"search_path": self.search_path},
        )


async def _wait_ready(account: PgAccount) -> None:
    deadline = time.monotonic() + PG_READY_SECONDS
    while True:
        try:
            connection = await account.connect()
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            if time.monotonic() > deadline:
                raise RuntimeError(f"PostgreSQL did not start: {type(exc).__name__}") from None
            await asyncio.sleep(0.2)
            continue
        await connection.close()
        return


_INIT_DB: Final = Path(__file__).resolve().parents[2] / "tools" / "init-db.sh"


def large_object_writers() -> str:
    """The server-side large-object writers ``tools/init-db.sh`` revokes from PUBLIC (its
    ``LO_WRITERS``), read from there: one list for the stack and the suites' containers."""
    found = re.search(
        r"^readonly LO_WRITERS='([^']+)'$", _INIT_DB.read_text(encoding="utf-8"), re.MULTILINE
    )
    if found is None:
        raise LookupError(f"no LO_WRITERS in {_INIT_DB}")
    return " ".join(found.group(1).split())


async def _create_test_account(superuser: PgAccount, account: PgAccount) -> None:
    """``payments_test`` and its group exactly as ``tools/init-db.sh`` creates them, and the
    large-object writers revoked from PUBLIC in ``postgres`` and ``template1`` (every database
    the suites create is a copy of it)."""
    connection = await superuser.connect()
    try:
        await connection.execute(
            f"CREATE ROLE {TEST_GROUP} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
            "NOREPLICATION NOBYPASSRLS"
        )
        verifier = scram_verifier(account.password.get_secret_value())
        await connection.execute(
            f"CREATE ROLE {account.user} LOGIN CREATEDB CREATEROLE NOSUPERUSER NOREPLICATION "
            f"NOBYPASSRLS PASSWORD {literal(verifier)}"
        )
        for statement in (
            f"GRANT {TEST_GROUP} TO {account.user} WITH ADMIN TRUE, INHERIT FALSE, SET FALSE",
            f"ALTER ROLE {account.user} SET createrole_self_grant = 'set, inherit'",
            f"ALTER ROLE {account.user} SET search_path = app",
            f"ALTER ROLE {account.user} SET timezone = 'UTC'",
            "REVOKE ALL ON DATABASE postgres FROM PUBLIC",
            "REVOKE ALL ON DATABASE template1 FROM PUBLIC",
            f"GRANT CONNECT ON DATABASE postgres TO {account.user}",
            f"GRANT SET ON PARAMETER deadlock_timeout TO {account.user}",
        ):
            await connection.execute(statement)
    finally:
        await connection.close()
    for database in ("postgres", "template1"):
        connection = await superuser.connect(database)
        try:
            await connection.execute(
                f"REVOKE EXECUTE ON FUNCTION {large_object_writers()} FROM PUBLIC"
            )
        finally:
            await connection.close()


@asynccontextmanager
async def _pg_container() -> AsyncIterator[PgAccount]:
    name = f"payments-it-pg-{secrets.token_hex(6)}"
    superuser_password = secrets.token_hex(32)
    # The password travels in the environment of `docker` only, never in argv.
    docker(
        "run",
        "--detach",
        "--rm",
        "--name",
        name,
        "--label",
        "payments.it=postgres",
        "--env",
        "POSTGRES_PASSWORD",
        "--publish",
        f"{LOOPBACK}::5432",
        "--tmpfs",
        "/var/lib/postgresql/data",
        PG_IMAGE,
        "-c",
        "fsync=off",
        "-c",
        "full_page_writes=off",
        "-c",
        "max_connections=200",
        env={"POSTGRES_PASSWORD": superuser_password},
        timeout=300,
    )
    try:
        host, port = published_port(name, "5432/tcp")
        superuser = PgAccount(host, port, "postgres", SecretStr(superuser_password))
        await _wait_ready(superuser)
        account = PgAccount(
            host,
            port,
            TEST_ACCOUNT,
            SecretStr(secrets.token_hex(32)),
            search_path=SUITE_SCHEMA,
            container=name,
        )
        await _create_test_account(superuser, account)
        yield account
    finally:
        docker("rm", "--force", "--volumes", name)


@asynccontextmanager
async def pg_account() -> AsyncIterator[PgAccount]:
    """The PostgreSQL test account: a container's (``docker``) or the test stack's."""
    if mode() == "docker":
        async with _pg_container() as account:
            yield account
        return
    account = PgAccount(
        setting("PAYMENTS_IT_PG_HOST"),
        port_setting("PAYMENTS_IT_PG_PORT", 5432),
        setting("PAYMENTS_IT_PG_USER", TEST_ACCOUNT),
        password_setting("PAYMENTS_IT_PG_PASSWORD_FILE", "/run/secrets/db_test_password"),
        search_path=SUITE_SCHEMA,
    )
    await _wait_ready(account)
    yield account


def scram_verifier(password: str, *, iterations: int = 4096) -> str:
    """The SCRAM-SHA-256 verifier PostgreSQL stores for ``password`` (RFC 7677), fresh salt.

    ``CREATE ROLE ... PASSWORD`` accepts it in place of the password, so the plaintext never
    reaches the server: not even a statement that fails and is logged with its text carries
    it. The passwords here are hex, for which SASLprep changes nothing.
    """
    salt = secrets.token_bytes(16)
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    client_key = hmac.digest(salted, b"Client Key", "sha256")
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.digest(salted, b"Server Key", "sha256")

    def b64(data: bytes) -> str:
        return base64.b64encode(data).decode("ascii")

    return f"SCRAM-SHA-256${iterations}:{b64(salt)}${b64(stored_key)}:{b64(server_key)}"


async def create_login_role(
    connection: asyncpg.Connection,
    name: str,
    password: str,
    settings: Mapping[str, str] | None = None,
) -> None:
    """A login role of the suite, never privileged: a member of :data:`TEST_GROUP`.

    The password goes to the server as its SCRAM verifier (:func:`scram_verifier`).
    ``settings`` become role defaults (``ALTER ROLE ... SET``), applied at every login.
    """
    await connection.execute(
        f"CREATE ROLE {quote(name)} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION "
        f"NOBYPASSRLS IN ROLE {TEST_GROUP} PASSWORD {literal(scram_verifier(password))}"
    )
    for key, value in (settings or {}).items():
        await connection.execute(f"ALTER ROLE {quote(name)} SET {quote(key)} = {literal(value)}")


async def drop_database(connection: asyncpg.Connection, name: str) -> None:
    """Drop ``name``, ending its sessions first (they belong to roles of the suite)."""
    await connection.execute(f"DROP DATABASE IF EXISTS {quote(name)} WITH (FORCE)")


async def drop_role(connection: asyncpg.Connection, name: str) -> None:
    await connection.execute(f"DROP ROLE IF EXISTS {quote(name)}")
