"""RabbitMQ for integration tests: one broker per session, one fresh vhost per test.

The broker is a throwaway container (``docker`` mode) or the test stack's ``rabbitmq``
(``external``, inside ``qa``); see :mod:`tests.integration.services`. Tests that break the
topology on purpose do not affect each other, since each has a vhost of its own. What an
operator would look at (arguments, bindings, queue depths, consumers, connections) is read
through the management API with the test account, the same way in both modes.

Queue depths come from the counters each queue publishes every ``collect_statistics_interval``
(``enable_queue_totals``, not the sampled statistics); the test brokers set it to
:data:`STATS_INTERVAL_MS` (``tools/rabbitmq-entrypoint.sh`` for the test stack), and a read
first lets :data:`STATS_SETTLE_SECONDS` pass, so it is never older than the call. Consumer
counts come from a passive ``queue.declare``, which the queue answers itself. The read is a
coroutine: the tests await it, so the settle period never blocks the loop of the subscriber
they watch. The consumer list (with the single-active flag) is sampled statistics: poll it.

Only :meth:`RabbitServer.ctl` needs the container: tests that use it carry the ``docker_host``
marker and run on the host, never in ``qa``. A broker outage (the ``broker_outage`` fixture,
one test per entry of :data:`BROKER_OUTAGES`) is a :class:`~tests.integration.tcp_relay.TcpRelay`
that stops relaying (everywhere) or the stopped broker application (``docker_host``).
"""

from __future__ import annotations

import asyncio
import secrets
import socket
import time
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import Any, Final
from urllib.parse import quote

import aio_pika
import httpx
import pytest
from pydantic import SecretStr

from payments.settings import WorkerSettings
from tests.integration import services
from tests.integration.services import LOOPBACK, docker, published_port
from tests.integration.tcp_relay import TcpRelay

STATS_INTERVAL_MS: Final = 250
# A change reaches the counters within one period; one more as a margin.
STATS_SETTLE_SECONDS: Final = 2 * STATS_INTERVAL_MS / 1000
_STARTUP_SECONDS: Final = 120
_STATS_SECONDS: Final = 10.0
_HTTP_TIMEOUT: Final = 10.0
# How long a connection of the tracking may stay unknown to the management database.
_CLOSE_SECONDS: Final = 30.0
_QUEUE_FIELDS: Final = ("name", "type", "durable", "auto_delete", "exclusive", "arguments")
_COUNTERS: Final = ("messages_ready", "messages_unacknowledged")

# The parameters of the ``broker_outage`` fixture, see :func:`outage_route`.
BROKER_OUTAGES: Final = (
    "relay",
    pytest.param("broker_stopped", marks=pytest.mark.docker_host),
)


def _path(*parts: str) -> str:
    return "/api/" + "/".join(quote(part, safe="") for part in parts)


@dataclass(frozen=True, slots=True)
class RabbitServer:
    host: str
    port: int
    management_url: str
    user: str
    password: SecretStr
    container: str | None = None

    # --- management API -------------------------------------------------------------------

    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        response = httpx.request(
            method,
            self.management_url + path,
            auth=(self.user, self.password.get_secret_value()),
            timeout=_HTTP_TIMEOUT,
            **kwargs,
        )
        response.raise_for_status()
        return response

    def _get(self, *parts: str, **params: str) -> list[dict[str, Any]]:
        rows = self._request("GET", _path(*parts), params=params).json()
        assert isinstance(rows, list)
        return rows

    def whoami(self) -> None:
        self._request("GET", _path("whoami"))

    def add_vhost(self, vhost: str) -> None:
        """A vhost for one test, with every permission for the test account in it."""
        self._request("PUT", _path("vhosts", vhost), json={})
        everything = {"configure": ".*", "write": ".*", "read": ".*"}
        self._request("PUT", _path("permissions", vhost, self.user), json=everything)

    def delete_vhost(self, vhost: str) -> None:
        self._request("DELETE", _path("vhosts", vhost))

    async def queues(self, vhost: str) -> dict[str, dict[str, Any]]:
        """Queues of ``vhost`` with their depths and consumer counts as of this call."""
        await asyncio.sleep(STATS_SETTLE_SECONDS)
        deadline = time.monotonic() + _STATS_SECONDS
        while True:
            rows = await asyncio.to_thread(
                self._get, "queues", vhost, disable_stats="true", enable_queue_totals="true"
            )
            if all(name in row for row in rows for name in _COUNTERS):
                break
            assert time.monotonic() < deadline, "a queue has published no counters"
            await asyncio.sleep(STATS_INTERVAL_MS / 1000)
        async with asyncio.timeout(_STATS_SECONDS):
            consumers = await self._consumer_counts(vhost, [row["name"] for row in rows])
        return {
            row["name"]: {
                **{name: row[name] for name in (*_QUEUE_FIELDS, *_COUNTERS)},
                "consumers": consumers[row["name"]],
            }
            for row in rows
        }

    async def _consumer_counts(self, vhost: str, names: list[str]) -> dict[str, int]:
        """``consumer_count`` of a passive ``queue.declare`` per queue, on a connection of its
        own."""
        connection = await aio_pika.connect(
            host=self.host,
            port=self.port,
            login=self.user,
            password=self.password.get_secret_value(),
            virtualhost=vhost,
        )
        try:
            channel = await connection.channel()
            counts = {}
            for name in names:
                queue = await channel.declare_queue(name, passive=True)
                declared = queue.declaration_result
                counts[name] = int(declared.consumer_count or 0)
            return counts
        finally:
            await connection.close()

    def exchanges(self, vhost: str) -> dict[str, dict[str, Any]]:
        rows = self._get("exchanges", vhost)
        fields = ("name", "type", "durable", "auto_delete", "arguments")
        return {
            row["name"]: {name: row[name] for name in fields}
            for row in rows
            if row["name"] and "amq." not in row["name"]
        }

    def bindings(self, vhost: str) -> list[tuple[str, str, str]]:
        rows = self._get("bindings", vhost)
        return sorted(
            (row["source"], row["destination"], row["routing_key"])
            for row in rows
            if row["source"]  # the implicit default-exchange bindings are not ours
        )

    def consumers(self, vhost: str) -> list[dict[str, Any]]:
        """Consumers of ``vhost`` from the sampled statistics: may lag by seconds, poll it."""
        return [
            {"queue_name": row["queue"]["name"], "active": row["active"]}
            for row in self._get("consumers", vhost)
        ]

    def connection_names(self, vhost: str) -> list[str]:
        """``connection_name`` of each client connection in ``vhost``, sorted (unnamed ones
        left out). The broker lists a connection shortly after it opened: poll it."""
        rows = self._get("vhosts", vhost, "connections")
        return sorted(
            name
            for row in rows
            if isinstance(name := (row.get("client_properties") or {}).get("connection_name"), str)
        )

    async def close_connections(self, vhost: str) -> None:
        """Close every client connection in ``vhost`` from the broker side; closed on return.

        Which connections, comes from the broker's connection tracking, which is current: those
        of the test account, then only the ones in ``vhost``. Connections of the account in other
        vhosts (another run against the same stack) stay open. Closing one by name goes through
        the management database, which learns of a new connection seconds later (404 until
        then): a connection still tracked is closed again until it is gone. Connections opened
        meanwhile (a reconnect) are not touched. The vhost must exist.
        """
        await asyncio.to_thread(self._request, "GET", _path("vhosts", vhost))
        pending = await asyncio.to_thread(self._tracked, vhost)
        assert pending, f"no connection in {vhost} to close"
        deadline = time.monotonic() + _CLOSE_SECONDS
        while True:
            for name in sorted(pending):
                if await asyncio.to_thread(self._close, name):
                    pending.discard(name)
            if not pending:
                return
            assert time.monotonic() < deadline, f"connections not closed: {sorted(pending)}"
            await asyncio.sleep(STATS_INTERVAL_MS / 1000)
            pending &= await asyncio.to_thread(self._tracked, vhost)

    def _tracked(self, vhost: str) -> set[str]:
        """Names of the test account's connections in ``vhost``, from connection tracking."""
        rows = self._request("GET", _path("connections", "username", self.user)).json()
        assert isinstance(rows, list)
        return {row["name"] for row in rows if row["vhost"] == vhost}

    def _close(self, name: str) -> bool:
        """Close a connection by name; False while the management database lacks it (404)."""
        response = httpx.request(
            "DELETE",
            self.management_url + _path("connections", name),
            auth=(self.user, self.password.get_secret_value()),
            headers={"X-Reason": "integration test"},
            timeout=_HTTP_TIMEOUT,
        )
        if response.status_code == httpx.codes.NOT_FOUND:
            return False
        response.raise_for_status()
        return True

    # --- the container (docker_host tests only) -------------------------------------------

    def ctl(self, *args: str) -> str:
        """``rabbitmqctl`` in the broker's container: ``docker`` mode only."""
        if self.container is None:
            raise services.ServicesError("rabbitmqctl needs the broker's container (docker_host)")
        return docker("exec", self.container, "rabbitmqctl", "-q", *args, timeout=60)

    @asynccontextmanager
    async def stopped(self) -> AsyncIterator[None]:
        """The broker application stopped (connections closed, new ones refused) and back."""
        await asyncio.to_thread(self.ctl, "stop_app")
        try:
            yield
        finally:
            await asyncio.to_thread(self.ctl, "start_app")
            await asyncio.to_thread(self.ctl, "await_startup")

    def set_memory_alarm(self, *, on: bool) -> None:
        """Broker-wide resource alarm: publishing connections get blocked."""
        if on:
            self.ctl("set_vm_memory_high_watermark", "absolute", "1")
        else:
            self.ctl("set_vm_memory_high_watermark", "0.4")


type Outage = Callable[[], AbstractAsyncContextManager[None]]


@dataclass(frozen=True, slots=True)
class BrokerOutage:
    """Where the client under test connects, and the outage it sees inside ``async with down()``."""

    settings: WorkerSettings
    password: SecretStr
    down: Outage


@asynccontextmanager
async def outage_route(
    outage: str, server: RabbitServer, settings: WorkerSettings
) -> AsyncIterator[BrokerOutage]:
    """``relay``: the client goes through a relay that resets its connections and refuses new
    ones during the outage; the broker keeps running for everyone else. ``broker_stopped``: the
    broker application itself stops (``docker_host``)."""
    if outage == "broker_stopped":
        yield BrokerOutage(settings, server.password, server.stopped)
        return
    assert outage == "relay", outage
    async with TcpRelay(server.host, server.port) as relay:
        relayed = settings.model_copy(update={"amqp_host": relay.host, "amqp_port": relay.port})
        yield BrokerOutage(relayed, server.password, relay.outage)


def _wait_for_port(host: str, port: int, deadline: float) -> None:
    while True:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def _wait_for_management(server: RabbitServer, deadline: float) -> None:
    while True:
        try:
            server.whoami()
            return
        except httpx.HTTPError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def _wait_for_node(container: str, deadline: float) -> None:
    # The CLI must not run before the server has created its Erlang cookie: an early
    # ``rabbitmqctl`` would create one of its own and the node would then refuse to boot.
    while "Server startup complete" not in docker("logs", container):
        if time.monotonic() > deadline:
            raise TimeoutError("RabbitMQ did not start in time")
        time.sleep(0.5)
    docker("exec", container, "rabbitmqctl", "-q", "await_startup", timeout=60)


@contextmanager
def _container() -> Iterator[RabbitServer]:
    name = f"payments-it-rabbit-{secrets.token_hex(6)}"
    user = "payments_it"
    password = secrets.token_hex(32)
    # The password reaches the container through the environment of the docker CLI, so it is
    # not visible in the process list. The default user is an administrator, like the test
    # account of the stack.
    docker(
        "run",
        "--detach",
        "--rm",
        "--name",
        name,
        "--label",
        "payments.it=rabbitmq",
        "--env",
        f"RABBITMQ_DEFAULT_USER={user}",
        "--env",
        "RABBITMQ_DEFAULT_PASS",
        "--env",
        "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS",
        "--publish",
        f"{LOOPBACK}::5672",
        "--publish",
        f"{LOOPBACK}::15672",
        services.RABBITMQ_IMAGE,
        env={
            "RABBITMQ_DEFAULT_PASS": password,
            "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS": (
                f"-rabbit collect_statistics_interval {STATS_INTERVAL_MS}"
            ),
        },
        timeout=300,
    )
    try:
        deadline = time.monotonic() + _STARTUP_SECONDS
        _wait_for_node(name, deadline)
        host, port = published_port(name, "5672/tcp")
        management_host, management_port = published_port(name, "15672/tcp")
        server = RabbitServer(
            host,
            port,
            f"http://{management_host}:{management_port}",
            user,
            SecretStr(password),
            container=name,
        )
        _wait_for_port(host, port, deadline)
        _wait_for_management(server, deadline)
        yield server
    finally:
        docker("stop", "--time", "5", name, timeout=60)


@contextmanager
def rabbit_server_for_session() -> Iterator[RabbitServer]:
    """The broker and its test account (``administrator``), per :func:`services.mode`."""
    if services.mode() == "docker":
        with _container() as server:
            yield server
        return
    host = services.setting("PAYMENTS_IT_AMQP_HOST")
    port = services.port_setting("PAYMENTS_IT_AMQP_PORT", 5672)
    management_port = services.port_setting("PAYMENTS_IT_AMQP_MANAGEMENT_PORT", 15672)
    server = RabbitServer(
        host,
        port,
        f"http://{host}:{management_port}",
        services.setting("PAYMENTS_IT_AMQP_USER", services.TEST_ACCOUNT),
        services.password_setting(
            "PAYMENTS_IT_AMQP_PASSWORD_FILE", "/run/secrets/amqp_test_password"
        ),
    )
    deadline = time.monotonic() + _STARTUP_SECONDS
    _wait_for_port(host, port, deadline)
    _wait_for_management(server, deadline)
    yield server
