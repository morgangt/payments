"""Fixtures for tests marked ``integration``; deselected by default (pyproject ``addopts``).

Run them with ``pytest -m integration tests/integration``: a RabbitMQ container is started
for the session and stopped at the end.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from uuid import uuid4

import pytest
from aio_pika.abc import AbstractRobustConnection

from payments.adapters import rabbit
from payments.domain.constants import AppEnv
from payments.settings import WorkerSettings
from tests.integration.rabbit_support import RabbitServer, start_server, stop_server


@pytest.fixture(scope="session")
def rabbit_server() -> Iterator[RabbitServer]:
    server = start_server()
    try:
        yield server
    finally:
        stop_server(server.container)


@pytest.fixture
def vhost(rabbit_server: RabbitServer) -> Iterator[str]:
    name = f"it-{uuid4().hex[:12]}"
    rabbit_server.ctl("add_vhost", name)
    rabbit_server.ctl("set_permissions", "-p", name, rabbit_server.user, ".*", ".*", ".*")
    yield name
    rabbit_server.ctl("delete_vhost", name)


@pytest.fixture
def worker_settings(rabbit_server: RabbitServer, vhost: str) -> WorkerSettings:
    return WorkerSettings(
        app_env=AppEnv.TEST,
        amqp_host=rabbit_server.host,
        amqp_port=rabbit_server.port,
        amqp_vhost=vhost,
        amqp_user=rabbit_server.user,
    )


@pytest.fixture
async def connection(
    rabbit_server: RabbitServer, worker_settings: WorkerSettings
) -> AsyncIterator[AbstractRobustConnection]:
    conn = await rabbit.connect(
        worker_settings, rabbit_server.password, name="it-publisher", reconnect_interval=0.2
    )
    try:
        yield conn
    finally:
        await conn.close()


@pytest.fixture
async def topology(connection: AbstractRobustConnection) -> AbstractRobustConnection:
    """A connection whose vhost already has the §5.1 topology."""
    await rabbit.declare_topology(connection)
    return connection
