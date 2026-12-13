"""Fixtures of the integration suite; deselected by default (pyproject ``addopts``).

Run them with ``pytest -m integration tests/integration``: on a developer machine a real
PostgreSQL and a RabbitMQ container are started for the session on demand and removed at the
end; in the ``qa`` container the services of the test stack are used instead
(:mod:`tests.integration.services`). The API fixtures use the real composition root.
"""

from __future__ import annotations

import gc
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from aio_pika.abc import AbstractRobustConnection
from sqlalchemy.ext.asyncio import AsyncEngine

from payments.adapters import rabbit
from payments.api.asgi import build_app
from payments.api.auth import SecurityMiddleware
from payments.db.repo import PgPaymentRepository
from payments.db.session import API_COMMAND_TIMEOUT_SECONDS, database_engine
from payments.domain.constants import AppEnv
from payments.settings import ApiSettings, WorkerSettings
from tests.barriers import Barriers, barrier_server
from tests.integration import pg, services
from tests.integration.rabbit_support import (
    BROKER_OUTAGES,
    BrokerOutage,
    RabbitServer,
    outage_route,
    rabbit_server_for_session,
)
from tests.integration.support import API_KEY, lifespan
from tests.integration.worker_process import Stack, WebhookMock, webhook_mock, worker_stack


@pytest.fixture(autouse=True)
async def _collect_on_the_loop(request: pytest.FixtureRequest) -> AsyncIterator[None]:
    """Collect the garbage of each test with a broker on the event loop's thread.

    aio-pika does not close a connection whose ``connect`` failed (a wrong password, a broker
    outage); its ``__del__`` schedules ``close()`` on the running loop. Collected in a thread
    without one (``asyncio.to_thread``, which the management API calls of ``rabbit_support`` use) it
    leaves
    a ``close`` coroutine that was never awaited, reported as an error of a later test. Only
    tests that reach the broker (every such fixture needs ``rabbit_server``) pay for it.
    """
    yield
    if "rabbit_server" in request.fixturenames:
        gc.collect()


@pytest.fixture(scope="session")
def secrets_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("secrets")
    path.chmod(0o700)
    return path


@pytest.fixture(scope="session")
async def pg_server(secrets_dir: Path) -> AsyncIterator[pg.PgServer]:
    async with services.pg_account() as account:
        server = await pg.create(account, secrets_dir)
        try:
            pg.write_secrets(server, API_KEY)
            await pg.alembic(server, "upgrade", "head")
            yield server
        finally:
            await pg.drop(server)


def api_settings_for(server: pg.PgServer, **overrides: Any) -> ApiSettings:
    values: dict[str, Any] = {
        "app_env": AppEnv.TEST,
        "db_host": server.host,
        "db_port": server.port,
        "db_name": pg.DB_NAME,
        "db_user": pg.API_ROLE,
        "secrets_dir": server.secrets_dir,
    }
    values.update(overrides)
    return ApiSettings(**values)


@pytest.fixture(scope="session")
def api_settings(pg_server: pg.PgServer) -> ApiSettings:
    return api_settings_for(pg_server)


@pytest.fixture(scope="session")
async def app(api_settings: ApiSettings) -> AsyncIterator[SecurityMiddleware]:
    application = build_app(api_settings)
    async with lifespan(application):
        yield application


@pytest.fixture(scope="session")
async def client(app: SecurityMiddleware) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://api"
    ) as c:
        yield c


@pytest.fixture(scope="session")
async def engine(api_settings: ApiSettings) -> AsyncIterator[AsyncEngine]:
    eng = database_engine(
        api_settings,
        api_settings.load_db_password(),
        application_name="payments-it",
        command_timeout=API_COMMAND_TIMEOUT_SECONDS,
    )
    try:
        yield eng
    finally:
        await eng.dispose()


@pytest.fixture(scope="session")
def repo(engine: AsyncEngine) -> PgPaymentRepository:
    return PgPaymentRepository(engine)


@pytest.fixture
async def admin(pg_server: pg.PgServer) -> AsyncIterator[Any]:
    """The test account, for assertions and for staging rows a worker would write."""
    conn = await pg_server.connect()
    try:
        yield conn
    finally:
        await conn.close()


@pytest.fixture(scope="session")
def rabbit_server() -> Iterator[RabbitServer]:
    with rabbit_server_for_session() as server:
        yield server


@pytest.fixture
def vhost(rabbit_server: RabbitServer) -> Iterator[str]:
    name = f"it-{uuid4().hex[:12]}"
    rabbit_server.add_vhost(name)
    try:
        yield name
    finally:
        rabbit_server.delete_vhost(name)


@pytest.fixture
def worker_settings(rabbit_server: RabbitServer, vhost: str) -> WorkerSettings:
    return WorkerSettings(
        app_env=AppEnv.TEST,
        amqp_host=rabbit_server.host,
        amqp_port=rabbit_server.port,
        amqp_vhost=vhost,
        amqp_user=rabbit_server.user,
    )


@pytest.fixture(params=BROKER_OUTAGES)
async def broker_outage(
    request: pytest.FixtureRequest, rabbit_server: RabbitServer, worker_settings: WorkerSettings
) -> AsyncIterator[BrokerOutage]:
    """A broker outage for one client, once through a relay and once (on a Docker host) by
    stopping the broker; see :func:`~tests.integration.rabbit_support.outage_route`."""
    async with outage_route(request.param, rabbit_server, worker_settings) as outage:
        yield outage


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


@pytest.fixture
async def stack(
    pg_server: pg.PgServer, rabbit_server: RabbitServer, vhost: str, tmp_path: Path
) -> AsyncIterator[Stack]:
    """Everything a worker child process needs: own database, own vhost, secret files."""
    async with worker_stack(pg_server, rabbit_server, vhost, tmp_path) as value:
        yield value


@pytest.fixture
async def webhook(stack: Stack, tmp_path: Path) -> AsyncIterator[WebhookMock]:
    """The real webhook mock with the stack's signing key."""
    async with webhook_mock(stack, tmp_path) as mock:
        yield mock


@pytest.fixture
async def barriers() -> AsyncIterator[Barriers]:
    """The parent's end of the test barriers of a worker child (``tests/barriers.py``)."""
    async with barrier_server() as server:
        yield server
