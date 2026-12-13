"""Fixtures of the integration suite: a real PostgreSQL, the real composition root.

Run with ``pytest -m integration`` (Docker required); the default ``pytest tests`` run
deselects these tests.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from payments.api.asgi import build_app
from payments.api.auth import SecurityMiddleware
from payments.db.repo import PgPaymentRepository
from payments.db.session import API_COMMAND_TIMEOUT_SECONDS, database_engine
from payments.domain.constants import AppEnv
from payments.settings import ApiSettings
from tests.integration import pg
from tests.integration.support import API_KEY, lifespan


@pytest.fixture(scope="session")
def secrets_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("secrets")
    path.chmod(0o700)
    return path


@pytest.fixture(scope="session")
async def pg_server(secrets_dir: Path) -> AsyncIterator[pg.PgServer]:
    server = await pg.start(secrets_dir)
    try:
        await pg.bootstrap(server)
        pg.write_secrets(server, API_KEY)
        await pg.alembic(server, "upgrade", "head")
        yield server
    finally:
        await pg.remove(server.container)


def api_settings_for(server: pg.PgServer, **overrides: Any) -> ApiSettings:
    values: dict[str, Any] = {
        "app_env": AppEnv.TEST,
        "db_host": pg.HOST,
        "db_port": server.port,
        "db_name": pg.DB_NAME,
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
    """Superuser connection for assertions and for staging rows a worker would write."""
    conn = await pg_server.connect()
    try:
        yield conn
    finally:
        await conn.close()
