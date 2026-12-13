"""Runtime engine options (spec §2.2, §3.3, §7.3)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr

from payments.db import session
from payments.settings import ApiSettings

pytestmark = pytest.mark.unit

PASSWORD = "0123456789abcdef" * 4


def _settings(tmp_path: Path, **values: Any) -> ApiSettings:
    return ApiSettings(secrets_dir=tmp_path, db_host="db.internal", db_port=6543, **values)


def _engine(settings: ApiSettings) -> Any:
    return session.database_engine(
        settings, SecretStr(PASSWORD), application_name="payments-api", command_timeout=6.0
    )


async def test_pool_follows_the_settings(tmp_path: Path) -> None:
    settings = _settings(
        tmp_path, db_pool_size=7, db_pool_max_overflow=3, db_pool_timeout_seconds=2.5
    )
    engine = _engine(settings)
    try:
        pool: Any = engine.pool
        assert pool.size() == 7
        assert pool._max_overflow == 3
        assert pool._timeout == 2.5
        assert pool._pre_ping is True
        assert pool._recycle == session.POOL_RECYCLE_SECONDS
    finally:
        await engine.dispose()


async def test_defaults_are_the_api_pool_of_the_spec(tmp_path: Path) -> None:
    engine = _engine(_settings(tmp_path))
    try:
        pool: Any = engine.pool
        assert (pool.size(), pool._max_overflow, pool._timeout) == (10, 10, 3.0)
    finally:
        await engine.dispose()


async def test_connects_as_the_service_role_without_leaking(tmp_path: Path) -> None:
    engine = _engine(_settings(tmp_path))
    try:
        url = engine.url
        assert (url.drivername, url.username) == ("postgresql+asyncpg", "payments_api")
        assert (url.host, url.port, url.database) == ("db.internal", 6543, "payments")
        assert PASSWORD not in repr(engine)
        assert PASSWORD not in str(url)
        assert engine.echo is False
        assert engine.sync_engine.hide_parameters is True
    finally:
        await engine.dispose()


def test_driver_options(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_engine(url: object, **kwargs: Any) -> object:
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(session, "create_async_engine", fake_engine)
    _engine(_settings(tmp_path))

    # Role timeouts are not set here (spec §2.2): only the application name.
    assert captured["connect_args"] == {
        "timeout": session.CONNECT_TIMEOUT_SECONDS,
        "command_timeout": 6.0,
        "server_settings": {"application_name": "payments-api"},
    }
    assert captured["isolation_level"] == "READ COMMITTED"
    assert captured["echo_pool"] is False


def test_client_bounds_sit_above_the_role_timeouts() -> None:
    # API role statement_timeout 5 s, worker 10 s; connect within the 3 s pool wait.
    assert session.API_COMMAND_TIMEOUT_SECONDS > 5
    assert session.WORKER_COMMAND_TIMEOUT_SECONDS > 10
    assert session.CONNECT_TIMEOUT_SECONDS <= 3
