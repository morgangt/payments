from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy.pool import NullPool

from payments.db import migrate
from payments.settings import ConfigError, MigratorSettings

pytestmark = pytest.mark.unit

PASSWORD = "0123456789abcdef" * 4


@pytest.fixture
def settings(tmp_path: Path) -> MigratorSettings:
    (tmp_path / "db_migrator_password").write_text(PASSWORD, encoding="utf-8")
    return MigratorSettings(secrets_dir=tmp_path, db_host="db.internal", db_port=6543)


async def test_engine_uses_schema_owner_over_asyncpg(settings: MigratorSettings) -> None:
    engine = migrate.migration_engine(settings)
    try:
        url = engine.url
        assert (url.drivername, url.username) == ("postgresql+asyncpg", "migrator")
        assert (url.host, url.port, url.database) == ("db.internal", 6543, "payments")
        assert url.password == PASSWORD
        assert isinstance(engine.pool, NullPool)
    finally:
        await engine.dispose()


async def test_engine_hides_password_and_sql_parameters(settings: MigratorSettings) -> None:
    engine = migrate.migration_engine(settings)
    try:
        assert PASSWORD not in repr(engine)
        assert PASSWORD not in str(engine.url)
        assert engine.sync_engine.hide_parameters is True
        assert engine.echo is False
    finally:
        await engine.dispose()


def test_session_settings(settings: MigratorSettings, monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_engine(url: object, **kwargs: Any) -> object:
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(migrate, "create_async_engine", fake_engine)
    migrate.migration_engine(settings)
    assert captured["connect_args"] == {
        "server_settings": {
            "application_name": "payments-migrate",
            "lock_timeout": "5s",
            "timezone": "UTC",
        }
    }


def test_engine_requires_the_migrator_secret(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="db_migrator_password"):
        migrate.migration_engine(MigratorSettings(secrets_dir=tmp_path))
