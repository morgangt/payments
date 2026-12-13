from __future__ import annotations

import contextlib
import json
import logging
import os
import socket
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from alembic import command
from alembic.runtime.migration import MigrationContext, MigrationInfo
from sqlalchemy.pool import NullPool

from payments.db import migrate
from payments.observability import configure_logging
from payments.settings import ConfigError, MigratorSettings
from tests.migration_support import ALEMBIC_INI, alembic_config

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


# --- the online run of the migrate service ------------------------------------------------


@pytest.fixture
def restore_logging() -> Iterator[None]:
    root = logging.getLogger()
    handlers, level, raise_exceptions = list(root.handlers), root.level, logging.raiseExceptions
    yield
    root.handlers[:] = handlers
    root.setLevel(level)
    logging.raiseExceptions = raise_exceptions


def _closed_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
    return port


def _service_env(monkeypatch: pytest.MonkeyPatch, secrets_dir: Path, port: int) -> None:
    (secrets_dir / "db_migrator_password").write_text(PASSWORD, encoding="utf-8")
    monkeypatch.setenv("SECRETS_DIR", str(secrets_dir))
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_PORT", str(port))


def _entries(out: str) -> list[dict[str, Any]]:
    return [json.loads(line) for line in out.splitlines()]


@pytest.mark.usefixtures("restore_logging")
@pytest.mark.parametrize(
    ("upgrade", "action"), [(True, "migration.applied"), (False, "migration.reverted")]
)
def test_every_revision_is_one_json_line(
    upgrade: bool, action: str, capsys: pytest.CaptureFixture[str]
) -> None:
    configure_logging("migrate")
    step = cast(MigrationInfo, SimpleNamespace(is_upgrade=upgrade, up_revision_id="0001"))
    context = cast(MigrationContext, object())
    # Called the way Alembic calls it: every argument by name.
    migrate.log_version(ctx=context, step=step, heads={"0001"}, run_args={})
    [entry] = _entries(capsys.readouterr().out)
    assert (entry["service"], entry["action"], entry["revision"]) == ("migrate", action, "0001")


@pytest.mark.usefixtures("restore_logging")
def test_alembic_lines_are_held_back(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("migrate")
    # What the runner writes per revision; ``migration.applied`` replaces it.
    logging.getLogger("alembic.runtime.migration").info("Running upgrade  -> 0001, initial")
    assert capsys.readouterr().out == ""


@pytest.mark.usefixtures("restore_logging")
def test_online_run_uses_one_connection_and_disposes_the_engine(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _service_env(monkeypatch, tmp_path, 5432)
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    calls: list[str] = []

    class Connection:
        async def run_sync(self, fn: Any) -> None:
            fn(self)

    class Engine:
        @contextlib.asynccontextmanager
        async def connect(self) -> AsyncIterator[Connection]:
            calls.append("connect")
            yield Connection()
            calls.append("closed")

        async def dispose(self) -> None:
            calls.append("dispose")

    monkeypatch.setattr(migrate, "migration_engine", lambda settings: Engine())

    migrate.run_online(lambda connection: calls.append(type(connection).__name__))

    assert calls == ["connect", "Connection", "closed", "dispose"]
    assert logging.getLogger().level == logging.WARNING
    assert capsys.readouterr().out == ""


@pytest.mark.case("SEC-08")
@pytest.mark.usefixtures("restore_logging")
@pytest.mark.parametrize(
    ("env", "error_type"),
    [
        ({}, "ConnectionRefusedError"),
        ({"DB_PORT": "not-a-port-SECRETVALUE"}, "ValidationError"),
        ({"SECRETS_DIR": "/nonexistent"}, "ConfigError"),
    ],
    ids=["database_down", "bad_setting", "missing_secret"],
)
def test_failed_run_is_one_json_line_and_exit_code_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    env: dict[str, str],
    error_type: str,
) -> None:
    _service_env(monkeypatch, tmp_path, _closed_port())
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    with pytest.raises(SystemExit) as exc:
        migrate.run_online(lambda connection: pytest.fail("connected"))

    assert exc.value.code == 1
    assert exc.value.__suppress_context__ is True
    out = capsys.readouterr().out
    [entry] = _entries(out)
    assert (entry["action"], entry["level"]) == ("migration.failed", "ERROR")
    assert entry["error_type"] == error_type
    assert entry["frames"]
    assert "SECRETVALUE" not in out
    assert PASSWORD not in out


def test_foreign_connection_attribute_is_refused() -> None:
    config = alembic_config()
    config.attributes["connection"] = object()
    with pytest.raises(TypeError, match=r"sync sqlalchemy\.engine\.Connection, got object$"):
        command.upgrade(config, "head")


@pytest.mark.case("SEC-08")
def test_migrate_command_fails_with_json_only(tmp_path: Path) -> None:
    """The ``migrate`` service's own command against a database that is down."""
    (tmp_path / "db_migrator_password").write_text(PASSWORD, encoding="utf-8")
    measured = {name: value for name, value in os.environ.items() if name.startswith("COVERAGE_")}
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(ALEMBIC_INI), "upgrade", "head"],
        env={
            **measured,
            "PATH": os.environ.get("PATH", ""),
            "SECRETS_DIR": str(tmp_path),
            "DB_HOST": "127.0.0.1",
            "DB_PORT": str(_closed_port()),
        },
        capture_output=True,
        timeout=60,
        check=False,
    )

    assert result.returncode == 1
    assert result.stderr == b""
    out = result.stdout.decode()
    assert "Traceback" not in out
    assert [(e["action"], e["error_type"]) for e in _entries(out)] == [
        ("migration.failed", "ConnectionRefusedError")
    ]
