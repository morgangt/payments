"""Composition root and process entry point of the API, without a database."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from uvicorn.importer import import_from_string

from payments.api import __main__ as entry
from payments.api import asgi
from payments.api.auth import SecurityMiddleware
from payments.db import session
from payments.observability import JsonFormatter, configure_logging
from payments.settings import ApiSettings, ConfigError
from tests.integration.support import lifespan

pytestmark = pytest.mark.unit

API_KEY = secrets.token_hex(32)
DB_PASSWORD = secrets.token_hex(32)


@pytest.fixture
def secrets_dir(tmp_path: Path) -> Path:
    (tmp_path / "api_key").write_text(API_KEY, encoding="utf-8")
    (tmp_path / "db_api_password").write_text(DB_PASSWORD, encoding="utf-8")
    return tmp_path


@pytest.fixture
def restore_logging() -> Any:
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


async def _closed_port() -> int:
    server = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    port: int = server.sockets[0].getsockname()[1]
    server.close()
    await server.wait_closed()
    return port


async def test_starts_without_a_database_and_reports_not_ready(secrets_dir: Path) -> None:
    settings = ApiSettings(
        secrets_dir=secrets_dir, db_host="127.0.0.1", db_port=await _closed_port()
    )
    app = asgi.build_app(settings)
    assert isinstance(app, SecurityMiddleware)
    auth = {"X-API-Key": API_KEY}

    async with (
        lifespan(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api") as c,
    ):
        live = await c.get("/health/live", headers=auth)
        ready = await c.get("/health/ready", headers=auth)
        unauthorized = await c.get("/health/live")

    assert live.status_code == 200
    assert ready.status_code == 503
    assert ready.headers["Retry-After"] == "2"
    assert unauthorized.status_code == 401


async def test_lifespan_disposes_the_engine(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    disposed: list[bool] = []

    class Engine:
        async def dispose(self) -> None:
            disposed.append(True)

    def spy(*args: Any, **kwargs: Any) -> Engine:
        return Engine()

    monkeypatch.setattr(asgi, "database_engine", spy)
    app = asgi.build_app(ApiSettings(secrets_dir=secrets_dir))

    async with lifespan(app):
        assert disposed == []
    assert disposed == [True]


def test_engine_uses_the_api_identity(secrets_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake(settings: ApiSettings, password: Any, **kwargs: Any) -> Any:
        captured.update(kwargs, user=settings.db_user, password=password.get_secret_value())
        return object()

    monkeypatch.setattr(asgi, "database_engine", fake)
    asgi.build_app(ApiSettings(secrets_dir=secrets_dir))

    assert captured == {
        "application_name": "payments-api",
        "command_timeout": session.API_COMMAND_TIMEOUT_SECONDS,
        "user": "payments_api",
        "password": DB_PASSWORD,
    }


def test_missing_secret_stops_the_start(tmp_path: Path) -> None:
    (tmp_path / "api_key").write_text(API_KEY, encoding="utf-8")
    with pytest.raises(ConfigError, match="db_api_password"):
        asgi.build_app(ApiSettings(secrets_dir=tmp_path))


@pytest.mark.usefixtures("restore_logging")
def test_factory_reads_the_environment_and_logs_json(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SECRETS_DIR", str(secrets_dir))
    monkeypatch.setenv("LOG_LEVEL", "WARNING")

    app = asgi.create()

    assert isinstance(app, SecurityMiddleware)
    root = logging.getLogger()
    assert root.level == logging.WARNING
    assert [type(h.formatter) for h in root.handlers] == [JsonFormatter]


@pytest.mark.usefixtures("restore_logging")
def test_factory_exits_with_one_json_line_on_a_config_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))
    logging.getLogger().handlers.clear()

    with pytest.raises(SystemExit) as exc:
        asgi.create()

    assert exc.value.code == 1
    assert exc.value.__suppress_context__ is True
    assert [type(h.formatter) for h in logging.getLogger().handlers] == [JsonFormatter]
    [line] = capsys.readouterr().out.splitlines()
    entry = json.loads(line)
    assert (entry["action"], entry["error_code"]) == ("api.config_error", "ConfigError")


@pytest.mark.usefixtures("restore_logging")
def test_invalid_settings_exit_before_uvicorn(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(uvicorn, "run", lambda *a, **kw: pytest.fail("uvicorn started"))
    monkeypatch.setenv("DB_PORT", "not-a-port")

    with pytest.raises(SystemExit) as exc:
        entry.main()

    assert exc.value.code == 1


@pytest.mark.parametrize(
    ("env", "error_code"),
    [({"DB_PORT": "70000"}, "ValidationError"), ({}, "ConfigError")],
    ids=["bad_db_port", "missing_secret"],
)
def test_process_start_failure_is_json_without_traceback(
    tmp_path: Path, env: dict[str, str], error_code: str
) -> None:
    # Nothing of the developer's environment reaches the child except coverage's own
    # variables: the entry point is measured in the child process (test plan §9.1).
    measured = {name: value for name, value in os.environ.items() if name.startswith("COVERAGE_")}
    result = subprocess.run(
        [sys.executable, "-m", "payments.api"],
        env={
            **measured,
            "PATH": os.environ.get("PATH", ""),
            "SECRETS_DIR": str(tmp_path),
            **env,
        },
        capture_output=True,
        timeout=60,
        check=False,
    )

    assert result.returncode == 1
    assert result.stderr == b""
    lines = result.stdout.decode().splitlines()
    entries = [json.loads(line) for line in lines]
    assert [(e["action"], e["error_code"]) for e in entries] == [("api.config_error", error_code)]
    assert "Traceback" not in result.stdout.decode()
    assert "70000" not in result.stdout.decode()


@pytest.mark.usefixtures("restore_logging")
def test_main_runs_uvicorn_without_its_log_config(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    monkeypatch.setattr(uvicorn, "run", lambda *a, **kw: calls.append((a, kw)))
    monkeypatch.setenv("SECRETS_DIR", str(secrets_dir))
    monkeypatch.setenv("API_HOST", "127.0.0.1")
    monkeypatch.setenv("API_PORT", "8123")

    entry.main()

    [(args, kwargs)] = calls
    [app] = args
    assert isinstance(app, SecurityMiddleware)
    assert kwargs == {
        "host": "127.0.0.1",
        "port": 8123,
        "log_config": None,
        "access_log": False,
        "server_header": False,
        "proxy_headers": False,
        "lifespan": "on",
    }


def test_default_bind_is_loopback(monkeypatch: pytest.MonkeyPatch) -> None:
    # The container opts in with API_HOST=0.0.0.0; a bare start never listens on every interface.
    for name in ("API_HOST", "API_PORT"):
        monkeypatch.delenv(name, raising=False)
    settings = ApiSettings()
    assert (settings.api_host, settings.api_port) == ("127.0.0.1", 8000)


@pytest.mark.usefixtures("restore_logging")
def test_main_reads_the_configuration_once(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loaded: list[ApiSettings] = []
    configured: list[str] = []

    class Counted(ApiSettings):
        def model_post_init(self, context: Any, /) -> None:
            loaded.append(self)

    def configure(service: str, level: str = "INFO") -> None:
        configured.append(level)
        configure_logging(service, level)

    def run(app: Any, **kwargs: Any) -> None:
        # What uvicorn does before serving: a factory is imported and called.
        if kwargs.get("factory"):
            import_from_string(app)()

    monkeypatch.setattr(asgi, "ApiSettings", Counted)
    monkeypatch.setattr(asgi, "configure_logging", configure)
    monkeypatch.setattr(uvicorn, "run", run)
    monkeypatch.setenv("SECRETS_DIR", str(secrets_dir))
    monkeypatch.setenv("LOG_LEVEL", "WARNING")

    entry.main()

    assert len(loaded) == 1
    # JSON from the first line on, then the configured level: once each.
    assert configured == ["INFO", "WARNING"]


@pytest.mark.usefixtures("restore_logging")
def test_main_exits_on_a_bad_secret_before_uvicorn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(uvicorn, "run", lambda *a, **kw: pytest.fail("uvicorn started"))
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))

    with pytest.raises(SystemExit) as exc:
        entry.main()

    assert exc.value.code == 1
    [line] = capsys.readouterr().out.splitlines()
    assert json.loads(line)["error_code"] == "ConfigError"
