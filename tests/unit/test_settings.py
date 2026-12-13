from __future__ import annotations

from pathlib import Path

import pytest

from payments.settings import (
    ApiSettings,
    ConfigError,
    MigratorSettings,
    WorkerSettings,
    read_secret,
)

pytestmark = pytest.mark.unit

SECRETS = {
    "api_key": "a" * 64,
    "webhook_key": "b" * 64,
    "db_api_password": "c" * 64,
    "db_worker_password": "d" * 64,
    "amqp_password": "e" * 64,
}


@pytest.fixture
def secrets_dir(tmp_path: Path) -> Path:
    for name, value in SECRETS.items():
        (tmp_path / name).write_text(value, encoding="utf-8")
    return tmp_path


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "APP_ENV",
        "WEBHOOK_URL_POLICY",
        "WEBHOOK_ALLOWED_URLS",
        "OUTBOX_LEASE_SECONDS",
        "PUBLISH_TIMEOUT_SECONDS",
        "WEBHOOK_CONNECT_SECONDS",
        "WEBHOOK_DEADLINE_SECONDS",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.mark.case("SEC-09")
def test_secret_trailing_newline_trimmed(tmp_path: Path) -> None:
    (tmp_path / "api_key").write_text("a" * 64 + "\n", encoding="utf-8")
    assert read_secret(tmp_path, "api_key").get_secret_value() == "a" * 64


@pytest.mark.case("SEC-09")
@pytest.mark.parametrize(
    "content",
    ["", "short", "a" * 63, "a" * 65, "g" * 64, "a" * 31 + " " + "a" * 32, "ж" * 64, "a" * 200],
)
def test_malformed_secret_blocks_start(tmp_path: Path, content: str) -> None:
    (tmp_path / "api_key").write_text(content, encoding="utf-8")
    with pytest.raises(ConfigError, match="malformed") as exc:
        read_secret(tmp_path, "api_key")
    assert content[:8] not in str(exc.value) or not content
    assert exc.value.secret == "api_key"


@pytest.mark.case("SEC-09")
def test_missing_and_unreadable_secret(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="missing") as missing:
        read_secret(tmp_path, "api_key")
    (tmp_path / "api_key").write_bytes(b"\xff\xfe" * 40)
    with pytest.raises(ConfigError, match="unreadable") as unreadable:
        read_secret(tmp_path, "api_key")
    assert missing.value.secret == unreadable.value.secret == "api_key"  # the name, for the log
    assert ConfigError("AMQP_USER must not be guest").secret is None


def test_defaults_match_spec(secrets_dir: Path) -> None:
    api = ApiSettings(secrets_dir=secrets_dir)
    worker = WorkerSettings(secrets_dir=secrets_dir)
    assert (api.db_pool_size, api.db_pool_max_overflow, api.db_pool_timeout_seconds) == (10, 10, 3)
    assert (worker.db_pool_size, worker.db_pool_max_overflow) == (4, 0)
    assert (worker.outbox_poll_ms, worker.outbox_lease_seconds) == (250, 30)
    assert worker.publish_timeout_seconds == 5
    assert (worker.webhook_deadline_seconds, worker.webhook_connect_seconds) == (5, 2)
    assert worker.shutdown_seconds == 20
    assert api.load_api_key().get_secret_value() == SECRETS["api_key"]
    assert worker.load_webhook_key().get_secret_value() == SECRETS["webhook_key"]
    assert worker.load_amqp_password().get_secret_value() == SECRETS["amqp_password"]
    assert api.load_db_password().get_secret_value() == SECRETS["db_api_password"]
    assert worker.load_db_password().get_secret_value() == SECRETS["db_worker_password"]


def test_urls_never_print_passwords(secrets_dir: Path) -> None:
    api = ApiSettings(secrets_dir=secrets_dir)
    url = api.database_url(api.db_user, api.load_db_password())
    assert SECRETS["db_api_password"] not in repr(url)
    assert SECRETS["db_api_password"] not in str(url)
    assert url.render_as_string(hide_password=False).count(SECRETS["db_api_password"]) == 1
    worker = WorkerSettings(secrets_dir=secrets_dir)
    assert worker.amqp_url() == "amqp://rabbitmq:5672/payments"


@pytest.mark.case("SEC-09")
def test_load_secrets_reads_everything_eagerly(secrets_dir: Path) -> None:
    api = ApiSettings(secrets_dir=secrets_dir).load_secrets()
    worker = WorkerSettings(secrets_dir=secrets_dir).load_secrets()
    assert api.api_key.get_secret_value() == SECRETS["api_key"]
    assert worker.amqp_password.get_secret_value() == SECRETS["amqp_password"]
    assert SECRETS["api_key"] not in repr(api)
    assert SECRETS["webhook_key"] not in repr(worker)
    (secrets_dir / "webhook_key").unlink()
    with pytest.raises(ConfigError, match="webhook_key"):
        WorkerSettings(secrets_dir=secrets_dir).load_secrets()


@pytest.mark.case("SEC-09")
@pytest.mark.parametrize(
    ("settings_cls", "first", "second"),
    [
        (ApiSettings, "api_key", "db_api_password"),
        (WorkerSettings, "webhook_key", "db_worker_password"),
        (WorkerSettings, "amqp_password", "db_worker_password"),
        (WorkerSettings, "webhook_key", "amqp_password"),
    ],
)
def test_equal_secrets_block_start(
    secrets_dir: Path,
    settings_cls: type[ApiSettings] | type[WorkerSettings],
    first: str,
    second: str,
) -> None:
    (secrets_dir / second).write_text(SECRETS[first].upper(), encoding="utf-8")
    with pytest.raises(ConfigError, match="distinct") as exc:
        settings_cls(secrets_dir=secrets_dir).load_secrets()
    assert SECRETS[first] not in str(exc.value).lower()


@pytest.mark.case("SEC-08")
def test_read_secrets_are_scrubbed_from_logs(
    secrets_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    import logging

    from payments.observability import JsonFormatter, get_logger

    password = WorkerSettings(secrets_dir=secrets_dir).load_amqp_password().get_secret_value()
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter("t"))
    logger = logging.getLogger("payments.test.scrub")
    logger.addHandler(handler)
    try:
        get_logger("payments.test.scrub").error("x", reason=password)
    finally:
        logger.removeHandler(handler)
    err = capsys.readouterr().err
    assert password not in err
    assert "[redacted]" in err


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("DB_USER", "postgres"),
        ("DB_USER", "payments_admin"),
        ("DB_USER", "migrator"),
        ("AMQP_USER", "guest"),
    ],
)
def test_shared_or_default_accounts_rejected(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch, variable: str, value: str
) -> None:
    monkeypatch.setenv(variable, value)
    with pytest.raises(ConfigError):
        WorkerSettings(secrets_dir=secrets_dir)


@pytest.mark.parametrize(
    ("variable", "value"), [("DB_POOL_TIMEOUT_SECONDS", "3.5"), ("SHUTDOWN_SECONDS", "26")]
)
def test_limits_from_spec(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch, variable: str, value: str
) -> None:
    from pydantic import ValidationError

    monkeypatch.setenv(variable, value)
    with pytest.raises(ValidationError):
        WorkerSettings(secrets_dir=secrets_dir)


def test_lease_must_cover_publish_timeout(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OUTBOX_LEASE_SECONDS", "14")
    monkeypatch.setenv("PUBLISH_TIMEOUT_SECONDS", "5")
    with pytest.raises(ConfigError, match="OUTBOX_LEASE_SECONDS"):
        WorkerSettings(secrets_dir=secrets_dir)
    monkeypatch.setenv("OUTBOX_LEASE_SECONDS", "15")
    assert WorkerSettings(secrets_dir=secrets_dir).outbox_lease_seconds == 15


def test_connect_timeout_within_deadline(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WEBHOOK_CONNECT_SECONDS", "5")
    with pytest.raises(ConfigError, match="WEBHOOK_CONNECT_SECONDS"):
        WorkerSettings(secrets_dir=secrets_dir)


@pytest.mark.case("SEC-10")
@pytest.mark.parametrize("settings_cls", [ApiSettings, WorkerSettings])
def test_production_rejects_any_public(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch, settings_cls: type
) -> None:
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("WEBHOOK_URL_POLICY", "any_public")
    monkeypatch.setenv("WEBHOOK_ALLOWED_URLS", "https://hooks.example.com/p")
    with pytest.raises(ConfigError, match="production"):
        settings_cls(secrets_dir=secrets_dir)


@pytest.mark.parametrize("settings_cls", [ApiSettings, WorkerSettings])
def test_production_requires_allowlist(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch, settings_cls: type
) -> None:
    monkeypatch.setenv("APP_ENV", "production")
    with pytest.raises(ConfigError, match="WEBHOOK_ALLOWED_URLS"):
        settings_cls(secrets_dir=secrets_dir)
    monkeypatch.setenv(
        "WEBHOOK_ALLOWED_URLS", " https://a.example.com/p , https://b.example.com/q "
    )
    settings = settings_cls(secrets_dir=secrets_dir)
    assert settings.webhook_allowed_urls == ("https://a.example.com/p", "https://b.example.com/q")
    assert settings.build_url_policy().allowed_urls == frozenset(settings.webhook_allowed_urls)


def test_invalid_values_do_not_echo_input(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pydantic import ValidationError

    monkeypatch.setenv("DB_PORT", "not-a-port-SECRETVALUE")
    with pytest.raises(ValidationError) as exc:
        ApiSettings(secrets_dir=secrets_dir)
    assert "SECRETVALUE" not in str(exc.value)
    assert "SECRETVALUE" not in repr(exc.value)


def test_validation_error_details_still_carry_the_input(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Why ConfigError's contract says never to log errors() or json(): hide_input_in_errors
    # covers str() only. If pydantic ever changes this, the note can go.
    from pydantic import ValidationError

    monkeypatch.setenv("DB_PORT", "not-a-port-SECRETVALUE")
    with pytest.raises(ValidationError) as exc:
        ApiSettings(secrets_dir=secrets_dir)
    assert "SECRETVALUE" in str(exc.value.errors())
    assert "SECRETVALUE" in exc.value.json()
    safe = exc.value.errors(include_input=False, include_url=False)
    assert "SECRETVALUE" not in str(safe)
    assert [error["loc"] for error in safe] == [("db_port",)]


MIGRATOR_PASSWORD = "f" * 64


@pytest.fixture
def migrator_secrets(tmp_path: Path) -> Path:
    (tmp_path / "db_migrator_password").write_text(MIGRATOR_PASSWORD + "\n", encoding="utf-8")
    return tmp_path


def test_migrator_connects_as_schema_owner(migrator_secrets: Path) -> None:
    settings = MigratorSettings(secrets_dir=migrator_secrets)
    assert settings.db_user == "migrator"
    assert (settings.db_host, settings.db_port, settings.db_name) == ("postgres", 5432, "payments")
    password = settings.load_db_password()
    assert password.get_secret_value() == MIGRATOR_PASSWORD
    url = settings.database_url(settings.db_user, password)
    assert MIGRATOR_PASSWORD not in str(url)
    assert MIGRATOR_PASSWORD not in repr(settings)
    assert url.username == "migrator"


def test_migrator_needs_only_its_own_secret(
    migrator_secrets: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # No webhook configuration is validated for migrations, even in production.
    monkeypatch.setenv("APP_ENV", "production")
    assert MigratorSettings(secrets_dir=migrator_secrets).load_db_password()


@pytest.mark.case("SEC-09")
@pytest.mark.parametrize("content", [None, "", "f" * 63, "z" * 64])
def test_migrator_secret_missing_or_malformed(tmp_path: Path, content: str | None) -> None:
    if content is not None:
        (tmp_path / "db_migrator_password").write_text(content, encoding="utf-8")
    settings = MigratorSettings(secrets_dir=tmp_path)
    with pytest.raises(ConfigError, match="db_migrator_password"):
        settings.load_db_password()


@pytest.mark.parametrize(
    "user", ["postgres", "payments_admin", "payments_api", "payments_worker", "payments_test"]
)
def test_migrator_rejects_superuser_runtime_and_test_roles(
    migrator_secrets: Path, monkeypatch: pytest.MonkeyPatch, user: str
) -> None:
    monkeypatch.setenv("DB_USER", user)
    with pytest.raises(ConfigError, match="schema owner"):
        MigratorSettings(secrets_dir=migrator_secrets)


def test_migrator_role_can_be_renamed(
    migrator_secrets: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DB_USER", "payments_owner")
    assert MigratorSettings(secrets_dir=migrator_secrets).db_user == "payments_owner"


@pytest.mark.parametrize("settings_cls", [ApiSettings, WorkerSettings])
def test_runtime_settings_still_reject_migrator(
    secrets_dir: Path, monkeypatch: pytest.MonkeyPatch, settings_cls: type
) -> None:
    """The migrator's own validator does not leak into the runtime settings."""
    monkeypatch.setenv("DB_USER", "migrator")
    with pytest.raises(ConfigError, match="service's own role"):
        settings_cls(secrets_dir=secrets_dir)
