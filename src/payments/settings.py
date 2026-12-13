"""Runtime configuration (spec §7.3, §8.2).

Plain values come from environment variables, secrets from files in ``/run/secrets``. A
configuration error stops the process before it serves traffic. Secret values are kept in
:class:`~pydantic.SecretStr` and never appear in ``repr`` or logs.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any, Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict
from sqlalchemy.engine import URL

from payments.adapters.urlpolicy import PolicyConfigError, UrlPolicy
from payments.domain.constants import AppEnv, WebhookUrlPolicy, url_policy_for

MIN_SECRET_LENGTH = 32


class ConfigError(RuntimeError):
    """Invalid configuration. The message never contains secret values."""


def read_secret(directory: Path, name: str) -> SecretStr:
    """Read ``directory/name``; trailing whitespace (a stray ``\\n``) is trimmed."""
    path = directory / name
    try:
        value = path.read_text(encoding="utf-8").rstrip()
    except FileNotFoundError:
        raise ConfigError(f"secret '{name}' is missing") from None
    except OSError, UnicodeDecodeError:
        raise ConfigError(f"secret '{name}' is unreadable") from None
    if len(value) < MIN_SECRET_LENGTH or any(c.isspace() for c in value):
        raise ConfigError(f"secret '{name}' is malformed")
    return SecretStr(value)


class _Base(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="", case_sensitive=False, extra="ignore", frozen=True, hide_input_in_errors=True
    )

    app_env: AppEnv = AppEnv.LOCAL
    log_level: str = Field(default="INFO", pattern=r"^(DEBUG|INFO|WARNING|ERROR)$")
    secrets_dir: Path = Path("/run/secrets")

    db_host: str = "postgres"
    db_port: int = Field(default=5432, ge=1, le=65535)
    db_name: str = "payments"
    db_pool_size: int = Field(default=10, ge=1, le=100)
    db_pool_max_overflow: int = Field(default=10, ge=0, le=100)
    db_pool_timeout_seconds: float = Field(default=3.0, gt=0, le=30)

    webhook_url_policy: WebhookUrlPolicy | None = None
    webhook_allowed_urls: Annotated[tuple[str, ...], NoDecode] = ()

    @field_validator("webhook_allowed_urls", mode="before")
    @classmethod
    def _split_urls(cls, value: Any) -> Any:
        if isinstance(value, str):
            return tuple(item.strip() for item in value.split(",") if item.strip())
        return value

    @property
    def url_policy_mode(self) -> WebhookUrlPolicy:
        return self.webhook_url_policy or url_policy_for(self.app_env)

    def build_url_policy(self) -> UrlPolicy:
        try:
            return UrlPolicy(self.url_policy_mode, self.app_env, self.webhook_allowed_urls)
        except PolicyConfigError as exc:
            raise ConfigError(str(exc)) from None

    def database_url(self, user: str, password: SecretStr) -> URL:
        return URL.create(
            "postgresql+asyncpg",
            username=user,
            password=password.get_secret_value(),
            host=self.db_host,
            port=self.db_port,
            database=self.db_name,
        )


class ApiSettings(_Base):
    db_user: str = "payments_api"

    def load_api_key(self) -> SecretStr:
        return read_secret(self.secrets_dir, "api_key")

    def load_db_password(self) -> SecretStr:
        return read_secret(self.secrets_dir, "db_api_password")

    @model_validator(mode="after")
    def _check(self) -> Self:
        self.build_url_policy()
        return self


class WorkerSettings(_Base):
    db_user: str = "payments_worker"
    db_pool_size: int = Field(default=4, ge=1, le=100)
    db_pool_max_overflow: int = Field(default=0, ge=0, le=100)

    amqp_host: str = "rabbitmq"
    amqp_port: int = Field(default=5672, ge=1, le=65535)
    amqp_vhost: str = "payments"
    amqp_user: str = "payments"

    outbox_poll_ms: int = Field(default=250, ge=10, le=60_000)
    outbox_lease_seconds: int = Field(default=30, ge=1, le=3600)
    publish_timeout_seconds: float = Field(default=5.0, gt=0, le=60)
    webhook_deadline_seconds: float = Field(default=5.0, gt=0, le=60)
    webhook_connect_seconds: float = Field(default=2.0, gt=0, le=60)
    shutdown_seconds: float = Field(default=20.0, gt=0, le=300)
    heartbeat_path: Path = Path("/tmp/worker-heartbeat.json")  # noqa: S108 - tmpfs in compose
    heartbeat_interval_seconds: float = Field(default=5.0, gt=0, le=60)

    def load_db_password(self) -> SecretStr:
        return read_secret(self.secrets_dir, "db_worker_password")

    def load_amqp_password(self) -> SecretStr:
        return read_secret(self.secrets_dir, "amqp_password")

    def load_webhook_key(self) -> SecretStr:
        return read_secret(self.secrets_dir, "webhook_key")

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.outbox_lease_seconds < self.publish_timeout_seconds + 10:
            raise ConfigError("OUTBOX_LEASE_SECONDS must be >= PUBLISH_TIMEOUT_SECONDS + 10")
        if self.webhook_connect_seconds >= self.webhook_deadline_seconds:
            raise ConfigError("WEBHOOK_CONNECT_SECONDS must be < WEBHOOK_DEADLINE_SECONDS")
        self.build_url_policy()
        return self

    def amqp_url(self, password: SecretStr) -> str:
        from yarl import URL as YURL

        return str(
            YURL.build(
                scheme="amqp",
                user=self.amqp_user,
                password=password.get_secret_value(),
                host=self.amqp_host,
                port=self.amqp_port,
                path="/" + self.amqp_vhost,
            )
        )
