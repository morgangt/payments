"""Runtime configuration (spec §7.3, §8.2).

Plain values come from environment variables, secrets from files in ``/run/secrets``. A
configuration error stops the process before it serves traffic. Secret values are kept in
:class:`~pydantic.SecretStr` and never appear in ``repr`` or logs.
"""

from __future__ import annotations

import re
from dataclasses import astuple, dataclass
from pathlib import Path
from typing import Annotated, Any, Final, Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict
from sqlalchemy.engine import URL

from payments.adapters.urlpolicy import PolicyConfigError, UrlPolicy
from payments.domain.constants import AppEnv, WebhookUrlPolicy, url_policy_for
from payments.observability import register_secret

_SECRET_FORMAT = re.compile(r"[0-9a-fA-F]{64}")
# The superusers of the image (postgres) and of the stacks (POSTGRES_USER payments_admin).
_FORBIDDEN_DB_USERS = frozenset({"postgres", "payments_admin", "migrator", "payments_test"})
# The schema owner must not be the superuser, the test role or one of the runtime roles.
_FORBIDDEN_MIGRATOR_USERS = frozenset(
    {"postgres", "payments_admin", "payments_test", "payments_api", "payments_worker"}
)


class ConfigError(RuntimeError):
    """Invalid configuration. The message never contains secret values.

    A pydantic ``ValidationError`` of the settings is different: ``hide_input_in_errors``
    keeps the value out of ``str()`` only, ``errors()`` and ``json()`` still carry it under
    ``input``. Neither is ever logged as is; callers log the exception class or the field
    locations (``errors(include_input=False)``).

    ``secret`` is the name of the secret file a failure is about (never its value), so the log
    can say which one is missing, unreadable or malformed.
    """

    def __init__(self, message: str, *, secret: str | None = None) -> None:
        super().__init__(message)
        self.secret = secret


def read_secret(directory: Path, name: str) -> SecretStr:
    """Read ``directory/name``; trailing whitespace (a stray ``\\n``) is trimmed."""
    path = directory / name
    try:
        value = path.read_text(encoding="utf-8").rstrip()
    except FileNotFoundError:
        raise ConfigError(f"secret '{name}' is missing", secret=name) from None
    except OSError, UnicodeDecodeError:
        raise ConfigError(f"secret '{name}' is unreadable", secret=name) from None
    if not _SECRET_FORMAT.fullmatch(value):
        message = f"secret '{name}' is malformed: expected 64 hex characters"
        raise ConfigError(message, secret=name)
    register_secret(value)
    return SecretStr(value)


@dataclass(frozen=True, slots=True)
class ApiSecrets:
    api_key: SecretStr
    db_password: SecretStr


@dataclass(frozen=True, slots=True)
class WorkerSecrets:
    webhook_key: SecretStr
    db_password: SecretStr
    amqp_password: SecretStr


def _require_distinct(secrets: ApiSecrets | WorkerSecrets) -> None:
    values = [value.get_secret_value().lower() for value in astuple(secrets)]
    if len(set(values)) != len(values):
        raise ConfigError("secrets must be pairwise distinct")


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
    db_pool_timeout_seconds: float = Field(default=3.0, gt=0, le=3)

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

    @field_validator("db_user", check_fields=False)
    @classmethod
    def _no_shared_db_role(cls, value: str) -> str:
        if value in _FORBIDDEN_DB_USERS:
            raise ConfigError("DB_USER must be the service's own role")
        return value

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
    # Loopback unless told otherwise; the container sets API_HOST=0.0.0.0 and the host
    # publishes only 127.0.0.1:8000 (spec §8.1).
    api_host: str = "127.0.0.1"
    api_port: int = Field(default=8000, ge=1, le=65535)

    def load_api_key(self) -> SecretStr:
        return read_secret(self.secrets_dir, "api_key")

    def load_db_password(self) -> SecretStr:
        return read_secret(self.secrets_dir, "db_api_password")

    def load_secrets(self) -> ApiSecrets:
        """Read every secret the API needs; called before serving traffic."""
        secrets = ApiSecrets(self.load_api_key(), self.load_db_password())
        _require_distinct(secrets)
        return secrets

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
    shutdown_seconds: float = Field(default=20.0, gt=0, le=25)  # stop_grace_period is 30 s
    heartbeat_path: Path = Path("/tmp/worker-heartbeat.json")  # noqa: S108 - tmpfs in compose
    heartbeat_interval_seconds: float = Field(default=5.0, gt=0, le=60)

    def load_db_password(self) -> SecretStr:
        return read_secret(self.secrets_dir, "db_worker_password")

    def load_amqp_password(self) -> SecretStr:
        return read_secret(self.secrets_dir, "amqp_password")

    def load_webhook_key(self) -> SecretStr:
        return read_secret(self.secrets_dir, "webhook_key")

    def load_secrets(self) -> WorkerSecrets:
        """Read every secret the worker needs; called before consuming."""
        secrets = WorkerSecrets(
            self.load_webhook_key(), self.load_db_password(), self.load_amqp_password()
        )
        _require_distinct(secrets)
        return secrets

    @field_validator("amqp_user")
    @classmethod
    def _no_guest(cls, value: str) -> str:
        if value == "guest":
            raise ConfigError("AMQP_USER must not be guest")
        return value

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.outbox_lease_seconds < self.publish_timeout_seconds + 10:
            raise ConfigError("OUTBOX_LEASE_SECONDS must be >= PUBLISH_TIMEOUT_SECONDS + 10")
        if self.webhook_connect_seconds >= self.webhook_deadline_seconds:
            raise ConfigError("WEBHOOK_CONNECT_SECONDS must be < WEBHOOK_DEADLINE_SECONDS")
        self.build_url_policy()
        return self

    def amqp_url(self) -> str:
        """Broker URL without credentials; pass login/password to FastStream separately.

        aio-pika ignores ``login``/``password`` when a URL is given: use keyword arguments there.
        """
        from yarl import URL as YURL

        return str(
            YURL.build(
                scheme="amqp",
                host=self.amqp_host,
                port=self.amqp_port,
                path="/" + self.amqp_vhost,
            )
        )


class MigratorSettings(_Base):
    """Connection settings of the one-shot ``migrate`` service (spec §7.3, §8.1).

    Migrations run as the schema owner (role ``migrator``), never as the superuser or as a
    runtime role. Only the DB part of the configuration matters here; the password is read
    from ``db_migrator_password``.
    """

    db_user: str = "migrator"

    # Same name as the base validator: replaces it, because ``migrator`` is the one role that
    # is allowed here while the runtime roles are not.
    @field_validator("db_user")
    @classmethod
    def _no_shared_db_role(cls, value: str) -> str:
        if value in _FORBIDDEN_MIGRATOR_USERS:
            raise ConfigError("DB_USER of migrations must be the schema owner role")
        return value

    def load_db_password(self) -> SecretStr:
        return read_secret(self.secrets_dir, "db_migrator_password")


# Secrets the diagnostics CLI may connect with: its own read-only role or, where a stack has
# none, the role of the container it runs in. Never the schema owner or the superuser.
DIAG_DB_PASSWORD_SECRETS: Final = frozenset(
    {"db_diag_password", "db_worker_password", "db_api_password"}
)
# The roles of the compose stack and the secret of each. Other names (isolated test databases
# use generated ones) may take any of the secrets above.
DIAG_ROLE_SECRETS: Final = {
    "payments_diag": "db_diag_password",
    "payments_worker": "db_worker_password",
    "payments_api": "db_api_password",
}


class DiagSettings(_Base):
    """Connection settings of the diagnostics CLI ``payments.tools.diag`` (spec §6.4, §7.3).

    The CLI runs inside the consumer container but has its own role settings,
    ``DIAG_DB_USER`` and ``DIAG_DB_PASSWORD_SECRET``: the worker's ``DB_USER`` never applies
    to it. By default it connects as the read-only role ``payments_diag`` with
    ``db_diag_password`` (§8.2); compose.yaml mounts that secret into the consumer. A stack
    without that role (compose.test.yaml) sets both explicitly, for example to the worker's
    role and secret. Whatever the role, every query runs in a read-only transaction. The
    broker part is needed only for queue depths. ``WORKER_DB_USER`` names the worker's role:
    only its sessions count as the Publisher's ``LISTEN`` connection.
    """

    diag_db_user: str = "payments_diag"
    diag_db_password_secret: str = "db_diag_password"  # noqa: S105 - a file name, not a value
    worker_db_user: str = "payments_worker"

    amqp_host: str = "rabbitmq"
    amqp_port: int = Field(default=5672, ge=1, le=65535)
    amqp_vhost: str = "payments"
    amqp_user: str = "payments"

    @field_validator("diag_db_user")
    @classmethod
    def _not_owner_or_superuser(cls, value: str) -> str:
        if value in _FORBIDDEN_DB_USERS:
            raise ConfigError("DIAG_DB_USER must not be the schema owner, test or superuser role")
        return value

    @field_validator("diag_db_password_secret")
    @classmethod
    def _known_secret(cls, value: str) -> str:
        if value not in DIAG_DB_PASSWORD_SECRETS:
            allowed = ", ".join(sorted(DIAG_DB_PASSWORD_SECRETS))
            raise ConfigError(f"DIAG_DB_PASSWORD_SECRET must be one of {allowed}")
        return value

    @field_validator("amqp_user")
    @classmethod
    def _no_guest(cls, value: str) -> str:
        if value == "guest":
            raise ConfigError("AMQP_USER must not be guest")
        return value

    @model_validator(mode="after")
    def _paired(self) -> Self:
        # A known role with another role's secret would fail at login at best; refuse it here.
        expected = DIAG_ROLE_SECRETS.get(self.diag_db_user)
        if expected is not None and expected != self.diag_db_password_secret:
            raise ConfigError(
                f"DIAG_DB_USER {self.diag_db_user} goes with DIAG_DB_PASSWORD_SECRET={expected}"
            )
        return self

    def load_db_password(self) -> SecretStr:
        return read_secret(self.secrets_dir, self.diag_db_password_secret)

    def load_amqp_password(self) -> SecretStr:
        return read_secret(self.secrets_dir, "amqp_password")
