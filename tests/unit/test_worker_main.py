"""Composition root of the worker with fake connections (spec §2.2, §5.1, §7.3, §8.4).

Every network edge of :mod:`payments.worker.main` is replaced: the engine, the LISTEN
connection, the publishing connection and its channels, the FastStream broker and the
subscription. The components themselves are the real ones (subscriber, Publisher loop over a
fake store, listener, heartbeat, supervisor), so the order of start and stop, the closers and
the heartbeat file are what the process does. The process itself, against PostgreSQL and
RabbitMQ, is in ``tests/integration/test_worker_process.py``.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import json
import logging
import os
import secrets
import socket
import subprocess
import sys
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel, SecretStr, ValidationError, model_validator

from payments.adapters import rabbit
from payments.adapters.gateway import EmulatedGateway
from payments.adapters.http_transport import WebhookTransport
from payments.adapters.rabbit import TopologyMismatch
from payments.application.ports import WebhookSender
from payments.db import listen
from payments.domain.constants import AppEnv, GatewayFailureMode, WebhookUrlPolicy
from payments.observability import JsonFormatter, configure_logging
from payments.settings import ConfigError, WorkerSecrets, WorkerSettings
from payments.tools.health import check_worker
from payments.worker import main
from payments.worker.heartbeat import max_age
from payments.worker.publisher import PUBLISH_DEADLINE_GRACE_SECONDS, STORAGE_BACKOFF_CAP_SECONDS
from payments.worker.quarantine import Quarantine
from payments.worker.shutdown import ExitCode, Supervisor, run_supervised

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
WEBHOOK_KEY = secrets.token_hex(32)
DB_PASSWORD = secrets.token_hex(32)
AMQP_PASSWORD = secrets.token_hex(32)
SECRET_VALUES = (WEBHOOK_KEY, DB_PASSWORD, AMQP_PASSWORD)
# The worker role's statement_timeout (spec §2.2).
STATEMENT_TIMEOUT_SECONDS = 10.0
HEARTBEAT_INTERVAL = 0.05


def worker_secrets() -> WorkerSecrets:
    return WorkerSecrets(SecretStr(WEBHOOK_KEY), SecretStr(DB_PASSWORD), SecretStr(AMQP_PASSWORD))


def write_secrets(directory: Path) -> Path:
    for name, value in {
        "webhook_key": WEBHOOK_KEY,
        "db_worker_password": DB_PASSWORD,
        "amqp_password": AMQP_PASSWORD,
    }.items():
        (directory / name).write_text(value, encoding="utf-8")
    return directory


# --- fakes of the network edges -----------------------------------------------------------


@dataclass
class World:
    """Records what the worker opened, started, stopped and closed, in order."""

    events: list[str] = field(default_factory=list)
    fail: dict[str, BaseException] = field(default_factory=dict)
    hang: set[str] = field(default_factory=set)
    on_hang: Callable[[], None] | None = None
    settings_seen: list[WorkerSettings] = field(default_factory=list)
    passwords_seen: list[str] = field(default_factory=list)
    connection: FakeConnection | None = None
    consumption: FakeConsumption | None = None

    async def step(self, name: str) -> None:
        self.events.append(name)
        if name in self.hang:
            if self.on_hang is not None:
                self.on_hang()
            await asyncio.Event().wait()
        if name in self.fail:
            raise self.fail[name]

    def record(self, name: str) -> None:
        self.events.append(name)


@dataclass
class FakeEngine:
    world: World

    async def dispose(self) -> None:
        self.world.record("database.close")


@dataclass
class FakeConnection:
    world: World
    reconnect_declared: bool = False

    async def close(self) -> None:
        self.world.record("publisher_connection.close")


@dataclass
class FakeChannel:
    world: World
    name: str

    async def close(self) -> None:
        self.world.record(f"{self.name}.close")

    async def publish(self, route: object, message: object) -> None:
        raise AssertionError("nothing is due")


class FakeStore:
    """The outbox store: nothing is ever due."""

    def __init__(self, engine: FakeEngine, *, lease_seconds: int) -> None:
        self.engine = engine
        self.lease_seconds = lease_seconds

    async def claim_next(self) -> None:
        return None


@dataclass
class FakeListenConnection:
    closed: bool = False

    async def add_listener(self, channel: str, callback: Callable[..., object]) -> None:
        assert channel == listen.CHANNEL

    def add_termination_listener(self, callback: Callable[..., object]) -> None:
        return None

    async def fetchval(self, query: str, *args: Any) -> Any:
        return 1

    async def close(self) -> None:
        self.closed = True

    def terminate(self) -> None:
        self.closed = True

    def is_closed(self) -> bool:
        return self.closed


@dataclass
class FakeConsumption:
    world: World
    running: bool = False

    async def start(self) -> None:
        self.world.record("subscription.start")
        self.running = True

    async def stop(self) -> None:
        self.world.record("subscription.stop")
        self.running = False


@dataclass
class FakeBroker:
    world: World
    consumption: FakeConsumption

    async def start(self) -> None:
        await self.world.step("broker.start")
        self.consumption.running = True


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    world = World()

    def engine(settings: WorkerSettings, password: SecretStr) -> FakeEngine:
        world.settings_seen.append(settings)
        world.passwords_seen.append(password.get_secret_value())
        world.record("database.open")
        return FakeEngine(world)

    def connector(settings: WorkerSettings, password: SecretStr) -> Callable[..., Any]:
        world.passwords_seen.append(password.get_secret_value())

        async def connect() -> FakeListenConnection:
            return FakeListenConnection()

        return connect

    async def connect(settings: WorkerSettings, password: SecretStr, *, name: str) -> Any:
        assert name == main.PUBLISHER_CONNECTION_NAME
        world.passwords_seen.append(password.get_secret_value())
        await world.step("publisher_connection.open")
        world.connection = FakeConnection(world)
        return world.connection

    async def declare(connection: FakeConnection) -> None:
        await world.step("topology.declare")

    def redeclare(connection: FakeConnection) -> None:
        connection.reconnect_declared = True

    async def open_channel(connection: FakeConnection, publish_timeout: float) -> FakeChannel:
        await world.step("publisher_channel.open")
        return FakeChannel(world, "publisher_channel")

    async def open_quarantine(connection: FakeConnection, publish_timeout: float) -> FakeChannel:
        await world.step("quarantine_channel.open")
        return FakeChannel(world, "quarantine_channel")

    consumption = world.consumption = FakeConsumption(world)

    def create_broker(settings: WorkerSettings, password: SecretStr) -> FakeBroker:
        world.passwords_seen.append(password.get_secret_value())
        world.record("broker.create")
        return FakeBroker(world, consumption)

    def attach(broker: FakeBroker, subscriber: Any) -> FakeConsumption:
        world.record("subscription.attach")
        return broker.consumption

    async def stop_broker(broker: FakeBroker, graceful_seconds: float) -> None:
        assert graceful_seconds == main.BROKER_STOP_GRACE_SECONDS
        world.record("broker.close")
        broker.consumption.running = False

    monkeypatch.setattr(main, "worker_engine", engine)
    monkeypatch.setattr(main, "listen_connector", connector)
    monkeypatch.setattr(main, "OutboxStore", FakeStore)
    monkeypatch.setattr(main, "attach", attach)
    monkeypatch.setattr(rabbit, "connect", connect)
    monkeypatch.setattr(rabbit, "declare_topology", declare)
    monkeypatch.setattr(rabbit, "redeclare_on_reconnect", redeclare)
    monkeypatch.setattr(rabbit, "create_broker", create_broker)
    monkeypatch.setattr(rabbit, "stop_broker", stop_broker)
    monkeypatch.setattr(
        rabbit, "subscription_ready", lambda subscription: bool(subscription.running)
    )
    monkeypatch.setattr(rabbit.ConfirmedPublisher, "open", open_channel)
    monkeypatch.setattr(Quarantine, "open", open_quarantine)
    return world


@pytest.fixture
def settings(tmp_path: Path) -> WorkerSettings:
    return WorkerSettings(
        app_env=AppEnv.TEST,
        secrets_dir=tmp_path,
        heartbeat_path=tmp_path / "heartbeat.json",
        heartbeat_interval_seconds=HEARTBEAT_INTERVAL,
        outbox_poll_ms=20,
        shutdown_seconds=1.0,
    )


@pytest.fixture
def logs(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.INFO)
    return caplog


def logged(caplog: pytest.LogCaptureFixture, action: str) -> list[dict[str, Any]]:
    return [
        dict(getattr(record, "fields", {}))
        for record in caplog.records
        if record.getMessage() == action
    ]


OPENED = [
    "database.open",
    "publisher_connection.open",
    "topology.declare",
    "publisher_channel.open",
    "quarantine_channel.open",
    "broker.create",
    "subscription.attach",
    "broker.start",
]
CLOSED = [
    "broker.close",
    "quarantine_channel.close",
    "publisher_channel.close",
    "publisher_connection.close",
    "database.close",
]


def run_build(settings: WorkerSettings, *, supervisor: Supervisor | None = None) -> int:
    """The real entry sequence without ``os._exit``: signals, build, supervise, teardown."""
    target = supervisor if supervisor is not None else Supervisor(settings.shutdown_seconds)
    return run_supervised(
        target, functools.partial(main.build, settings=settings, secrets=worker_secrets())
    )


# --- limits ---------------------------------------------------------------------------------


def test_publisher_silence_covers_its_longest_step() -> None:
    settings = WorkerSettings()
    longest_step = (
        settings.publish_timeout_seconds
        + PUBLISH_DEADLINE_GRACE_SECONDS
        + 3 * STATEMENT_TIMEOUT_SECONDS
        + STORAGE_BACKOFF_CAP_SECONDS
    )
    assert main.publisher_max_silence(settings) == 45.0
    assert main.publisher_max_silence(settings) > longest_step


@pytest.mark.parametrize("timeout", [0.5, 5.0, 20.0, 60.0])
def test_publisher_silence_grows_with_the_publish_timeout(timeout: float) -> None:
    settings = WorkerSettings(publish_timeout_seconds=timeout, outbox_lease_seconds=3600)
    assert main.publisher_max_silence(settings) - timeout == pytest.approx(40.0)


@pytest.mark.parametrize("interval", [0.05, 5.0, 60.0])
def test_subscriber_silence_is_a_few_heartbeat_intervals(interval: float) -> None:
    settings = WorkerSettings(heartbeat_interval_seconds=interval)
    assert main.subscriber_max_silence(settings) == max_age(interval)


def test_listen_silence_covers_one_reconnect() -> None:
    assert listen.reconnect_delay(100) < main.LISTEN_MAX_SILENCE_SECONDS
    assert main.LISTEN_MAX_SILENCE_SECONDS >= (
        listen.RECONNECT_CAP_SECONDS + listen.CONNECT_TIMEOUT_SECONDS
    )


def test_webhook_sender_uses_the_settings() -> None:
    settings = WorkerSettings(webhook_deadline_seconds=4.0, webhook_connect_seconds=1.5)
    sender = main.webhook_sender(settings)
    assert isinstance(sender, WebhookTransport)
    assert (sender.deadline_seconds, sender.connect_timeout_seconds) == (4.0, 1.5)


@pytest.mark.parametrize(
    ("env", "policy"),
    [(AppEnv.TEST, WebhookUrlPolicy.ANY_PUBLIC), (AppEnv.LOCAL, WebhookUrlPolicy.ANY_PUBLIC)],
)
def test_webhook_sender_follows_the_url_policy(env: AppEnv, policy: WebhookUrlPolicy) -> None:
    sender = main.webhook_sender(WorkerSettings(app_env=env))
    assert sender._policy.mode is policy


def test_production_sender_has_the_allowlist() -> None:
    url = "https://hooks.example.com/payments"
    sender = main.webhook_sender(
        WorkerSettings(app_env=AppEnv.PRODUCTION, webhook_allowed_urls=(url,))
    )
    assert sender._policy.mode is WebhookUrlPolicy.ALLOWLIST
    assert sender._policy.allowed_urls == frozenset({url})


@pytest.mark.parametrize("entry", [main.main, main.build])
def test_production_entry_uses_the_emulator_with_its_constant_mode(entry: Any) -> None:
    """Only a test passes another gateway; the process itself never does (spec §6.2, §8.2)."""
    defaults = {
        name: parameter.default for name, parameter in inspect.signature(entry).parameters.items()
    }
    assert defaults["gateway"] is EmulatedGateway
    assert defaults["sender"] is main.webhook_sender
    assert EmulatedGateway().mode is GatewayFailureMode.DECLINED


# --- start and stop ----------------------------------------------------------------------


@pytest.mark.case("OPS-07")
async def test_start_order_heartbeat_and_stop_order(
    world: World, settings: WorkerSettings, logs: pytest.LogCaptureFixture
) -> None:
    supervisor = Supervisor(settings.shutdown_seconds)
    await main.build(supervisor, settings, worker_secrets())
    assert world.events == OPENED
    # The pool keeps its share of the close budget whatever the broker closers take.
    reserves = {closer.name: closer.reserve for closer in supervisor._closers}
    assert reserves.pop("database") == main.DATABASE_CLOSE_RESERVE_SECONDS
    assert set(reserves.values()) == {0.0}
    assert world.connection is not None and world.connection.reconnect_declared
    # One engine for the handler and the outbox store; the worker role everywhere.
    assert world.settings_seen == [settings]
    assert set(world.passwords_seen) == {DB_PASSWORD, AMQP_PASSWORD}

    running = asyncio.create_task(supervisor.run())
    deadline = asyncio.get_running_loop().time() + 10
    while not check_worker(settings.heartbeat_path, HEARTBEAT_INTERVAL).healthy:
        assert asyncio.get_running_loop().time() < deadline, "heartbeat never became fresh"
        await asyncio.sleep(HEARTBEAT_INTERVAL)
    world.events.clear()

    supervisor.request_stop("SIGTERM")
    assert await running is ExitCode.OK

    # The subscription stops first; the resources close in reverse order of opening.
    assert world.events == ["subscription.stop", *CLOSED]
    assert not settings.heartbeat_path.exists()
    stopped = [fields["component"] for fields in logged(logs, "worker.component_stopped")]
    assert set(stopped) == {"publisher", "heartbeat"}
    cancelled = [fields["component"] for fields in logged(logs, "worker.component_cancelled")]
    assert set(cancelled) == {"subscriber", "listen"}
    assert logged(logs, "worker.component_failed") == []


async def wait_health(settings: WorkerSettings, *, healthy: bool) -> str:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 10
    while True:
        verdict = check_worker(settings.heartbeat_path, HEARTBEAT_INTERVAL)
        if verdict.healthy is healthy:
            return verdict.message
        assert loop.time() < deadline, verdict.message
        await asyncio.sleep(HEARTBEAT_INTERVAL)


@pytest.mark.case("OPS-09")
async def test_heartbeat_reports_a_subscription_that_is_not_consuming(
    world: World, settings: WorkerSettings
) -> None:
    supervisor = Supervisor(settings.shutdown_seconds)
    await main.build(supervisor, settings, worker_secrets())
    running = asyncio.create_task(supervisor.run())
    try:
        await wait_health(settings, healthy=True)
        assert world.consumption is not None
        world.consumption.running = False  # e.g. the channel was lost with the connection
        assert await wait_health(settings, healthy=False) == "worker: stalled: subscriber"
        world.consumption.running = True  # aio-pika restored it
        await wait_health(settings, healthy=True)
    finally:
        supervisor.request_stop("SIGTERM")
        assert await running is ExitCode.OK


# --- failed and interrupted starts -----------------------------------------------------------


@pytest.mark.parametrize(
    "case",
    [
        ("publisher_connection.open", ConnectionRefusedError(), ["database.close"]),
        ("topology.declare", TopologyMismatch(rabbit.QUEUE_WORK, "exists"), CLOSED[3:]),
        ("publisher_channel.open", OSError(), CLOSED[3:]),
        ("quarantine_channel.open", TimeoutError(), CLOSED[2:]),
        ("broker.start", ConnectionResetError(), CLOSED),
    ],
    ids=["connect", "topology", "publisher_channel", "quarantine_channel", "broker"],
)
def test_failed_start_closes_what_it_opened(
    world: World,
    settings: WorkerSettings,
    logs: pytest.LogCaptureFixture,
    case: tuple[str, BaseException, list[str]],
) -> None:
    step, error, closed = case
    world.fail[step] = error

    assert run_build(settings) == ExitCode.FAILED

    opened = OPENED[: OPENED.index(step) + 1]
    assert world.events == [*opened, *closed]
    [failure] = logged(logs, "worker.start_failed")
    assert failure["error_code"] == type(error).__name__
    assert logged(logs, "worker.started") == []
    assert not settings.heartbeat_path.exists()


@pytest.mark.case("MQ-01")
def test_topology_mismatch_names_the_queue(
    world: World, settings: WorkerSettings, logs: pytest.LogCaptureFixture
) -> None:
    world.fail["topology.declare"] = TopologyMismatch(rabbit.QUEUE_WORK, "exists")

    assert run_build(settings) == ExitCode.FAILED

    assert logged(logs, "worker.topology_rejected") == [
        {
            "component": rabbit.QUEUE_WORK,
            "reason": "precondition_failed",
            "error_code": "TopologyMismatch",
        }
    ]
    [failure] = logged(logs, "worker.start_failed")
    assert failure["error_code"] == "TopologyMismatch"


def test_start_that_does_not_finish_in_time_fails(
    world: World,
    settings: WorkerSettings,
    logs: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "START_TIMEOUT_SECONDS", 0.05)
    world.hang.add("broker.start")

    assert run_build(settings) == ExitCode.FAILED

    assert world.events == OPENED + CLOSED
    [failure] = logged(logs, "worker.start_failed")
    assert failure["error_code"] == "TimeoutError"


def test_signal_during_the_start_is_a_clean_stop(
    world: World, settings: WorkerSettings, logs: pytest.LogCaptureFixture
) -> None:
    supervisor = Supervisor(settings.shutdown_seconds)
    world.hang.add("publisher_channel.open")
    world.on_hang = functools.partial(supervisor.request_stop, "SIGTERM")

    assert run_build(settings, supervisor=supervisor) == ExitCode.OK

    assert world.events == [*OPENED[:4], *CLOSED[3:]]
    assert logged(logs, "worker.start_failed") == []
    assert logged(logs, "worker.started") == []


@pytest.mark.usefixtures("restore_logging")
def test_secret_in_an_error_message_never_reaches_the_log(
    world: World, settings: WorkerSettings, capsys: pytest.CaptureFixture[str]
) -> None:
    world.fail["publisher_connection.open"] = ConnectionError(
        f"amqp://payments:{AMQP_PASSWORD}@rabbitmq/payments"
    )
    configure_logging(main.SERVICE)

    assert run_build(settings) == ExitCode.FAILED

    out = capsys.readouterr()
    assert out.err == ""
    entries = [json.loads(line) for line in out.out.splitlines()]
    assert {entry["service"] for entry in entries} == {"worker"}
    assert ("worker.start_failed", "ConnectionError") in {
        (entry["action"], entry.get("error_code")) for entry in entries
    }
    for value in SECRET_VALUES:
        assert value not in out.out


# --- main() ---------------------------------------------------------------------------------


@pytest.fixture
def restore_logging() -> Iterator[None]:
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


@pytest.fixture
def environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    prefixes = ("DB_", "AMQP_", "APP_", "LOG_", "WEBHOOK_", "SHUTDOWN_", "OUTBOX_", "HEARTBEAT_")
    for name in list(os.environ):
        if name.upper().startswith(prefixes):
            monkeypatch.delenv(name)
    monkeypatch.setenv("SECRETS_DIR", str(tmp_path))
    return tmp_path


@pytest.mark.usefixtures("restore_logging")
def test_main_hands_the_build_to_the_entry_helper(
    environment: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_secrets(environment)
    monkeypatch.setenv("SHUTDOWN_SECONDS", "7")
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    captured: dict[str, Any] = {}

    def run_worker(supervisor: Supervisor, build: Any) -> None:
        captured.update(supervisor=supervisor, build=build)

    monkeypatch.setattr(main, "run_worker", run_worker)

    def sender(settings: WorkerSettings) -> WebhookSender:
        return main.webhook_sender(settings)

    def gateway() -> EmulatedGateway:
        return EmulatedGateway(mode=GatewayFailureMode.TRANSIENT)

    main.main(sender=sender, gateway=gateway)

    assert captured["supervisor"].shutdown_seconds == 7.0
    build = captured["build"]
    assert build.func is main.build
    assert build.keywords["sender"] is sender
    assert build.keywords["gateway"] is gateway
    assert build.keywords["settings"].shutdown_seconds == 7.0
    loaded: WorkerSecrets = build.keywords["secrets"]
    assert loaded.webhook_key.get_secret_value() == WEBHOOK_KEY
    root = logging.getLogger()
    assert root.level == logging.WARNING
    assert [type(handler.formatter) for handler in root.handlers] == [JsonFormatter]


@pytest.mark.usefixtures("restore_logging")
@pytest.mark.parametrize(
    "case",
    [
        ({}, False, "ConfigError", "webhook_key"),  # the first secret read; its name only
        ({"AMQP_PORT": "70000"}, True, "ValidationError", "amqp_port"),
        ({"AMQP_USER": "guest"}, True, "ConfigError", None),
        ({"APP_ENV": "production"}, True, "ConfigError", None),
    ],
    ids=["missing_secrets", "bad_port", "guest", "production_without_allowlist"],
)
def test_main_reports_a_configuration_error_in_one_json_line(
    environment: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    case: tuple[dict[str, str], bool, str, str | None],
) -> None:
    env, files, error_code, component = case
    if files:
        write_secrets(environment)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(main, "run_worker", lambda *a, **kw: pytest.fail("worker started"))

    assert main.main() == ExitCode.FAILED

    [line] = capsys.readouterr().out.splitlines()
    entry = json.loads(line)
    assert (entry["action"], entry["error_code"]) == ("worker.config_error", error_code)
    assert entry.get("component") == component  # the setting's name, never its value
    assert "70000" not in line


class _WholeModel(BaseModel):
    port: int = 1

    @model_validator(mode="after")
    def _reject(self) -> _WholeModel:
        raise ValueError("rejected as a whole")


def _validation_error(**values: object) -> ValidationError:
    with pytest.raises(ValidationError) as caught:
        _WholeModel.model_validate(values)
    return caught.value


def test_setting_name_is_the_first_named_field_only() -> None:
    assert main._setting_name(_validation_error(port="x")) == "port"
    assert main._setting_name(_validation_error()) is None  # no field to name
    assert main._setting_name(RuntimeError("not a validation error")) is None
    assert main._setting_name(ConfigError("secret 'x' is missing", secret="x")) == "x"
    assert main._setting_name(ConfigError("AMQP_USER must not be guest")) is None


@pytest.mark.usefixtures("restore_logging")
@pytest.mark.parametrize(
    "content",
    [b"", b"tooshortsecret", b"\xff\xfe" * 40],
    ids=["empty", "malformed", "unreadable"],
)
def test_main_names_the_secret_it_rejects_never_its_value(
    environment: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    content: bytes,
) -> None:
    write_secrets(environment)
    (environment / "db_worker_password").write_bytes(content)
    monkeypatch.setattr(main, "run_worker", lambda *a, **kw: pytest.fail("worker started"))

    assert main.main() == ExitCode.FAILED

    [line] = capsys.readouterr().out.splitlines()
    entry = json.loads(line)
    assert (entry["action"], entry["error_code"], entry["component"]) == (
        "worker.config_error",
        "ConfigError",
        "db_worker_password",
    )
    for value in (WEBHOOK_KEY, DB_PASSWORD, AMQP_PASSWORD, "tooshortsecret"):
        assert value not in line


@pytest.mark.usefixtures("restore_logging")
def test_main_rejects_equal_secrets(
    environment: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    write_secrets(environment)
    (environment / "amqp_password").write_text(DB_PASSWORD, encoding="utf-8")
    monkeypatch.setattr(main, "run_worker", lambda *a, **kw: pytest.fail("worker started"))

    assert main.main() == ExitCode.FAILED

    out = capsys.readouterr().out
    assert json.loads(out)["error_code"] == "ConfigError"
    assert DB_PASSWORD not in out


# --- the process ------------------------------------------------------------------------------


THIRD_PARTY_KEYS = {"ts", "level", "service", "logger", "action", "error_type", "frames"}


def _closed_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
        return port


def _run_process(env: dict[str, str]) -> subprocess.CompletedProcess[bytes]:
    measured = {name: value for name, value in os.environ.items() if name.startswith("COVERAGE_")}
    return subprocess.run(
        [sys.executable, "-m", "payments.worker.main"],
        env={**measured, "PATH": os.environ.get("PATH", ""), **env},
        capture_output=True,
        timeout=60,
        check=False,
        cwd=ROOT,
    )


@pytest.mark.parametrize(
    ("files", "env", "action", "error_code"),
    [
        (False, {}, "worker.config_error", "ConfigError"),
        (True, {"OUTBOX_LEASE_SECONDS": "5"}, "worker.config_error", "ConfigError"),
        (True, {}, "worker.start_failed", "AMQPConnectionError"),
    ],
    ids=["missing_secret", "lease_too_short", "broker_unreachable"],
)
def test_process_start_failure_is_json_without_traceback(
    tmp_path: Path, files: bool, env: dict[str, str], action: str, error_code: str
) -> None:
    if files:
        write_secrets(tmp_path)
    result = _run_process(
        {
            "SECRETS_DIR": str(tmp_path),
            "APP_ENV": "test",
            "DB_HOST": "127.0.0.1",
            "DB_PORT": str(_closed_port()),
            "AMQP_HOST": "127.0.0.1",
            "AMQP_PORT": str(_closed_port()),
            "HEARTBEAT_PATH": str(tmp_path / "heartbeat.json"),
            **env,
        }
    )

    assert result.returncode == 1
    assert result.stderr == b""
    out = result.stdout.decode()
    entries = [json.loads(line) for line in out.splitlines()]
    # Library records (aiormq reports the refused connection) are reduced to their logger.
    assert all(set(e) <= THIRD_PARTY_KEYS for e in entries if e["action"] == "thirdparty.log")
    ours = [e for e in entries if e["action"] != "thirdparty.log"]
    errors = [(e["action"], e.get("error_code")) for e in ours if e["level"] == "ERROR"]
    assert errors == [(action, error_code)]
    assert "Traceback" not in out
    for value in SECRET_VALUES:
        assert value not in out
    assert not (tmp_path / "heartbeat.json").exists()
