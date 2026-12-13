"""Composition root of the worker process (spec §2.2, §2.3, §5.3, §6.1, §7.3, §8.4).

Started as ``python -m payments.worker.main`` (compose service ``consumer``) or
``payments-worker``. One process holds the single subscriber of ``payments.new``, the Publisher
loop with its LISTEN connection and the heartbeat (§2, §8.1).

**Configuration** — :class:`~payments.settings.WorkerSettings` from the environment, then every
secret file (:meth:`~payments.settings.WorkerSettings.load_secrets`), before anything connects.
A failure is one JSON line ``worker.config_error`` with the error class as ``error_code`` (the
message could quote a value), as ``component`` the name of the first invalid setting when the
settings validation names one, or of the secret file that is missing, unreadable or malformed
(never its value), and exit code 1.

**Start** — :func:`build`, run by :func:`~payments.worker.shutdown.run_worker` after the
SIGTERM/SIGINT handlers are installed and bounded by :data:`START_TIMEOUT_SECONDS`:

1. one pooled engine of the worker role (4 connections, §2.2) shared by the handler storage
   and the outbox store, plus the factory of the dedicated LISTEN connection; nothing connects
   yet, both sides retry a database that is down;
2. the handler: emulator, webhook transport with the URL policy of the settings and the
   decoded signing key, :class:`~payments.application.process_task.ProcessTask`; both come
   from factories, so a test child can run this entry point with another sender or an
   emulator in ``transient`` mode (the mode is a domain constant, replaced only through
   dependency injection, spec §6.2, §8.2);
3. RabbitMQ: a publishing connection of its own, the topology declared on a short-lived
   channel (a mismatch stops the start, §5.1) and again after every reconnect, the
   Publisher's confirmed channel and the quarantine channel on it; then the FastStream broker
   with the one subscription (§6.1), which starts consuming;
4. the heartbeat watches the subscriber (a consumer on an open channel and no pause), the
   Publisher (ticks of its loop) and LISTEN (connected), each with its longest healthy silence.

Every resource is registered for closing as soon as it is open, so a failed or interrupted
start closes exactly what it opened. A failure is the supervisor's ``worker.start_failed``
line (``error_code`` = class name) and exit code 1; a topology problem is logged before that
as ``worker.topology_rejected`` with the queue or exchange as ``component`` and
``precondition_failed`` / ``access_refused`` / ``not_found`` as ``reason``. A signal during the
start is a clean stop with exit code 0.

**Run and stop** — :class:`~payments.worker.shutdown.Supervisor` in the documented order: the
subscriber stops first (``basic.cancel``, then the handler in flight finishes) and is cancelled
after that, the Publisher stops claiming, LISTEN is cancelled, the heartbeat removes its file.
Then the resources close in reverse order of opening: broker (waiting at most
:data:`BROKER_STOP_GRACE_SECONDS` for a handler that outlived the drain; closing its connection
returns that delivery to the queue), quarantine channel, publishing channel, publishing
connection, database pool. The pool keeps :data:`DATABASE_CLOSE_RESERVE_SECONDS` of the common
close budget: a RabbitMQ that does not answer cannot leave it undisposed.

Nothing secret is logged: settings keep secrets in ``SecretStr``, every value read from a
secret file is registered with the log scrubber, and failures are logged by class name only.
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Callable
from typing import Any, Final

from aio_pika.abc import AbstractRobustConnection
from pydantic import ValidationError

from payments.adapters import rabbit
from payments.adapters.gateway import EmulatedGateway
from payments.adapters.http_transport import WebhookTransport
from payments.adapters.rabbit import ConfirmedPublisher, TopologyError
from payments.adapters.signing import decode_secret
from payments.application.ports import PaymentGateway, WebhookSender
from payments.application.process_payment import ProcessPaymentStage
from payments.application.process_task import ProcessTask
from payments.application.send_webhook import SendWebhookStage
from payments.db import listen
from payments.db.listen import OutboxListener, Wakeup, listen_connector
from payments.db.outbox import OutboxStore
from payments.db.session import WORKER_COMMAND_TIMEOUT_SECONDS
from payments.db.worker_storage import PgWorkerStorage, worker_engine
from payments.observability import configure_logging, get_logger
from payments.settings import ConfigError, WorkerSecrets, WorkerSettings
from payments.worker.heartbeat import Heartbeat, max_age
from payments.worker.publisher import (
    PUBLISH_DEADLINE_GRACE_SECONDS,
    STORAGE_BACKOFF_CAP_SECONDS,
    Publisher,
)
from payments.worker.quarantine import Quarantine
from payments.worker.shutdown import ExitCode, Supervisor, run_worker
from payments.worker.subscriber import Subscriber, attach

SERVICE: Final = "worker"
PUBLISHER_CONNECTION_NAME: Final = "payments-worker-publisher"
START_TIMEOUT_SECONDS: Final = 30.0
BROKER_STOP_GRACE_SECONDS: Final = 0.1
DATABASE_CLOSE_RESERVE_SECONDS: Final = 0.5

# A lost LISTEN connection is retried at least every 30 s, each attempt bounded by 5 s.
LISTEN_MAX_SILENCE_SECONDS: Final = listen.RECONNECT_CAP_SECONDS + listen.CONNECT_TIMEOUT_SECONDS
# One Publisher step has up to three statements (claim, closing UPDATE, release).
PUBLISHER_STATEMENTS_PER_STEP: Final = 3
PUBLISHER_SILENCE_MARGIN_SECONDS: Final = 1.0

log = get_logger("payments.worker.main")

type SenderFactory = Callable[[WorkerSettings], WebhookSender]
type GatewayFactory = Callable[[], PaymentGateway]


def publisher_max_silence(settings: WorkerSettings) -> float:
    """The longest gap between two ticks of a healthy Publisher loop (45 s by default).

    One step without a tick is a publish (``PUBLISH_TIMEOUT_SECONDS`` plus the loop's grace),
    up to three statements, each bounded by the client command timeout of the worker role, and
    one storage backoff pause (see :mod:`payments.worker.heartbeat`).
    """
    return (
        settings.publish_timeout_seconds
        + PUBLISH_DEADLINE_GRACE_SECONDS
        + PUBLISHER_STATEMENTS_PER_STEP * WORKER_COMMAND_TIMEOUT_SECONDS
        + STORAGE_BACKOFF_CAP_SECONDS
        + PUBLISHER_SILENCE_MARGIN_SECONDS
    )


def subscriber_max_silence(settings: WorkerSettings) -> float:
    """A few heartbeat intervals: a short pause passes, a lasting one is reported."""
    return max_age(settings.heartbeat_interval_seconds)


def webhook_sender(settings: WorkerSettings) -> WebhookTransport:
    """The outgoing HTTP client: URL policy of the settings, deadlines of §7.2."""
    return WebhookTransport(
        settings.build_url_policy(),
        deadline_seconds=settings.webhook_deadline_seconds,
        connect_timeout_seconds=settings.webhook_connect_seconds,
    )


def _topology_rejected(error: TopologyError) -> None:
    # An operator must act (§5.1): say what and where before the start fails.
    log.error(
        "worker.topology_rejected",
        component=error.component,
        reason=error.code,
        error_code=type(error).__name__,
    )


async def _publishing(
    supervisor: Supervisor, settings: WorkerSettings, secrets: WorkerSecrets
) -> tuple[AbstractRobustConnection, ConfirmedPublisher, Quarantine]:
    """The publishing connection, the declared topology and the two confirmed channels."""
    connection = await rabbit.connect(
        settings, secrets.amqp_password, name=PUBLISHER_CONNECTION_NAME
    )
    supervisor.on_close("publisher_connection", connection.close)
    try:
        await rabbit.declare_topology(connection)
    except TopologyError as error:
        _topology_rejected(error)
        raise
    rabbit.redeclare_on_reconnect(connection)
    confirmed = await ConfirmedPublisher.open(connection, settings.publish_timeout_seconds)
    supervisor.on_close("publisher_channel", confirmed.close)
    quarantine = await Quarantine.open(connection, settings.publish_timeout_seconds)
    supervisor.on_close("quarantine_channel", quarantine.close)
    return connection, confirmed, quarantine


async def _wire(
    supervisor: Supervisor,
    settings: WorkerSettings,
    secrets: WorkerSecrets,
    sender: SenderFactory,
    gateway: GatewayFactory,
) -> None:
    engine = worker_engine(settings, secrets.db_password)
    supervisor.on_close("database", engine.dispose, reserve=DATABASE_CLOSE_RESERVE_SECONDS)
    storage = PgWorkerStorage(engine)
    store = OutboxStore(engine, lease_seconds=settings.outbox_lease_seconds)
    wakeup = Wakeup.from_settings(settings)
    listener = OutboxListener(listen_connector(settings, secrets.db_password), wakeup)

    signing_key = decode_secret(secrets.webhook_key.get_secret_value())
    handle = ProcessTask(
        storage,
        ProcessPaymentStage(storage, gateway()),
        SendWebhookStage(storage, sender(settings), signing_key),
    )

    connection, confirmed, quarantine = await _publishing(supervisor, settings, secrets)
    subscriber = Subscriber(handle, quarantine, storage.probe)
    broker = rabbit.create_broker(settings, secrets.amqp_password)
    consumption = attach(broker, subscriber)
    supervisor.on_close(
        "broker", functools.partial(rabbit.stop_broker, broker, BROKER_STOP_GRACE_SECONDS)
    )
    await broker.start()

    heartbeat = Heartbeat.from_settings(settings)
    heartbeat.register(
        "subscriber",
        subscriber_max_silence(settings),
        probe=lambda: not subscriber.paused and rabbit.subscription_ready(consumption),
    )
    heartbeat.register("publisher", publisher_max_silence(settings))
    heartbeat.register("listen", LISTEN_MAX_SILENCE_SECONDS, probe=lambda: listener.connected)
    publisher = Publisher(
        store,
        confirmed,
        wakeup,
        publish_timeout=settings.publish_timeout_seconds,
        heal_topology=functools.partial(rabbit.declare_topology, connection),
        heartbeat=heartbeat.ticker("publisher"),
    )

    supervisor.add(
        "subscriber",
        functools.partial(subscriber.run, consumption),
        # basic.cancel, then waits for the handler in flight; no resubscription after it
        stop=functools.partial(subscriber.stop, consumption),
        cancel_after_stop=True,  # Subscriber.run only carries out pauses
    )
    supervisor.add("publisher", publisher.run, stop=publisher.request_stop)
    supervisor.add("listen", listener.run)
    supervisor.add("heartbeat", heartbeat.run, stop=heartbeat.stop)


async def build(
    supervisor: Supervisor,
    settings: WorkerSettings,
    secrets: WorkerSecrets,
    *,
    sender: SenderFactory = webhook_sender,
    gateway: GatewayFactory = EmulatedGateway,
) -> None:
    """Open the connections and register components and closers; see the module docstring."""
    async with asyncio.timeout(START_TIMEOUT_SECONDS):
        await _wire(supervisor, settings, secrets, sender, gateway)


def _setting_name(error: Exception) -> str | None:
    """What a configuration error is about: a field or secret file name, never its value.

    The first invalid setting of a validation error, or the secret of a ``ConfigError`` that
    names one (missing, unreadable, malformed).
    """
    if isinstance(error, ConfigError):
        return error.secret
    if not isinstance(error, ValidationError):
        return None
    for detail in error.errors(include_input=False, include_url=False):
        location = detail.get("loc", ())
        if location and isinstance(location[0], str):
            return location[0]
    return None


def _config_error(error: Exception) -> None:
    # One JSON line with the error class instead of a traceback (spec §7.3); the message is
    # not logged, a validation error could quote the offending value.
    fields: dict[str, Any] = {"error_code": type(error).__name__}
    if (name := _setting_name(error)) is not None:
        fields["component"] = name
    log.error("worker.config_error", **fields)


def main(
    *, sender: SenderFactory = webhook_sender, gateway: GatewayFactory = EmulatedGateway
) -> int:
    """Entry point. Returns only on a configuration error; otherwise the process ends in
    :func:`~payments.worker.shutdown.run_worker` with the supervisor's exit code."""
    configure_logging(SERVICE)
    try:
        settings = WorkerSettings()
        secrets = settings.load_secrets()
    except Exception as error:  # noqa: BLE001 - every configuration failure is reported alike
        _config_error(error)
        return int(ExitCode.FAILED)
    configure_logging(SERVICE, settings.log_level)
    return run_worker(
        Supervisor(settings.shutdown_seconds),
        functools.partial(
            build, settings=settings, secrets=secrets, sender=sender, gateway=gateway
        ),
    )


if __name__ == "__main__":
    raise SystemExit(main())
