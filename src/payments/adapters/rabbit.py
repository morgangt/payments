"""RabbitMQ adapter: topology, channels and confirmed publishing (spec §5.1–§5.3, §6.1).

Decisions backed by the integration tests in ``tests/integration`` (plan, spikes 0.1/0.2):

* The single subscription goes through FastStream with ``AckPolicy.MANUAL`` and a raw
  ``RabbitMessage``: nothing is acknowledged or rejected behind the handler's back, an
  exception leaves the delivery unacknowledged, and closing the channel requeues it.
* Publishing goes through aio-pika directly, on a dedicated connection, on channels opened
  with publisher confirms and ``on_return_raises=True``. A FastStream default channel answers
  an unroutable ``mandatory`` publish with the returned message instead of an error, so a
  forgotten flag would turn ``basic.return`` into a silent success.
* The application declares the topology itself (the broker definitions contain no queues),
  before publishing and after every reconnect. Queue arguments are immutable: a mismatch is
  ``PRECONDITION_FAILED``, reported as :class:`TopologyMismatch` and never worked around.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final
from uuid import UUID

import aio_pika
from aio_pika.abc import (
    AbstractChannel,
    AbstractConnection,
    AbstractExchange,
    AbstractQueue,
    AbstractRobustConnection,
    DeliveryMode,
    ExchangeType,
)
from aio_pika.exceptions import (
    AMQPError,
    ChannelInvalidStateError,
    ChannelNotFoundEntity,
    ChannelPreconditionFailed,
    DeliveryError,
    PublishError,
)
from aiormq.exceptions import ChannelAccessRefused
from faststream import AckPolicy
from faststream.rabbit import Channel, RabbitBroker, RabbitMessage, RabbitQueue
from faststream.rabbit.subscriber import RabbitSubscriber
from faststream.security import SASLPlaintext
from pamqp.commands import Basic
from pydantic import SecretStr
from yarl import URL

from payments.domain.constants import MAX_ENVELOPE_BYTES, PREFETCH, TaskKind
from payments.domain.messages import AnyEnvelope, InvalidMessageEnvelope
from payments.observability import broker_logger, get_logger
from payments.settings import WorkerSettings

log = get_logger(__name__)

EXCHANGE_COMMANDS: Final = "payments.commands"
EXCHANGE_DEAD: Final = "payments.dead"
QUEUE_WORK: Final = "payments.new"
QUEUE_DLQ: Final = "payments.dlq"
ROUTING_KEY_WORK: Final = "payments.new"
ROUTING_KEY_DEAD: Final = "payments.failed"

CONTENT_TYPE: Final = "application/json"
REQUEST_ID_HEADER: Final = "x-request-id"
INVALID_MESSAGE_TYPE: Final = "invalid.message"

CONNECT_TIMEOUT_SECONDS: Final = 10.0
RECONNECT_INTERVAL_SECONDS: Final = 2.0
SUBSCRIBER_CONNECTION_NAME: Final = "payments-worker-subscriber"


# --- topology (pure description) ----------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ExchangeSpec:
    name: str
    type: ExchangeType = ExchangeType.DIRECT
    durable: bool = True
    auto_delete: bool = False


@dataclass(frozen=True, slots=True)
class QueueSpec:
    """Durable, non-exclusive, never auto-deleted; no TTL, length limit or dead-lettering."""

    name: str
    arguments: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))
    durable: bool = True
    exclusive: bool = False
    auto_delete: bool = False


@dataclass(frozen=True, slots=True)
class Route:
    exchange: str
    routing_key: str


@dataclass(frozen=True, slots=True)
class Binding:
    queue: str
    route: Route


@dataclass(frozen=True, slots=True)
class Topology:
    exchanges: tuple[ExchangeSpec, ...]
    queues: tuple[QueueSpec, ...]
    bindings: tuple[Binding, ...]

    def queue(self, name: str) -> QueueSpec:
        for spec in self.queues:
            if spec.name == name:
                return spec
        raise KeyError(name)

    def destinations(self, route: Route) -> tuple[str, ...]:
        """Queues a direct publish to ``route`` lands in; empty means ``basic.return``."""
        return tuple(binding.queue for binding in self.bindings if binding.route == route)


WORK_ROUTE: Final = Route(EXCHANGE_COMMANDS, ROUTING_KEY_WORK)
DEAD_ROUTE: Final = Route(EXCHANGE_DEAD, ROUTING_KEY_DEAD)
# invalid.message goes to the same DLQ as dead tasks (spec §6.1).
QUARANTINE_ROUTE: Final = DEAD_ROUTE

TOPOLOGY: Final = Topology(
    exchanges=(ExchangeSpec(EXCHANGE_COMMANDS), ExchangeSpec(EXCHANGE_DEAD)),
    queues=(
        QueueSpec(
            QUEUE_WORK,
            MappingProxyType({"x-queue-type": "classic", "x-single-active-consumer": True}),
        ),
        QueueSpec(QUEUE_DLQ, MappingProxyType({"x-queue-type": "classic"})),
    ),
    bindings=(Binding(QUEUE_WORK, WORK_ROUTE), Binding(QUEUE_DLQ, DEAD_ROUTE)),
)

ROUTES: Final[Mapping[TaskKind, Route]] = MappingProxyType(
    {
        TaskKind.PAYMENT_PROCESS: WORK_ROUTE,
        TaskKind.WEBHOOK_SEND: WORK_ROUTE,
        TaskKind.PAYMENT_DEAD: DEAD_ROUTE,
        TaskKind.WEBHOOK_DEAD: DEAD_ROUTE,
    }
)


def route_for(kind: TaskKind) -> Route:
    """Exchange and routing key of an outbox row of ``kind`` (spec §5.1)."""
    return ROUTES[kind]


# --- messages (spec §5.2, §6.1) -----------------------------------------------------------


class InvalidMessage(ValueError):
    """A message this service must never send (§5.2): refused before anything goes out."""


def _checked_body(body: bytes) -> bytes:
    if len(body) > MAX_ENVELOPE_BYTES:
        raise InvalidMessage("envelope exceeds the message size limit")
    return body


def task_message(envelope: AnyEnvelope, request_id: UUID) -> aio_pika.Message:
    """Persistent AMQP message for an outbox row; the body is the stored canonical envelope."""
    return aio_pika.Message(
        _checked_body(envelope.to_bytes()),
        content_type=CONTENT_TYPE,
        delivery_mode=DeliveryMode.PERSISTENT,
        message_id=envelope.message_id,
        correlation_id=envelope.payment_id,
        type=envelope.kind,
        headers={REQUEST_ID_HEADER: str(request_id)},
    )


def quarantine_message(envelope: InvalidMessageEnvelope) -> aio_pika.Message:
    """``invalid.message``: no correlation id and no headers of the untrusted original."""
    return aio_pika.Message(
        _checked_body(envelope.to_bytes()),
        content_type=CONTENT_TYPE,
        delivery_mode=DeliveryMode.PERSISTENT,
        message_id=envelope.amqp_message_id,
        type=INVALID_MESSAGE_TYPE,
    )


# --- connections --------------------------------------------------------------------------


async def connect(
    settings: WorkerSettings,
    password: SecretStr,
    *,
    name: str,
    connect_timeout: float = CONNECT_TIMEOUT_SECONDS,
    reconnect_interval: float = RECONNECT_INTERVAL_SECONDS,
) -> AbstractRobustConnection:
    """aio-pika connection for publishing; credentials as keywords, never inside a URL."""
    return await aio_pika.connect_robust(
        host=settings.amqp_host,
        port=settings.amqp_port,
        virtualhost=settings.amqp_vhost,
        login=settings.amqp_user,
        password=password.get_secret_value(),
        timeout=connect_timeout,
        reconnect_interval=reconnect_interval,
        client_properties={"connection_name": name},
    )


def create_broker(
    settings: WorkerSettings,
    password: SecretStr,
    *,
    connect_timeout: float = CONNECT_TIMEOUT_SECONDS,
) -> RabbitBroker:
    """FastStream broker for the single subscription (spec §6.1).

    The URL carries no credentials; the JSON logger keeps exception texts out of stdout. The
    connection is named in the management UI like the publishing one, and a broker that
    does not answer fails the connect after ``connect_timeout`` instead of holding the start.
    """
    # FastStream turns ``client_properties`` into URL query keys, and aiormq takes the name
    # only from ``?name=``: a ``connection_name`` property would never reach the broker.
    url = URL(settings.amqp_url()).update_query(name=SUBSCRIBER_CONNECTION_NAME)
    return RabbitBroker(
        str(url),
        security=SASLPlaintext(username=settings.amqp_user, password=password.get_secret_value()),
        timeout=connect_timeout,
        logger=broker_logger(),
        reconnect_interval=RECONNECT_INTERVAL_SECONDS,
        graceful_timeout=settings.shutdown_seconds,
    )


def consumer_channel() -> Channel:
    """Subscription channel: at most :data:`PREFETCH` unacknowledged deliveries."""
    return Channel(prefetch_count=PREFETCH)


def work_queue() -> RabbitQueue:
    """``payments.new`` for ``broker.subscriber``: checked passively, never declared there.

    The topology is declared by :func:`declare_topology`; FastStream declaring it too would
    be a second source of truth for the arguments.
    """
    spec = TOPOLOGY.queue(QUEUE_WORK)
    return RabbitQueue(spec.name, durable=spec.durable, declare=False)


type WorkHandler = Callable[[RabbitMessage], Awaitable[None]]


async def raw_body(message: RabbitMessage) -> bytes:
    """FastStream decoder that never parses: the body stays the delivered bytes.

    FastStream decodes every message before the handler runs, whatever the handler's
    signature, and its default decoder parses ``application/json`` bodies. A malformed body
    with that content type would raise there, outside the handler, and with manual ACK stay
    unacknowledged forever instead of reaching the quarantine logic.
    """
    return bytes(message.body)


def subscribe_work_queue(broker: RabbitBroker, handler: WorkHandler) -> RabbitSubscriber:
    """The one subscription of the worker: ``payments.new``, manual ACK, raw message.

    With ``AckPolicy.MANUAL`` FastStream neither acknowledges nor rejects: a handler that
    returns or raises without settling leaves the delivery unacknowledged until the handler
    settles it or the channel closes (then it is requeued with ``redelivered``). The raw
    ``RabbitMessage`` parameter and the :func:`raw_body` decoder keep the body undecoded, so a
    malformed body still reaches the handler and its quarantine logic. ``no_reply`` disables
    FastStream RPC answers.
    """
    subscriber = broker.subscriber(
        work_queue(),
        ack_policy=AckPolicy.MANUAL,
        channel=consumer_channel(),
        no_reply=True,
        decoder=raw_body,
    )

    # FastStream builds its DI model from the decorated function's signature; a plain
    # function with one resolvable annotation keeps that independent of how ``handler``
    # is written (a bound method, a callable object, string annotations).
    async def consume(message: RabbitMessage) -> None:
        await handler(message)

    subscriber(consume)
    return subscriber


async def stop_broker(broker: RabbitBroker, graceful_seconds: float) -> None:
    """Stop the subscription broker, waiting at most ``graceful_seconds`` for a handler.

    The broker waits for handlers in flight up to its graceful timeout (``SHUTDOWN_SECONDS``),
    which is right for the drain (``RabbitSubscriber.stop``) but not when the worker closes its
    resources: a handler still running then has outlived the drain. With the short wait the
    broker closes its channel and connection, and RabbitMQ requeues the unacknowledged
    delivery with ``redelivered`` (spec §6.1 step 6).

    The timeout lives in FastStream's private configuration (pinned by a unit test). Should
    it move, the broker is still stopped, only with its full graceful wait; the supervisor's
    closer timeout bounds that wait.
    """
    try:
        broker.config.broker_config.graceful_timeout = graceful_seconds
    except AttributeError:
        log.warning("rabbit.broker_stop_unbounded", component="broker", reason="no_config")
    await broker.stop()


def subscription_ready(subscription: RabbitSubscriber) -> bool:
    """A consumer of ``payments.new`` is registered on an open channel (spec §8.1).

    False before the start, after ``stop`` (a pause of the subscriber) and while the robust
    connection is down: the channel then reports closed until aio-pika restores it together
    with the consumer. FastStream keeps the queue object and the consumer tag private; this is
    the one place that reads them, and the integration tests pin the behaviour of the locked
    version.
    """
    queue = subscription._queue_obj
    return (
        subscription.running
        and queue is not None
        and subscription._consumer_tag is not None
        and not queue.channel.is_closed
    )


# --- declaration and verification ---------------------------------------------------------


class TopologyError(RuntimeError):
    """The broker topology is unusable; the worker must not start or publish.

    ``component`` is the exchange or queue name and ``code`` a safe token, both loggable.
    """

    code = "topology_error"

    def __init__(self, component: str, detail: str) -> None:
        super().__init__(f"'{component}' {detail}")
        self.component = component


class TopologyMismatch(TopologyError):
    """An existing exchange or queue has other properties: an operator must act."""

    code = "precondition_failed"


class TopologyDenied(TopologyError):
    """The broker account may not declare or inspect this object."""

    code = "access_refused"


class TopologyMissing(TopologyError):
    """An exchange or queue does not exist."""

    code = "not_found"


async def _close_quietly(channel: AbstractChannel) -> None:
    with contextlib.suppress(AMQPError, ChannelInvalidStateError, OSError):
        await channel.close()


def _translate(exc: AMQPError, component: str) -> TopologyError | None:
    if isinstance(exc, ChannelPreconditionFailed):
        return TopologyMismatch(component, "exists with different properties")
    if isinstance(exc, ChannelAccessRefused):
        return TopologyDenied(component, "is not accessible to this account")
    if isinstance(exc, ChannelNotFoundEntity):
        return TopologyMissing(component, "does not exist")
    return None


async def declare_topology(
    connection: AbstractRobustConnection, topology: Topology = TOPOLOGY
) -> None:
    """Declare exchanges, queues and bindings; idempotent for an identical topology.

    Runs on its own short-lived channel: ``PRECONDITION_FAILED`` closes the channel it
    happened on, and that must not be the subscription or a publishing channel. Nothing is
    registered for automatic restore (``robust=False``): a conflicting object would make
    every reconnect fail; :func:`redeclare_on_reconnect` re-runs this function instead.
    """
    channel = await connection.channel(publisher_confirms=False)
    current = "-"
    try:
        exchanges: dict[str, AbstractExchange] = {}
        for exchange in topology.exchanges:
            current = exchange.name
            exchanges[exchange.name] = await channel.declare_exchange(
                exchange.name,
                exchange.type,
                durable=exchange.durable,
                auto_delete=exchange.auto_delete,
                robust=False,
            )
        queues: dict[str, AbstractQueue] = {}
        for queue in topology.queues:
            current = queue.name
            queues[queue.name] = await channel.declare_queue(
                queue.name,
                durable=queue.durable,
                exclusive=queue.exclusive,
                auto_delete=queue.auto_delete,
                arguments=dict(queue.arguments),
                robust=False,
            )
        for binding in topology.bindings:
            current = binding.queue
            await queues[binding.queue].bind(
                exchanges[binding.route.exchange], binding.route.routing_key
            )
    except AMQPError as exc:
        if (error := _translate(exc, current)) is None:
            raise
        raise error from None
    finally:
        await _close_quietly(channel)
    log.info("rabbit.topology.declared", count=len(topology.queues))


@dataclass(frozen=True, slots=True)
class QueueState:
    name: str
    message_count: int
    consumer_count: int


async def verify_topology(
    connection: AbstractRobustConnection, topology: Topology = TOPOLOGY
) -> dict[str, QueueState]:
    """Passive check that every exchange and queue exists; returns queue depths.

    Passive declarations ignore arguments and AMQP cannot list bindings: arguments are
    enforced by :func:`declare_topology`, routing by ``mandatory`` publishing.
    """
    channel = await connection.channel(publisher_confirms=False)
    current = "-"
    try:
        for exchange in topology.exchanges:
            current = exchange.name
            await channel.declare_exchange(exchange.name, passive=True, robust=False)
        states: dict[str, QueueState] = {}
        for queue in topology.queues:
            current = queue.name
            declared = await channel.declare_queue(queue.name, passive=True, robust=False)
            result = declared.declaration_result
            states[queue.name] = QueueState(
                queue.name, int(result.message_count or 0), int(result.consumer_count or 0)
            )
        return states
    except AMQPError as exc:
        if (error := _translate(exc, current)) is None:
            raise
        raise error from None
    finally:
        await _close_quietly(channel)


def redeclare_on_reconnect(
    connection: AbstractRobustConnection, topology: Topology = TOPOLOGY
) -> None:
    """Declare the topology once after every reconnect of ``connection``.

    aio-pika swallows exceptions of reconnect callbacks, so failures are logged here and not
    retried by this callback. The retry is the Publisher's: a publish answered with
    ``basic.return`` or a missing exchange makes it declare the topology again (rate-limited,
    until it succeeds), so a declaration that failed here heals with the next row. The
    FastStream connection of the subscription needs no callback of its own: the objects live
    on the broker, and the subscription only checks the queue passively.
    """

    async def _redeclare(_connection: object) -> None:
        component = "-"
        try:
            await declare_topology(connection, topology)
            return
        except TopologyError as exc:
            component, code = exc.component, exc.code
        except (AMQPError, ChannelInvalidStateError, OSError, TimeoutError) as exc:
            code = type(exc).__name__
        log.error("rabbit.topology.redeclare_failed", component=component, error_code=code)

    connection.reconnect_callbacks.add(_redeclare)


# --- confirmed publishing (spec §5.3) -----------------------------------------------------


class PublishErrorCode(StrEnum):
    """Safe codes for ``outbox.last_publish_error``; none of them means success."""

    RETURNED = "amqp_returned"
    NACKED = "amqp_nacked"
    TIMEOUT = "amqp_timeout"
    NO_EXCHANGE = "amqp_no_exchange"
    ACCESS_REFUSED = "amqp_access_refused"
    UNAVAILABLE = "amqp_unavailable"


class PublishFailed(Exception):
    """The message is not known to be queued. ``TIMEOUT``/``UNAVAILABLE`` may still be."""

    def __init__(self, code: PublishErrorCode) -> None:
        super().__init__(code.value)
        self.code = code


def _check_message(message: aio_pika.Message) -> None:
    """What every message of this service carries (§5.2); a gap is a bug, never sent."""
    if message.message_id is None:
        raise InvalidMessage("message_id is required to match basic.return")
    if message.delivery_mode != DeliveryMode.PERSISTENT:
        raise InvalidMessage("messages must be persistent")
    if message.content_type != CONTENT_TYPE:
        raise InvalidMessage(f"content_type must be {CONTENT_TYPE}")
    if not message.type:
        raise InvalidMessage("type is required")
    _checked_body(message.body)


class ConfirmedPublisher:
    """One publishing channel: confirms, ``mandatory`` and ``on_return_raises``.

    Success means a ``basic.ack`` without a preceding ``basic.return``. Publishes are
    serialized: aio-pika matches a return to its publish by ``message_id``, so two
    publishes in flight with the same id on one channel would be ambiguous. A message
    without ``message_id``, persistence, the JSON content type or a ``type``, or over the
    size limit, is refused with :class:`InvalidMessage` before anything is sent.
    """

    def __init__(self, channel: AbstractChannel, publish_timeout: float) -> None:
        if publish_timeout <= 0:
            raise ValueError("publish timeout must be positive")
        self._channel = channel
        self._timeout = publish_timeout
        self._lock = asyncio.Lock()

    @classmethod
    async def open(
        cls, connection: AbstractConnection, publish_timeout: float
    ) -> ConfirmedPublisher:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        return cls(channel, publish_timeout)

    @property
    def channel(self) -> AbstractChannel:
        return self._channel

    async def close(self) -> None:
        await _close_quietly(self._channel)

    async def publish(self, route: Route, message: aio_pika.Message) -> None:
        """Publish persistently with ``mandatory``; raise :class:`PublishFailed` otherwise."""
        _check_message(message)
        async with self._lock:
            exchange = await self._channel.get_exchange(route.exchange, ensure=False)
            try:
                result = await exchange.publish(
                    message, route.routing_key, mandatory=True, timeout=self._timeout
                )
            except PublishError:
                raise PublishFailed(PublishErrorCode.RETURNED) from None
            except DeliveryError:
                raise PublishFailed(PublishErrorCode.NACKED) from None
            except TimeoutError:
                raise PublishFailed(PublishErrorCode.TIMEOUT) from None
            except ChannelNotFoundEntity:
                raise PublishFailed(PublishErrorCode.NO_EXCHANGE) from None
            except ChannelAccessRefused:
                # 403: the account may not write to the exchange; an operator must act.
                raise PublishFailed(PublishErrorCode.ACCESS_REFUSED) from None
            except AMQPError, ChannelInvalidStateError, ConnectionError, OSError:
                raise PublishFailed(PublishErrorCode.UNAVAILABLE) from None
        if not isinstance(result, Basic.Ack):
            # A returned message as a result means on_return_raises was off: never success.
            raise PublishFailed(PublishErrorCode.RETURNED)
