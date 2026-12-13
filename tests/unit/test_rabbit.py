from __future__ import annotations

import asyncio
import json
import logging
from types import MappingProxyType
from typing import Any
from uuid import UUID, uuid7

import aio_pika
import aiormq
import pytest
from aio_pika.abc import DeliveryMode, ExchangeType
from aiormq.abc import DeliveredMessage
from aiormq.exceptions import (
    AMQPConnectionError,
    ChannelAccessRefused,
    ChannelInvalidStateError,
    ChannelNotFoundEntity,
    ChannelPreconditionFailed,
    ConnectionClosed,
    DeliveryError,
    DuplicateConsumerTag,
    PublishError,
)
from faststream import AckPolicy
from faststream.rabbit import RabbitBroker, RabbitMessage
from hypothesis import given
from hypothesis import strategies as st
from pamqp.commands import Basic, Queue
from pamqp.header import ContentHeader
from pydantic import SecretStr
from yarl import URL

from payments.adapters import rabbit
from payments.adapters.rabbit import (
    TOPOLOGY,
    ConfirmedPublisher,
    PublishErrorCode,
    PublishFailed,
    Route,
    TopologyDenied,
    TopologyMismatch,
    TopologyMissing,
)
from payments.domain.constants import (
    MAX_ENVELOPE_BYTES,
    PREFETCH,
    AppEnv,
    QuarantineReason,
    TaskKind,
)
from payments.domain.messages import (
    AnyEnvelope,
    InvalidMessageEnvelope,
    body_sha256,
    build_envelope,
    parse_work_envelope,
)
from payments.settings import WorkerSettings

pytestmark = pytest.mark.unit

FORBIDDEN_QUEUE_ARGUMENTS = {
    "x-message-ttl",
    "x-expires",
    "x-max-length",
    "x-max-length-bytes",
    "x-overflow",
    "x-dead-letter-exchange",
    "x-dead-letter-routing-key",
    "x-max-priority",
    "x-queue-mode",
}
WORK_KINDS = (TaskKind.PAYMENT_PROCESS, TaskKind.WEBHOOK_SEND)
DEAD_KINDS = (TaskKind.PAYMENT_DEAD, TaskKind.WEBHOOK_DEAD)


def _envelope(
    kind: TaskKind, message_id: UUID | None = None, payment_id: UUID | None = None
) -> AnyEnvelope:
    extra: dict[str, str] = {}
    if kind in {TaskKind.WEBHOOK_SEND, TaskKind.WEBHOOK_DEAD}:
        extra["event_id"] = str(uuid7())
    if kind is TaskKind.PAYMENT_DEAD:
        extra |= {"reason": "processing_exhausted", "source_message_id": str(uuid7())}
    if kind is TaskKind.WEBHOOK_DEAD:
        extra |= {"reason": "timeout", "source_message_id": str(uuid7())}
    return build_envelope(
        kind=kind,
        message_id=str(message_id or uuid7()),
        payment_id=str(payment_id or uuid7()),
        attempt=3 if kind in DEAD_KINDS else 1,
        **extra,
    )


# --- topology -----------------------------------------------------------------------------


@pytest.mark.case("MQ-01")
def test_exchanges_are_durable_direct() -> None:
    assert [e.name for e in TOPOLOGY.exchanges] == ["payments.commands", "payments.dead"]
    for exchange in TOPOLOGY.exchanges:
        assert exchange.type is ExchangeType.DIRECT
        assert exchange.durable
        assert not exchange.auto_delete


@pytest.mark.case("MQ-01")
def test_queues_are_durable_classic_and_never_expire() -> None:
    assert [q.name for q in TOPOLOGY.queues] == ["payments.new", "payments.dlq"]
    for queue in TOPOLOGY.queues:
        assert queue.durable
        assert not queue.exclusive
        assert not queue.auto_delete
        assert queue.arguments["x-queue-type"] == "classic"
        assert not FORBIDDEN_QUEUE_ARGUMENTS & set(queue.arguments)


@pytest.mark.case("MQ-01")
def test_only_the_work_queue_has_single_active_consumer() -> None:
    assert TOPOLOGY.queue("payments.new").arguments == {
        "x-queue-type": "classic",
        "x-single-active-consumer": True,
    }
    assert TOPOLOGY.queue("payments.dlq").arguments == {"x-queue-type": "classic"}


def test_queue_arguments_are_read_only() -> None:
    arguments = TOPOLOGY.queue("payments.new").arguments
    assert isinstance(arguments, MappingProxyType)
    with pytest.raises(TypeError):
        arguments["x-message-ttl"] = 1  # type: ignore[index]


def test_unknown_queue() -> None:
    with pytest.raises(KeyError):
        TOPOLOGY.queue("payments.other")


@pytest.mark.case("MQ-01")
def test_bindings() -> None:
    assert [(b.route.exchange, b.queue, b.route.routing_key) for b in TOPOLOGY.bindings] == [
        ("payments.commands", "payments.new", "payments.new"),
        ("payments.dead", "payments.dlq", "payments.failed"),
    ]
    exchanges = {e.name for e in TOPOLOGY.exchanges}
    queues = {q.name for q in TOPOLOGY.queues}
    for binding in TOPOLOGY.bindings:
        assert binding.route.exchange in exchanges
        assert binding.queue in queues


@pytest.mark.case("MQ-02")
@pytest.mark.parametrize("kind", WORK_KINDS)
def test_work_kinds_route_to_the_work_queue(kind: TaskKind) -> None:
    assert rabbit.route_for(kind) == Route("payments.commands", "payments.new")
    assert TOPOLOGY.destinations(rabbit.route_for(kind)) == ("payments.new",)


@pytest.mark.case("MQ-02")
@pytest.mark.parametrize("kind", DEAD_KINDS)
def test_dead_kinds_route_to_the_dlq(kind: TaskKind) -> None:
    assert rabbit.route_for(kind) == Route("payments.dead", "payments.failed")
    assert TOPOLOGY.destinations(rabbit.route_for(kind)) == ("payments.dlq",)


@pytest.mark.case("MQ-02")
def test_every_kind_and_quarantine_has_exactly_one_destination() -> None:
    assert set(rabbit.ROUTES) == set(TaskKind)
    for route in [*rabbit.ROUTES.values(), rabbit.QUARANTINE_ROUTE]:
        assert len(TOPOLOGY.destinations(route)) == 1
    assert TOPOLOGY.destinations(rabbit.QUARANTINE_ROUTE) == ("payments.dlq",)


@given(exchange=st.text(max_size=20), key=st.text(max_size=20))
def test_unbound_routes_have_no_destination(exchange: str, key: str) -> None:
    route = Route(exchange, key)
    bound = {binding.route for binding in TOPOLOGY.bindings}
    assert (TOPOLOGY.destinations(route) == ()) is (route not in bound)


# --- messages -----------------------------------------------------------------------------


@pytest.mark.case("MQ-02")
@given(
    kind=st.sampled_from(list(TaskKind)),
    message_id=st.uuids(),
    payment_id=st.uuids(),
    request_id=st.uuids(),
)
def test_task_message_properties(
    kind: TaskKind, message_id: UUID, payment_id: UUID, request_id: UUID
) -> None:
    envelope = _envelope(kind, message_id, payment_id)
    message = rabbit.task_message(envelope, request_id)
    assert message.delivery_mode == DeliveryMode.PERSISTENT
    assert message.content_type == "application/json"
    assert message.message_id == str(message_id)
    assert message.correlation_id == str(payment_id)
    assert message.type == kind.value
    assert message.headers == {"x-request-id": str(request_id)}
    assert message.body == envelope.to_bytes()
    assert json.loads(message.body) == envelope.model_dump(mode="json")


@pytest.mark.case("MQ-02")
@pytest.mark.parametrize("kind", WORK_KINDS)
def test_work_message_body_passes_consumer_validation(kind: TaskKind) -> None:
    envelope = _envelope(kind)
    assert parse_work_envelope(rabbit.task_message(envelope, uuid7()).body) == envelope


def test_task_message_has_no_other_properties() -> None:
    message = rabbit.task_message(_envelope(TaskKind.PAYMENT_PROCESS), uuid7())
    assert message.reply_to is None
    assert message.expiration is None
    assert not message.priority
    assert message.user_id is None
    assert message.app_id is None


@pytest.mark.case("MQ-02")
@given(raw=st.binary(max_size=64), reason=st.sampled_from(list(QuarantineReason)))
def test_quarantine_message_properties(raw: bytes, reason: QuarantineReason) -> None:
    envelope = InvalidMessageEnvelope(version=1, reason=reason.value, body_sha256=body_sha256(raw))
    message = rabbit.quarantine_message(envelope)
    assert message.type == "invalid.message"
    assert message.message_id == "sha256:" + body_sha256(raw)
    assert message.correlation_id is None
    assert message.headers == {}
    assert message.delivery_mode == DeliveryMode.PERSISTENT
    assert message.content_type == "application/json"
    assert json.loads(message.body) == {
        "version": 1,
        "reason": reason.value,
        "body_sha256": body_sha256(raw),
    }


def test_body_size_limit_boundary() -> None:
    assert rabbit._checked_body(b"x" * MAX_ENVELOPE_BYTES) == b"x" * MAX_ENVELOPE_BYTES
    with pytest.raises(rabbit.InvalidMessage, match="size limit"):
        rabbit._checked_body(b"x" * (MAX_ENVELOPE_BYTES + 1))


# --- connections and subscription ---------------------------------------------------------


async def test_connect_passes_credentials_as_keywords(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    sentinel = object()

    async def fake_connect_robust(*args: Any, **kwargs: Any) -> object:
        captured["args"] = args
        captured.update(kwargs)
        return sentinel

    monkeypatch.setattr(aio_pika, "connect_robust", fake_connect_robust)
    settings = WorkerSettings(
        app_env=AppEnv.TEST,
        amqp_host="broker",
        amqp_port=5673,
        amqp_vhost="pay",
        amqp_user="worker",
    )
    password = SecretStr("e" * 64)
    result = await rabbit.connect(settings, password, name="payments-publisher")
    assert result is sentinel
    assert captured["args"] == ()
    assert "url" not in captured
    assert (captured["host"], captured["port"], captured["virtualhost"]) == (
        "broker",
        5673,
        "pay",
    )
    assert (captured["login"], captured["password"]) == ("worker", "e" * 64)
    assert captured["client_properties"] == {"connection_name": "payments-publisher"}
    assert captured["timeout"] == rabbit.CONNECT_TIMEOUT_SECONDS


async def test_publishing_connection_announces_its_name(monkeypatch: pytest.MonkeyPatch) -> None:
    async def no_socket(self: aio_pika.RobustConnection, **_: object) -> None:
        return None

    monkeypatch.setattr(aio_pika.RobustConnection, "connect", no_socket)
    settings = WorkerSettings(app_env=AppEnv.TEST, amqp_user="worker")
    connection: Any = await rabbit.connect(settings, SecretStr("e" * 64), name="payments-pub")
    assert _announced_name(connection.url, connection.kwargs["client_properties"]) == (
        "payments-pub"
    )


def test_broker_url_has_no_credentials() -> None:
    # FastStream drops a user from the URL it shows anyway: check the URL that is passed in.
    settings = WorkerSettings(app_env=AppEnv.TEST, amqp_user="worker")
    url = settings.amqp_url()
    assert url == "amqp://rabbitmq:5672/payments"
    assert "worker" not in url
    assert "@" not in url
    broker = rabbit.create_broker(settings, SecretStr("e" * 64))
    assert isinstance(broker, RabbitBroker)


def _announced_name(url: object, client_properties: dict[str, Any] | None = None) -> object:
    """The ``connection_name`` aiormq sends in Connection.StartOk; needs a running loop."""
    connection = aiormq.Connection(URL(str(url)), client_properties=client_properties)
    return connection._client_properties(**(client_properties or {})).get("connection_name")


async def test_broker_connection_is_named_and_bounded() -> None:
    settings = WorkerSettings(app_env=AppEnv.TEST, amqp_user="worker")
    broker: Any = rabbit.create_broker(settings, SecretStr("e" * 64), connect_timeout=3.5)
    connection = broker._connection_kwargs
    assert connection["timeout"] == 3.5
    # FastStream hands aio-pika only the URL: the name must survive that way.
    assert _announced_name(connection["url"]) == rabbit.SUBSCRIBER_CONNECTION_NAME
    default: Any = rabbit.create_broker(settings, SecretStr("e" * 64))
    assert default._connection_kwargs["timeout"] == rabbit.CONNECT_TIMEOUT_SECONDS


def test_work_queue_subscription() -> None:
    broker = rabbit.create_broker(WorkerSettings(app_env=AppEnv.TEST), SecretStr("e" * 64))

    async def handler(_message: object) -> None:
        return None

    subscriber = rabbit.subscribe_work_queue(broker, handler)
    assert list(broker.subscribers) == [subscriber]
    assert subscriber.ack_policy is AckPolicy.MANUAL
    assert subscriber.queue.name == "payments.new"
    assert subscriber.queue.declare is False
    assert subscriber.channel is not None
    assert subscriber.channel.prefetch_count == PREFETCH == 1


@pytest.mark.parametrize("body", [b"{not json", b'{"a": 1}', b"", "тело".encode()])
async def test_raw_body_decoder_never_parses(body: bytes) -> None:
    delivered = DeliveredMessage(
        delivery=Basic.Deliver(delivery_tag=1),
        header=ContentHeader(properties=Basic.Properties(content_type="application/json")),
        body=body,
        channel=None,  # type: ignore[arg-type]
    )
    raw = aio_pika.IncomingMessage(delivered)
    message = RabbitMessage(raw_message=raw, body=body, content_type="application/json")
    assert await rabbit.raw_body(message) == body


# --- declaration with a fake channel ------------------------------------------------------


class FakeQueue:
    def __init__(self, name: str, log: list[tuple[Any, ...]]) -> None:
        self.name = name
        self.log = log
        self.declaration_result = Queue.DeclareOk(name, message_count=3, consumer_count=1)

    async def bind(self, exchange: Any, routing_key: str, **kwargs: Any) -> None:
        self.log.append(("bind", self.name, exchange.name, routing_key, kwargs))


class FakeExchange:
    def __init__(self, name: str) -> None:
        self.name = name


class FakeChannel:
    def __init__(self, fail_on: str | None = None, error: Exception | None = None) -> None:
        self.log: list[tuple[Any, ...]] = []
        self.fail_on = fail_on
        self.error = error
        self.closed = False

    def _maybe_fail(self, name: str) -> None:
        if name == self.fail_on and self.error is not None:
            raise self.error

    async def declare_exchange(self, name: str, *args: Any, **kwargs: Any) -> FakeExchange:
        self.log.append(("exchange", name, args, kwargs))
        self._maybe_fail(name)
        return FakeExchange(name)

    async def declare_queue(self, name: str, **kwargs: Any) -> FakeQueue:
        self.log.append(("queue", name, kwargs))
        self._maybe_fail(name)
        return FakeQueue(name, self.log)

    async def close(self) -> None:
        self.closed = True


class FakeConnection:
    def __init__(self, channel: FakeChannel) -> None:
        self._channel = channel
        self.channel_kwargs: dict[str, Any] = {}

    async def channel(self, **kwargs: Any) -> FakeChannel:
        self.channel_kwargs = kwargs
        return self._channel


async def test_declare_uses_exact_properties_and_closes_the_channel() -> None:
    channel = FakeChannel()
    await rabbit.declare_topology(FakeConnection(channel))  # type: ignore[arg-type]
    assert channel.closed
    exchanges = [entry for entry in channel.log if entry[0] == "exchange"]
    assert exchanges == [
        (
            "exchange",
            name,
            (ExchangeType.DIRECT,),
            {"durable": True, "auto_delete": False, "robust": False},
        )
        for name in ("payments.commands", "payments.dead")
    ]
    queues = {entry[1]: entry[2] for entry in channel.log if entry[0] == "queue"}
    for name, kwargs in queues.items():
        assert kwargs == {
            "durable": True,
            "exclusive": False,
            "auto_delete": False,
            "arguments": dict(TOPOLOGY.queue(name).arguments),
            "robust": False,
        }
    binds = [entry[1:4] for entry in channel.log if entry[0] == "bind"]
    assert binds == [
        ("payments.new", "payments.commands", "payments.new"),
        ("payments.dlq", "payments.dead", "payments.failed"),
    ]


@pytest.mark.case("MQ-01")
@pytest.mark.parametrize(
    ("error", "expected", "code"),
    [
        (ChannelPreconditionFailed("inequivalent arg"), TopologyMismatch, "precondition_failed"),
        (ChannelAccessRefused("denied"), TopologyDenied, "access_refused"),
        (ChannelNotFoundEntity("missing"), TopologyMissing, "not_found"),
    ],
)
@pytest.mark.parametrize("fail_on", ["payments.commands", "payments.dlq"])
async def test_declare_failures_name_the_object(
    error: Exception, expected: type[Exception], code: str, fail_on: str
) -> None:
    channel = FakeChannel(fail_on, error)
    with pytest.raises(expected) as exc:
        await rabbit.declare_topology(FakeConnection(channel))  # type: ignore[arg-type]
    assert isinstance(exc.value, rabbit.TopologyError)
    assert exc.value.component == fail_on
    assert exc.value.code == code
    assert exc.value.__cause__ is None  # the broker text is not chained into logs
    assert "inequivalent" not in str(exc.value)
    assert channel.closed


async def test_declare_reraises_unexpected_amqp_errors() -> None:
    channel = FakeChannel("payments.new", DuplicateConsumerTag("x"))
    with pytest.raises(DuplicateConsumerTag):
        await rabbit.declare_topology(FakeConnection(channel))  # type: ignore[arg-type]
    assert channel.closed


async def test_verify_is_passive_and_reports_depths() -> None:
    channel = FakeChannel()
    connection = FakeConnection(channel)
    states = await rabbit.verify_topology(connection)  # type: ignore[arg-type]
    assert states == {
        "payments.new": rabbit.QueueState("payments.new", 3, 1),
        "payments.dlq": rabbit.QueueState("payments.dlq", 3, 1),
    }
    assert all(entry[-1].get("passive") is True for entry in channel.log)
    assert channel.closed


async def test_verify_names_missing_object() -> None:
    channel = FakeChannel("payments.dead", ChannelNotFoundEntity("NOT_FOUND"))
    with pytest.raises(TopologyMissing) as exc:
        await rabbit.verify_topology(FakeConnection(channel))  # type: ignore[arg-type]
    assert exc.value.component == "payments.dead"
    assert channel.closed


async def test_verify_reraises_unexpected_amqp_errors() -> None:
    # Only the three topology answers are translated; anything else keeps its own type so
    # that the caller's reconnect logic still sees a connection-level failure as such.
    channel = FakeChannel("payments.dlq", ConnectionClosed(320, "CONNECTION_FORCED"))
    with pytest.raises(ConnectionClosed):
        await rabbit.verify_topology(FakeConnection(channel))  # type: ignore[arg-type]
    assert [entry[1] for entry in channel.log] == [
        "payments.commands",
        "payments.dead",
        "payments.new",
        "payments.dlq",
    ]
    assert channel.closed


async def test_close_quietly_ignores_a_dead_channel() -> None:
    class Broken:
        async def close(self) -> None:
            raise ChannelInvalidStateError("closed")

    await rabbit._close_quietly(Broken())  # type: ignore[arg-type]


class FakeRobustConnection(FakeConnection):
    def __init__(self, channel: FakeChannel) -> None:
        super().__init__(channel)
        self.reconnect_callbacks: set[Any] = set()


@pytest.mark.parametrize(
    "error",
    [None, ChannelPreconditionFailed("x"), ConnectionClosed(320, "gone"), TimeoutError()],
)
async def test_redeclare_callback_never_raises(
    error: Exception | None, caplog: pytest.LogCaptureFixture
) -> None:
    channel = FakeChannel("payments.new", error)
    connection = FakeRobustConnection(channel)
    rabbit.redeclare_on_reconnect(connection)  # type: ignore[arg-type]
    [callback] = connection.reconnect_callbacks
    with caplog.at_level(logging.INFO, logger="payments.adapters.rabbit"):
        await callback(connection)
    assert any(entry[1] == "payments.new" for entry in channel.log)
    assert channel.closed
    actions = [record.msg for record in caplog.records]
    if error is None:
        assert actions == ["rabbit.topology.declared"]
    else:
        assert actions == ["rabbit.topology.redeclare_failed"]
        fields = caplog.records[0].fields  # type: ignore[attr-defined]
        assert fields["error_code"] in {"precondition_failed", "ConnectionClosed", "TimeoutError"}


# --- confirmed publisher with a fake channel ----------------------------------------------


def _returned() -> PublishError:
    delivery = Basic.Return(reply_code=312, reply_text="NO_ROUTE", exchange="x", routing_key="k")
    message = DeliveredMessage(
        delivery=delivery,
        header=ContentHeader(),
        body=b"",
        channel=None,  # type: ignore[arg-type]
    )
    return PublishError(message, delivery)


class FakePublishExchange:
    def __init__(self, outcome: Any) -> None:
        self.outcome = outcome
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.active = 0
        self.max_active = 0

    async def publish(self, message: aio_pika.Message, routing_key: str, **kwargs: Any) -> Any:
        self.calls.append((routing_key, kwargs))
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            await asyncio.sleep(0)
            if isinstance(self.outcome, BaseException):
                raise self.outcome
            return self.outcome
        finally:
            self.active -= 1


class FakePublishChannel:
    def __init__(self, outcome: Any) -> None:
        self.exchange = FakePublishExchange(outcome)
        self.requested: list[tuple[str, bool]] = []
        self.closed = False

    async def get_exchange(self, name: str, *, ensure: bool = True) -> FakePublishExchange:
        self.requested.append((name, ensure))
        return self.exchange

    async def close(self) -> None:
        self.closed = True


def _publisher(outcome: Any, timeout: float = 5) -> tuple[ConfirmedPublisher, FakePublishChannel]:
    channel = FakePublishChannel(outcome)
    return ConfirmedPublisher(channel, timeout), channel  # type: ignore[arg-type]


def _message() -> aio_pika.Message:
    return rabbit.task_message(_envelope(TaskKind.PAYMENT_PROCESS), uuid7())


async def test_ack_is_success_and_publish_is_mandatory() -> None:
    publisher, channel = _publisher(Basic.Ack(delivery_tag=1))
    await publisher.publish(rabbit.WORK_ROUTE, _message())
    assert channel.requested == [("payments.commands", False)]
    assert channel.exchange.calls == [("payments.new", {"mandatory": True, "timeout": 5})]


@pytest.mark.case("MQ-02")
@pytest.mark.parametrize(
    ("outcome", "code"),
    [
        (_returned(), PublishErrorCode.RETURNED),
        (DeliveryError(None, Basic.Nack(delivery_tag=1)), PublishErrorCode.NACKED),
        (TimeoutError(), PublishErrorCode.TIMEOUT),
        (ChannelNotFoundEntity("no exchange"), PublishErrorCode.NO_EXCHANGE),
        (ChannelInvalidStateError("closed"), PublishErrorCode.UNAVAILABLE),
        (ConnectionClosed(320, "forced"), PublishErrorCode.UNAVAILABLE),
        (AMQPConnectionError("gone"), PublishErrorCode.UNAVAILABLE),
        (ChannelAccessRefused("denied"), PublishErrorCode.ACCESS_REFUSED),
        (ConnectionResetError(), PublishErrorCode.UNAVAILABLE),
        (OSError("unreachable"), PublishErrorCode.UNAVAILABLE),
        # A returned message as a value or no confirmation at all is never success.
        (DeliveredMessage(Basic.Return(), ContentHeader(), b"", None), PublishErrorCode.RETURNED),  # type: ignore[arg-type]
        (None, PublishErrorCode.RETURNED),
        (Basic.Nack(delivery_tag=1), PublishErrorCode.RETURNED),
    ],
)
async def test_every_other_outcome_is_a_failure(outcome: Any, code: PublishErrorCode) -> None:
    publisher, _channel = _publisher(outcome)
    with pytest.raises(PublishFailed) as exc:
        await publisher.publish(rabbit.WORK_ROUTE, _message())
    assert exc.value.code is code
    assert str(exc.value) == code.value
    assert exc.value.__cause__ is None


async def test_cancellation_propagates() -> None:
    publisher, _channel = _publisher(asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await publisher.publish(rabbit.WORK_ROUTE, _message())


def _with(**changes: Any) -> aio_pika.Message:
    properties: dict[str, Any] = {
        "content_type": rabbit.CONTENT_TYPE,
        "delivery_mode": DeliveryMode.PERSISTENT,
        "message_id": str(uuid7()),
        "type": TaskKind.PAYMENT_PROCESS.value,
    }
    body = changes.pop("body", b"{}")
    return aio_pika.Message(body, **{**properties, **changes})


@pytest.mark.parametrize(
    ("changes", "match"),
    [
        ({"message_id": None}, "message_id"),
        ({"delivery_mode": DeliveryMode.NOT_PERSISTENT}, "persistent"),
        ({"delivery_mode": None}, "persistent"),
        ({"content_type": "text/plain"}, "content_type"),
        ({"content_type": None}, "content_type"),
        ({"type": None}, "type"),
        ({"type": ""}, "type"),
        ({"body": b"x" * (MAX_ENVELOPE_BYTES + 1)}, "size limit"),
    ],
    ids=[
        "no_message_id",
        "transient",
        "no_delivery_mode",
        "other_content_type",
        "no_content_type",
        "no_type",
        "empty_type",
        "oversize",
    ],
)
async def test_incomplete_message_is_never_sent(changes: dict[str, Any], match: str) -> None:
    publisher, channel = _publisher(Basic.Ack(delivery_tag=1))
    with pytest.raises(rabbit.InvalidMessage, match=match):
        await publisher.publish(rabbit.WORK_ROUTE, _with(**changes))
    assert channel.exchange.calls == []


async def test_complete_message_at_the_size_limit_is_sent() -> None:
    publisher, channel = _publisher(Basic.Ack(delivery_tag=1))
    await publisher.publish(rabbit.WORK_ROUTE, _with(body=b"x" * MAX_ENVELOPE_BYTES))
    assert len(channel.exchange.calls) == 1


@pytest.mark.parametrize("timeout", [0, -1, -0.5])
def test_timeout_must_be_positive(timeout: float) -> None:
    with pytest.raises(ValueError, match="positive"):
        _publisher(Basic.Ack(delivery_tag=1), timeout)


async def test_publishes_are_serialized() -> None:
    publisher, channel = _publisher(Basic.Ack(delivery_tag=1))
    await asyncio.gather(*(publisher.publish(rabbit.WORK_ROUTE, _message()) for _ in range(10)))
    assert len(channel.exchange.calls) == 10
    assert channel.exchange.max_active == 1


async def test_open_requests_confirms_and_return_errors() -> None:
    channel = FakePublishChannel(None)
    connection = FakeConnection(channel)  # type: ignore[arg-type]
    publisher = await ConfirmedPublisher.open(connection, publish_timeout=2)  # type: ignore[arg-type]
    assert connection.channel_kwargs == {"publisher_confirms": True, "on_return_raises": True}
    assert id(publisher.channel) == id(channel)
    await publisher.close()
    assert channel.closed


def test_error_codes_fit_the_outbox_column() -> None:
    for code in PublishErrorCode:
        assert len(code.value) <= 64
        assert code.value.replace("_", "").isalnum()


# --- subscription readiness and the broker closer (spec §8.1, §6.1) -----------------------


class _ReadyChannel:
    def __init__(self, closed: bool) -> None:
        self.is_closed = closed


class _ReadyQueue:
    def __init__(self, closed: bool) -> None:
        self.channel = _ReadyChannel(closed)


async def _noop(_message: RabbitMessage) -> None:
    return None


def _subscription(
    *, running: bool = True, queue: bool = True, tag: bool = True, closed: bool = False
) -> Any:
    broker = RabbitBroker("amqp://localhost/")
    subscription: Any = rabbit.subscribe_work_queue(broker, _noop)
    subscription.running = running
    subscription._queue_obj = _ReadyQueue(closed) if queue else None
    subscription._consumer_tag = "ctag" if tag else None
    return subscription


def test_subscription_is_ready_with_a_consumer_on_an_open_channel() -> None:
    assert rabbit.subscription_ready(_subscription())


@pytest.mark.parametrize(
    "state",
    [{"running": False}, {"queue": False}, {"tag": False}, {"closed": True}],
    ids=["stopped", "not_started", "no_consumer", "channel_closed"],
)
def test_subscription_is_not_ready(state: dict[str, bool]) -> None:
    assert not rabbit.subscription_ready(_subscription(**state))


def test_new_subscription_is_not_ready() -> None:
    broker = RabbitBroker("amqp://localhost/")
    assert not rabbit.subscription_ready(rabbit.subscribe_work_queue(broker, _noop))


def test_faststream_keeps_the_attributes_this_adapter_reads() -> None:
    """stop_broker and subscription_ready read FastStream internals; an upgrade must not
    drop them silently (faststream[rabbit] >= 0.7.9, < 0.8)."""
    broker = rabbit.create_broker(WorkerSettings(), SecretStr("x" * 64))
    subscription: Any = rabbit.subscribe_work_queue(broker, _noop)
    assert subscription._queue_obj is None
    assert subscription._consumer_tag is None
    assert isinstance(subscription.running, bool)
    config: Any = broker.config.broker_config
    assert config.graceful_timeout == WorkerSettings().shutdown_seconds


async def test_stop_broker_without_the_private_config_still_stops(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    stopped: list[str] = []

    class Moved:
        """A FastStream release that moved its configuration."""

        config = object()

        async def stop(self) -> None:
            stopped.append("stop")

    caplog.set_level(logging.WARNING, logger=rabbit.__name__)
    await rabbit.stop_broker(Moved(), 0.1)  # type: ignore[arg-type]
    assert stopped == ["stop"]
    (record,) = [r for r in caplog.records if r.name == rabbit.__name__]
    assert record.getMessage() == "rabbit.broker_stop_unbounded"
    assert getattr(record, "fields", {}) == {"component": "broker", "reason": "no_config"}


async def test_stop_broker_shortens_the_graceful_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = WorkerSettings()
    broker = rabbit.create_broker(settings, SecretStr("x" * 64))
    assert broker.config.broker_config.graceful_timeout == settings.shutdown_seconds
    seen: list[float | None] = []

    async def stop() -> None:
        seen.append(broker.config.broker_config.graceful_timeout)

    monkeypatch.setattr(broker, "stop", stop)
    await rabbit.stop_broker(broker, 0.1)
    assert seen == [0.1]
