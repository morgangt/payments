from __future__ import annotations

import io
import json
import logging
import logging.handlers
import weakref
from collections.abc import Iterator
from http import HTTPStatus
from uuid import uuid7

import pytest

from payments.observability import (
    JsonFormatter,
    configure_logging,
    flush_logging,
    get_logger,
    register_secret,
    request_id_var,
)

pytestmark = pytest.mark.unit


@pytest.fixture
def stream() -> Iterator[io.StringIO]:
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(JsonFormatter("test"))
    root = logging.getLogger()
    old_handlers, old_level = root.handlers[:], root.level
    root.handlers[:] = [handler]
    root.setLevel(logging.DEBUG)
    yield buffer
    root.handlers[:] = old_handlers
    root.setLevel(old_level)


def _lines(buffer: io.StringIO) -> list[dict[str, object]]:
    return [json.loads(line) for line in buffer.getvalue().splitlines()]


@pytest.mark.case("SEC-08")
def test_only_allowed_fields_are_emitted(stream: io.StringIO) -> None:
    pid = uuid7()
    get_logger("t").info(
        "payment.created",
        payment_id=pid,
        attempt=2,
        description="Заказ секрет",
        metadata={"card": "4111"},
        webhook_url="http://e.com/?token=x",
        api_key="k" * 64,
        headers={"X-API-Key": "k"},
        body=b"{}",
    )
    [entry] = _lines(stream)
    assert entry["action"] == "payment.created"
    assert entry["payment_id"] == str(pid)
    assert entry["attempt"] == 2
    assert entry["level"] == "INFO"
    assert entry["service"] == "test"
    raw = stream.getvalue()
    for leaked in ("секрет", "4111", "token", "k" * 16, "webhook_url", "description"):
        assert leaked not in raw


@pytest.mark.case("SEC-08")
def test_registered_secrets_are_scrubbed(stream: io.StringIO) -> None:
    register_secret("s3cr3t-password-value")
    register_secret("short")  # too short to register safely, ignored
    get_logger("t").info("x", reason="s3cr3t-password-value", error_code="short")
    raw = stream.getvalue()
    assert "s3cr3t-password-value" not in raw
    assert raw.count("[redacted]") == 1
    assert '"error_code":"short"' in raw


@pytest.mark.case("SEC-08")
def test_exceptions_log_type_and_frames_only(stream: io.StringIO) -> None:
    def fail() -> None:
        raise ValueError("Key (idempotency_key)=(client-secret-key) already exists")

    try:
        fail()
    except ValueError:
        get_logger("t").error("boom", exc=True, error_code="x")
    [entry] = _lines(stream)
    assert entry["error_type"] == "ValueError"
    frames = entry["frames"]
    assert isinstance(frames, list)
    assert any("fail" in frame for frame in frames)
    assert "client-secret-key" not in stream.getvalue()


def test_request_id_from_context(stream: io.StringIO) -> None:
    token = request_id_var.set("019b1a2c-0000-7000-8000-000000000000")
    try:
        get_logger("t").warning("w")
    finally:
        request_id_var.reset(token)
    get_logger("t").debug("d", by_status={"pending": 3, "bad": "x"})
    first, second = _lines(stream)
    assert first["request_id"] == "019b1a2c-0000-7000-8000-000000000000"
    assert "request_id" not in second
    assert second["by_status"] == {"pending": 3}


def test_level_filtering(stream: io.StringIO) -> None:
    logging.getLogger().setLevel(logging.WARNING)
    get_logger("t").info("hidden")
    get_logger("t").error("shown")
    assert [e["action"] for e in _lines(stream)] == ["shown"]


def test_configure_logging_quiets_third_party(capsys: pytest.CaptureFixture[str]) -> None:
    root = logging.getLogger()
    old_handlers, old_level, old_raise = root.handlers[:], root.level, logging.raiseExceptions
    try:
        configure_logging("api", "INFO")
        assert logging.getLogger("uvicorn.access").disabled
        assert logging.getLogger("sqlalchemy").level == logging.WARNING
        get_logger("t").info("hello")
        out = capsys.readouterr().out
        assert json.loads(out.splitlines()[-1])["service"] == "api"
    finally:
        root.handlers[:] = old_handlers
        root.setLevel(old_level)
        logging.raiseExceptions = old_raise


@pytest.mark.case("SEC-08")
@pytest.mark.parametrize("name", ["httpx", "asyncio", "faststream.access.rabbit", "aiormq", "t"])
def test_library_records_never_print_their_text(stream: io.StringIO, name: str) -> None:
    logger = logging.getLogger(name)
    logger.warning("POST https://hooks.example.com/p?token=abc failed for %s", "body={}")
    try:
        raise RuntimeError("connect postgresql://payments_worker:hunter2@postgres/payments")
    except RuntimeError:
        logger.exception("Task exception was never retrieved")
    first, second = _lines(stream)
    raw = stream.getvalue()
    for leaked in ("token", "hunter2", "postgresql", "body=", "never retrieved"):
        assert leaked not in raw
    assert first["action"] == second["action"] == "thirdparty.log"
    assert first["logger"] == name
    assert second["error_type"] == "RuntimeError"


@pytest.mark.case("SEC-08")
def test_library_handlers_are_adopted(capsys: pytest.CaptureFixture[str]) -> None:
    from payments.observability import adopt_library_loggers

    root = logging.getLogger()
    old_handlers, old_level, old_raise = root.handlers[:], root.level, logging.raiseExceptions
    rabbit = logging.getLogger("faststream.access.rabbit")
    rabbit.addHandler(logging.StreamHandler())  # what FastStream installs on broker creation
    rabbit.propagate = False
    try:
        configure_logging("worker", "INFO")
        adopt_library_loggers()
        assert rabbit.propagate
        assert rabbit.handlers == []
        rabbit.error("ValueError: Key (idempotency_key)=(client-secret-key) already exists")
        captured = capsys.readouterr()
        assert "client-secret-key" not in captured.out + captured.err
        assert json.loads(captured.out.splitlines()[-1])["action"] == "thirdparty.log"
    finally:
        root.handlers[:] = old_handlers
        root.setLevel(old_level)
        logging.raiseExceptions = old_raise


class _Leaky:
    def __str__(self) -> str:
        return "postgresql://u:pw@db/x"


@pytest.mark.case("SEC-08")
@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("reason", RuntimeError("connect postgresql://u:pw@db"), "[invalid]"),
        ("error_code", "connect to postgresql://u:pw@db failed", "[invalid]"),
        ("status", _Leaky(), "[invalid]"),
        ("payment_id", "not-a-uuid http://x", "[invalid]"),
        (
            "payment_id",
            "01a26f3d-062f-733c-a87c-7573e16cca74",
            "01a26f3d-062f-733c-a87c-7573e16cca74",
        ),
        ("attempt", "3", "[invalid]"),
        ("attempt", True, "[invalid]"),
        ("attempt", 3, 3),
        ("http_status", HTTPStatus.OK, 200),
        ("message_id", "sha256:" + "ab" * 32, "sha256:" + "ab" * 32),
        ("message_id", "sha256:xyz", "[invalid]"),
        ("event_id", "sha256:" + "ab" * 32, "[invalid]"),
        ("duration_ms", float("nan"), None),
        ("duration_ms", float("inf"), None),
        ("duration_ms", 12.5, 12.5),
        ("duration_ms", 7, 7),
        ("route", "/api/v1/payments/{payment_id}", "/api/v1/payments/{payment_id}"),
        ("route", "/api/v1/payments?x=1", "[invalid]"),
        ("by_status", "pending=3", "[invalid]"),
        ("by_status", {"pending": 3, "bad key!": 1, "x": "1"}, {"pending": 3}),
        ("kind", "payment.process", "payment.process"),
    ],
)
def test_field_values_are_constrained(
    stream: io.StringIO, field: str, value: object, expected: object
) -> None:
    get_logger("t").info("x", **{field: value})
    [entry] = _lines(stream)
    assert entry[field] == expected
    assert "pw@" not in stream.getvalue()


def test_action_must_be_a_constant(stream: io.StringIO) -> None:
    get_logger("t").info("payment for http://x?token=1")
    [entry] = _lines(stream)
    assert entry["action"] == "[invalid]"


def test_bad_format_string_does_not_dump_arguments(capsys: pytest.CaptureFixture[str]) -> None:
    root = logging.getLogger()
    old_handlers, old_level, old_raise = root.handlers[:], root.level, logging.raiseExceptions
    try:
        configure_logging("api", "INFO")
        logging.getLogger("aio_pika").warning("%s %s", "amqp://payments:pw-value@rabbitmq")  # noqa: PLE1206
        captured = capsys.readouterr()
        assert "pw-value" not in captured.out + captured.err
    finally:
        root.handlers[:] = old_handlers
        root.setLevel(old_level)
        logging.raiseExceptions = old_raise


@pytest.mark.case("SEC-08")
def test_faststream_broker_logs_through_json(capsys: pytest.CaptureFixture[str]) -> None:
    from faststream.rabbit import RabbitBroker

    from payments.observability import broker_logger

    root = logging.getLogger()
    old_handlers, old_level, old_raise = root.handlers[:], root.level, logging.raiseExceptions
    try:
        configure_logging("worker", "INFO")
        broker = RabbitBroker(logger=broker_logger())
        # What broker.start() does; TestRabbitBroker would replace the logger with a mock.
        broker.config.logger._setup(broker.context)
        # The access lines FastStream writes for every consumed message stay out of the log.
        broker.config.logger.log("Received", logging.INFO)
        broker.config.logger.log("Processed", logging.INFO)
        # What FastStream's LoggingMiddleware writes for an unhandled handler error.
        error = ValueError("Key (idempotency_key)=(client-secret-key) already exists")
        broker.config.logger.log(f"ValueError: {error}", logging.ERROR, exc_info=error)
        assert logging.getLogger("faststream.access.rabbit").handlers == []
        captured = capsys.readouterr()
        assert "client-secret-key" not in captured.out + captured.err
        [entry] = [json.loads(line) for line in captured.out.splitlines()]
        assert entry["action"] == "thirdparty.log"
        assert entry["logger"] == "payments.broker"
        assert entry["error_type"] == "ValueError"
        assert entry["level"] == "ERROR"
    finally:
        root.handlers[:] = old_handlers
        root.setLevel(old_level)
        logging.raiseExceptions = old_raise


def test_broker_logger_is_held_at_warning_even_when_the_service_debugs(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from payments.observability import BROKER_LOGGER_NAME, broker_logger

    root = logging.getLogger()
    old_handlers, old_level, old_raise = root.handlers[:], root.level, logging.raiseExceptions
    try:
        configure_logging("worker", "DEBUG")
        logger = broker_logger()
        assert logger is logging.getLogger(BROKER_LOGGER_NAME)
        logger.info("Received")
        logger.warning("Consumer is paused")
        [entry] = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert (entry["logger"], entry["level"]) == (BROKER_LOGGER_NAME, "WARNING")
    finally:
        root.handlers[:] = old_handlers
        root.setLevel(old_level)
        logging.raiseExceptions = old_raise


def test_flush_logging_writes_out_buffered_lines(monkeypatch: pytest.MonkeyPatch) -> None:
    out = io.StringIO()
    target = logging.StreamHandler(out)
    target.setFormatter(JsonFormatter("worker"))
    buffered = logging.handlers.MemoryHandler(100, flushLevel=logging.CRITICAL, target=target)
    logger = logging.getLogger("t.flush")
    logger.addHandler(buffered)
    logger.propagate = False
    real_shutdown = logging.shutdown
    # Only this handler: the real list would also close the handlers pytest captures with.
    monkeypatch.setattr(
        logging, "shutdown", lambda: real_shutdown(handlerList=[weakref.ref(buffered)])
    )
    try:
        get_logger("t.flush").error("worker.stopped", exit_code=1)
        assert out.getvalue() == ""

        flush_logging()

        [entry] = [json.loads(line) for line in out.getvalue().splitlines()]
        assert (entry["action"], entry["exit_code"]) == ("worker.stopped", 1)
    finally:
        logger.removeHandler(buffered)
        logger.propagate = True


def test_flush_logging_is_the_standard_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(logging, "shutdown", lambda: calls.append("shutdown"))

    flush_logging()

    assert calls == ["shutdown"]
