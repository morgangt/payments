from __future__ import annotations

import io
import json
import logging
from collections.abc import Iterator
from uuid import uuid7

import pytest

from payments.observability import (
    JsonFormatter,
    configure_logging,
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
    logging.getLogger("aiormq").warning("connect amqp://u:s3cr3t-password-value@host failed")
    get_logger("t").info("x", reason="s3cr3t-password-value")
    raw = stream.getvalue()
    assert "s3cr3t-password-value" not in raw
    assert raw.count("[redacted]") == 2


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
    assert any("fail" in frame for frame in entry["frames"])  # type: ignore[union-attr]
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
    old_handlers, old_level = root.handlers[:], root.level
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
