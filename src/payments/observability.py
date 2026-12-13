"""Structured JSON logging with an allowlist of fields (spec §7.3).

Only known, safe fields are emitted. Message bodies, descriptions, metadata, headers, URLs,
tokens, passwords, DSNs and SQL parameters never reach the log: unknown fields are dropped,
exception messages are not printed (only the type and the frames), and registered secret
values are scrubbed from any text as a last line of defence.
"""

from __future__ import annotations

import json
import logging
import math
import re
import sys
import traceback
from collections.abc import Mapping
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any, Final
from uuid import UUID

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)

_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# invalid.message ids are "sha256:" + hex of the raw body (spec §6.1).
_MESSAGE_ID = re.compile(rf"{_ID.pattern}|sha256:[0-9a-f]{{64}}")
_TOKEN = re.compile(r"[A-Za-z0-9_.:-]{1,64}")
_ROUTE = re.compile(r"[A-Za-z0-9_./{}-]{1,128}")
_ACTION = re.compile(r"[a-z0-9_.]{1,64}")

_ID_FIELDS: Final = frozenset({"request_id", "payment_id", "message_id", "event_id", "outbox_id"})
_INT_FIELDS: Final = frozenset(
    {
        "attempt",
        "publish_attempts",
        "count",
        "depth",
        "http_status",
        "exit_code",
        "stuck",
        "old_rows",
        "dlq_depth",
    }
)
_NUMBER_FIELDS: Final = frozenset(
    {"delay_seconds", "duration_ms", "oldest_age_seconds", "p50_ms", "p95_ms", "lag_seconds"}
)
_TOKEN_FIELDS: Final = frozenset(
    {
        "kind",
        "error_code",
        "status",
        "webhook_status",
        "method",
        "reason",
        "component",
        "state",
        "revision",
    }
)
_MAP_FIELDS: Final = frozenset({"by_status", "by_kind"})
ALLOWED_FIELDS: Final = (
    _ID_FIELDS | _INT_FIELDS | _NUMBER_FIELDS | _TOKEN_FIELDS | _MAP_FIELDS | {"route"}
)
THIRD_PARTY_ACTION: Final = "thirdparty.log"
_INVALID: Final = "[invalid]"
_REDACTED: Final = "[redacted]"
_secrets: set[str] = set()


def register_secret(value: str) -> None:
    """Values registered here are replaced in every emitted string."""
    if len(value) >= 8:
        _secrets.add(value)


def _scrub(text: str) -> str:
    for secret in _secrets:
        if secret in text:
            text = text.replace(secret, _REDACTED)
    return text


def _token(value: Any, pattern: re.Pattern[str]) -> str:
    # Only real strings (StrEnum included) are accepted: str() of an arbitrary object or an
    # exception could carry a URL, a DSN or SQL parameters.
    if isinstance(value, str) and pattern.fullmatch(value):
        return _scrub(value)
    return _INVALID


def _is_int(value: Any) -> bool:
    # IntEnum such as HTTPStatus is fine; bool is not a count.
    return isinstance(value, int) and not isinstance(value, bool)


def _safe(key: str, value: Any) -> Any:
    if key in _ID_FIELDS:
        if isinstance(value, UUID):
            return str(value)
        return _token(value, _MESSAGE_ID if key == "message_id" else _ID)
    if key in _INT_FIELDS:
        return int(value) if _is_int(value) else _INVALID
    if key in _NUMBER_FIELDS:
        if _is_int(value):
            return int(value)
        return value if type(value) is float and math.isfinite(value) else None
    if key in _MAP_FIELDS:
        if not isinstance(value, Mapping):
            return _INVALID
        return {
            k: v
            for k, v in value.items()
            if isinstance(k, str) and _TOKEN.fullmatch(k) and type(v) is int
        }
    if key == "route":
        return _token(value, _ROUTE)
    return _token(value, _TOKEN)


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str) -> None:
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "level": record.levelname,
            "service": self.service,
            "logger": record.name,
        }
        fields = getattr(record, "fields", None)
        if isinstance(fields, Mapping):
            entry["action"] = _token(record.msg, _ACTION)
        else:
            # A record from a library: its text may contain URLs, DSNs, bodies or exception
            # messages, so it is never formatted; only the logger, level and exception type.
            entry["action"] = THIRD_PARTY_ACTION
            fields = {}
        request_id = request_id_var.get()
        if request_id is not None:
            entry["request_id"] = _token(request_id, _ID)
        for key, value in fields.items():
            if key in ALLOWED_FIELDS:
                entry[key] = _safe(key, value)
        if record.exc_info and record.exc_info[0] is not None:
            exc_type, _exc, tb = record.exc_info
            entry["error_type"] = exc_type.__name__
            frames = traceback.extract_tb(tb)[-10:]
            entry["frames"] = [
                f"{f.filename.rsplit('/', 1)[-1]}:{f.lineno}:{f.name}" for f in frames
            ]
        return json.dumps(entry, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


class Logger:
    """Thin wrapper: ``log.info("payment.created", payment_id=...)``."""

    def __init__(self, name: str) -> None:
        self._logger = logging.getLogger(name)

    def _log(self, level: int, action: str, exc: bool, fields: dict[str, Any]) -> None:
        if self._logger.isEnabledFor(level):
            self._logger.log(level, action, exc_info=exc, extra={"fields": fields}, stacklevel=3)

    def debug(self, action: str, **fields: Any) -> None:
        self._log(logging.DEBUG, action, False, fields)

    def info(self, action: str, **fields: Any) -> None:
        self._log(logging.INFO, action, False, fields)

    def warning(self, action: str, **fields: Any) -> None:
        self._log(logging.WARNING, action, False, fields)

    def error(self, action: str, *, exc: bool = False, **fields: Any) -> None:
        self._log(logging.ERROR, action, exc, fields)


def get_logger(name: str) -> Logger:
    return Logger(name)


_NOISY: Final = (
    "uvicorn",
    "uvicorn.error",
    "httpx",
    "httpcore",
    "aiormq",
    "aio_pika",
    "asyncpg",
    "sqlalchemy",
    "faststream",
    "faststream.access",
    "faststream.access.rabbit",
    "watchfiles",
    "alembic",
)


BROKER_LOGGER_NAME: Final = "payments.broker"


def broker_logger() -> logging.Logger:
    """Logger to pass to ``RabbitBroker(logger=...)``.

    Without it FastStream creates ``faststream.access.rabbit`` when the broker starts, with
    its own plain-text stdout handler and ``propagate=False``, and its middleware logs
    ``"<Type>: <exception text>"``. This logger has no handler of its own and propagates to
    the root JSON handler, where library records are reduced to ``thirdparty.log``. Like the
    other library loggers it is held at WARNING: FastStream writes two INFO lines for every
    message it consumes, which say nothing the worker's own records do not.
    """
    logger = logging.getLogger(BROKER_LOGGER_NAME)
    logger.handlers.clear()
    logger.propagate = True
    logger.setLevel(logging.WARNING)
    return logger


def adopt_library_loggers() -> None:
    """Route library loggers through the root JSON handler.

    FastStream and uvicorn install their own plain-text handlers with ``propagate=False``,
    which would bypass the formatter. Create the broker with :func:`broker_logger` and run
    uvicorn with ``log_config=None`` so they are not reinstalled later.
    """
    for name in _NOISY:
        logger = logging.getLogger(name)
        logger.handlers.clear()
        logger.propagate = True
        logger.setLevel(logging.WARNING)
    access = logging.getLogger("uvicorn.access")
    access.handlers.clear()
    access.disabled = True


def configure_logging(service: str, level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    # A formatting error must not dump the record's raw arguments to stderr.
    logging.raiseExceptions = False
    adopt_library_loggers()


def flush_logging() -> None:
    """Flush and close every log handler.

    For a process that ends with ``os._exit`` (no ``atexit``, no interpreter shutdown): the
    last lines, such as the reason of the exit, would otherwise stay in a buffer.
    """
    logging.shutdown()
