"""Structured JSON logging with an allowlist of fields (spec §7.3).

Only known, safe fields are emitted. Message bodies, descriptions, metadata, headers, URLs,
tokens, passwords, DSNs and SQL parameters never reach the log: unknown fields are dropped,
exception messages are not printed (only the type and the frames), and registered secret
values are scrubbed from any text as a last line of defence.
"""

from __future__ import annotations

import json
import logging
import sys
import traceback
from collections.abc import Mapping
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any, Final

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)

ALLOWED_FIELDS: Final = frozenset(
    {
        "request_id",
        "payment_id",
        "message_id",
        "event_id",
        "outbox_id",
        "kind",
        "attempt",
        "publish_attempts",
        "delay_seconds",
        "duration_ms",
        "error_code",
        "status",
        "webhook_status",
        "http_status",
        "method",
        "route",
        "reason",
        "count",
        "depth",
        "oldest_age_seconds",
        "component",
        "state",
        "revision",
        "p50_ms",
        "p95_ms",
        "by_status",
        "stuck",
        "old_rows",
        "dlq_depth",
        "lag_seconds",
        "exit_code",
    }
)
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


def _safe(value: Any) -> Any:
    if isinstance(value, bool | int | float) or value is None:
        return value
    if isinstance(value, Mapping):
        # Only aggregated counters such as {"pending": 3} are allowed as nested values.
        return {_scrub(str(k)): v for k, v in value.items() if type(v) is int}
    return _scrub(str(value))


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
            "action": _scrub(record.getMessage()),
        }
        request_id = request_id_var.get()
        if request_id is not None:
            entry["request_id"] = request_id
        fields = getattr(record, "fields", None)
        if isinstance(fields, Mapping):
            for key, value in fields.items():
                if key in ALLOWED_FIELDS:
                    entry[key] = _safe(value)
        if record.exc_info and record.exc_info[0] is not None:
            exc_type, _exc, tb = record.exc_info
            entry["error_type"] = exc_type.__name__
            frames = traceback.extract_tb(tb)[-10:]
            entry["frames"] = [
                f"{f.filename.rsplit('/', 1)[-1]}:{f.lineno}:{f.name}" for f in frames
            ]
        return json.dumps(entry, ensure_ascii=False, separators=(",", ":"))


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


def configure_logging(service: str, level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    # Third-party loggers can print URLs, DSNs or bodies; keep them quiet.
    for noisy in (
        "uvicorn.access",
        "httpx",
        "httpcore",
        "aiormq",
        "aio_pika",
        "asyncpg",
        "sqlalchemy",
        "faststream",
        "faststream.access",
        "watchfiles",
    ):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    logging.getLogger("uvicorn.access").disabled = True
