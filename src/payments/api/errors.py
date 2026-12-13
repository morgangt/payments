"""``application/problem+json`` responses (RFC 9457, spec §3.5)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Final

from payments.observability import request_id_var

PROBLEM_MEDIA_TYPE: Final = "application/problem+json"
TYPE_PREFIX: Final = "urn:payments:error:"

TITLES: Final[dict[str, str]] = {
    "invalid_json": "Тело запроса не является корректным JSON",
    "invalid_idempotency_key": "Нужен ровно один корректный заголовок Idempotency-Key",
    "unauthorized": "Нужен корректный X-API-Key",
    "payment_not_found": "Платёж не найден",
    "not_found": "Ресурс не найден",
    "method_not_allowed": "Метод не поддерживается",
    "idempotency_conflict": "Ключ уже использован для другого запроса",
    "body_too_large": "Тело запроса превышает 16384 байта",
    "unsupported_media_type": "Поддерживается только application/json без Content-Encoding",
    "validation_error": "Поля запроса не прошли проверку",
    "webhook_not_allowed": "Адрес webhook запрещён политикой",
    "internal_error": "Внутренняя ошибка",
    "service_unavailable": "Сервис временно недоступен, повторите с тем же ключом",
}


@dataclass(frozen=True, slots=True)
class FieldError:
    field: str
    reason: str


@dataclass
class ProblemError(Exception):
    status: int
    code: str
    headers: dict[str, str] = field(default_factory=dict)
    errors: list[FieldError] | None = None

    def __post_init__(self) -> None:
        if self.code not in TITLES:
            raise ValueError("unknown problem code")


def problem_body(status: int, code: str, errors: list[FieldError] | None = None) -> bytes:
    body: dict[str, object] = {
        "type": TYPE_PREFIX + code,
        "title": TITLES[code],
        "status": status,
        "code": code,
        "request_id": request_id_var.get(),
    }
    if errors is not None:
        body["errors"] = [{"field": e.field, "reason": e.reason} for e in errors]
    return json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def problem_headers(extra: dict[str, str] | None = None) -> list[tuple[bytes, bytes]]:
    headers = [(b"content-type", PROBLEM_MEDIA_TYPE.encode())]
    for name, value in (extra or {}).items():
        headers.append((name.lower().encode("latin-1"), value.encode("latin-1")))
    return headers
