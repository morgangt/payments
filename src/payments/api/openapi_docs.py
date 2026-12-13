"""OpenAPI fragments declared next to the routes; compared to contracts/openapi.yaml (QA-01)."""

from __future__ import annotations

from typing import Annotated, Any, Final, Literal

from pydantic import BaseModel, ConfigDict, Field

from payments.api.schemas import Amount, Timestamp, Uuid
from payments.domain.constants import MAX_DESCRIPTION_CODE_POINTS, MAX_WEBHOOK_URL_LENGTH

PROBLEM_REF: Final = {"$ref": "#/components/schemas/Problem"}
COMMON_HEADERS: Final = {
    "X-Request-ID": {"$ref": "#/components/headers/XRequestId"},
    "Cache-Control": {"$ref": "#/components/headers/CacheControl"},
}


def _problem(description: str, **headers: dict[str, Any]) -> dict[str, Any]:
    return {
        "description": description,
        "headers": {**COMMON_HEADERS, **headers},
        "content": {"application/problem+json": {"schema": PROBLEM_REF}},
    }


def _ok(
    description: str, *, example: dict[str, Any] | None = None, **headers: dict[str, Any]
) -> dict[str, Any]:
    response: dict[str, Any] = {
        "description": description,
        "headers": {**COMMON_HEADERS, **headers},
    }
    if example is not None:
        response["content"] = {"application/json": {"example": example}}
    return response


REQUEST_EXAMPLE: Final = {
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Заказ 1042",
    "metadata": {"order_id": "1042"},
    "webhook_url": "http://webhook-mock:8080/hooks/payments",
}
ACCEPTED_EXAMPLE: Final = {
    "payment_id": "019b1a2c-3d4e-7f60-8a9b-0c1d2e3f4a5b",
    "status": "pending",
    "created_at": "2026-12-11T12:00:00.000000Z",
}


_RETRY_AFTER: Final = {"$ref": "#/components/headers/RetryAfter"}
_AUTH: Final[dict[int | str, dict[str, Any]]] = {
    "401": _problem(
        "Нет единственного корректного X-API-Key",
        **{"WWW-Authenticate": {"$ref": "#/components/headers/WwwAuthenticate"}},
    )
}
_500: Final[dict[int | str, dict[str, Any]]] = {"500": _problem("Внутренняя ошибка")}
_503: Final[dict[int | str, dict[str, Any]]] = {
    "503": _problem("БД недоступна или истёк тайм-аут", **{"Retry-After": _RETRY_AFTER})
}

CREATE_RESPONSES: Final[dict[int | str, dict[str, Any]]] = {
    202: _ok(
        "Платёж принят (или повтор с тем же ключом)",
        example=ACCEPTED_EXAMPLE,
        Location={"$ref": "#/components/headers/Location"},
        **{"Idempotency-Replayed": {"$ref": "#/components/headers/IdempotencyReplayed"}},
    ),
    "400": _problem("Некорректный JSON или Idempotency-Key"),
    **_AUTH,
    "409": _problem("Ключ использован для другого запроса"),
    "413": _problem("Тело больше 16384 байт"),
    "415": _problem("Неподдерживаемый Content-Type или Content-Encoding"),
    "422": _problem("Поля не прошли проверку или адрес webhook запрещён"),
    **_500,
    **_503,
}

CREATE_EXTRA: Final[dict[str, Any]] = {
    "parameters": [{"$ref": "#/components/parameters/IdempotencyKey"}],
    "requestBody": {
        "required": True,
        "content": {
            "application/json": {
                "schema": {"$ref": "#/components/schemas/PaymentCreate"},
                "example": REQUEST_EXAMPLE,
            }
        },
    },
    "callbacks": {
        "paymentEvent": {
            "{$request.body#/webhook_url}": {
                "post": {
                    "operationId": "paymentEvent",
                    "summary": "Уведомление о конечном исходе платежа",
                    "security": [],
                    "parameters": [
                        {"$ref": "#/components/parameters/WebhookId"},
                        {"$ref": "#/components/parameters/WebhookTimestamp"},
                        {"$ref": "#/components/parameters/WebhookAttempt"},
                        {"$ref": "#/components/parameters/WebhookSignature"},
                    ],
                    "requestBody": {
                        "required": True,
                        "content": {
                            "application/json": {
                                "schema": {"$ref": "#/components/schemas/PaymentEvent"}
                            }
                        },
                    },
                    "responses": {
                        "2XX": {"description": "Событие принято (в том числе повторно)"},
                        "default": {"description": "Любой другой ответ — повтор по расписанию"},
                    },
                }
            }
        }
    },
}

GET_RESPONSES: Final[dict[int | str, dict[str, Any]]] = {
    200: _ok("Текущее состояние платежа"),
    **_AUTH,
    "404": _problem("Платёж не найден"),
    "422": _problem("Синтаксически неверный UUID"),
    **_500,
    **_503,
}
GET_EXTRA: Final[dict[str, Any]] = {"parameters": [{"$ref": "#/components/parameters/PaymentId"}]}

LIVE_RESPONSES: Final[dict[int | str, dict[str, Any]]] = {200: _ok("Процесс жив"), **_AUTH, **_500}
READY_RESPONSES: Final[dict[int | str, dict[str, Any]]] = {
    200: _ok("Готов принимать запросы"),
    **_AUTH,
    **_500,
    **_503,
}

_UUID: Final = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"


def _header(description: str, schema: dict[str, Any], *, required: bool = True) -> dict[str, Any]:
    return {"description": description, "required": required, "schema": schema}


COMPONENT_HEADERS: Final = {
    "XRequestId": _header("Новый UUIDv7 на каждый ответ", {"type": "string", "format": "uuid"}),
    "CacheControl": _header("Всегда no-store", {"type": "string", "const": "no-store"}),
    "Location": _header(
        "Путь к созданному платежу",
        {"type": "string", "pattern": "^/api/v1/payments/" + _UUID.removeprefix("^")},
    ),
    "IdempotencyReplayed": _header(
        "true для повтора с тем же ключом", {"type": "string", "enum": ["true", "false"]}
    ),
    "RetryAfter": _header("Секунды до повтора", {"type": "string", "const": "2"}),
    "WwwAuthenticate": _header("Схема аутентификации", {"type": "string", "const": "ApiKey"}),
}


def _param(name: str, where: str, description: str, schema: dict[str, Any]) -> dict[str, Any]:
    return {
        "name": name,
        "in": where,
        "required": True,
        "description": description,
        "schema": schema,
    }


COMPONENT_PARAMETERS: Final = {
    "IdempotencyKey": _param(
        "Idempotency-Key",
        "header",
        "Ровно один заголовок; регистр значим",
        {"type": "string", "pattern": r"^[A-Za-z0-9._:-]{1,128}$"},
    ),
    "PaymentId": _param("payment_id", "path", "UUID платежа", {"type": "string", "pattern": _UUID}),
    "WebhookId": _param(
        "X-Webhook-Id", "header", "Равен event_id в теле", {"type": "string", "format": "uuid"}
    ),
    "WebhookTimestamp": _param(
        "X-Webhook-Timestamp",
        "header",
        "Секунды Unix момента отправки",
        {"type": "string", "pattern": r"^[0-9]{1,12}$"},
    ),
    "WebhookAttempt": _param(
        "X-Webhook-Attempt",
        "header",
        "Номер попытки 1…3",
        {"type": "string", "enum": ["1", "2", "3"]},
    ),
    "WebhookSignature": _param(
        "X-Webhook-Signature",
        "header",
        'v1= + hex(HMAC_SHA256(secret, timestamp + "." + raw_body))',
        {"type": "string", "pattern": "^v1=[0-9a-f]{64}$"},
    ),
}

SECURITY_SCHEMES: Final = {"ApiKeyAuth": {"type": "apiKey", "in": "header", "name": "X-API-Key"}}


class PaymentCreate(BaseModel):
    """Request body of ``POST /api/v1/payments`` (documentation model)."""

    model_config = ConfigDict(extra="forbid")

    amount: Annotated[
        Annotated[str, Field(pattern=r"^(0|[1-9][0-9]{0,11})(\.[0-9]{1,2})?$")]
        | Annotated[float, Field(ge=0.01, le=999999999999.99)],
        Field(description="0.01…999999999999.99, строка предпочтительна, без округления"),
    ]
    currency: Literal["RUB", "USD", "EUR"]
    description: Annotated[str, Field(max_length=MAX_DESCRIPTION_CODE_POINTS)] = ""
    metadata: dict[str, Any] = Field(default_factory=dict, json_schema_extra={"default": {}})
    webhook_url: Annotated[str, Field(min_length=1, max_length=MAX_WEBHOOK_URL_LENGTH)]


class PaymentEventData(BaseModel):
    model_config = ConfigDict(extra="forbid")

    payment_id: Uuid
    amount: Amount
    currency: Literal["RUB", "USD", "EUR"]
    status: Literal["succeeded", "failed"]
    failure_code: Literal["declined", "processing_exhausted"] | None
    processed_at: Timestamp


class PaymentEvent(BaseModel):
    """Body of the webhook callback."""

    model_config = ConfigDict(extra="forbid")

    event_id: Uuid
    event_type: Literal["payment.succeeded", "payment.failed"]
    api_version: Literal["v1"]
    created_at: Timestamp
    data: PaymentEventData
