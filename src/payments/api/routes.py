"""HTTP routes. The router talks to use cases only; it never touches the broker."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from typing import Any, Final
from uuid import UUID

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response

from payments.api import openapi_docs as docs
from payments.api.body import check_content_type, idempotency_key, read_limited_body
from payments.api.errors import FieldError, ProblemError
from payments.api.schemas import Health, Payment, PaymentAccepted, parse_payment_input, payment_view
from payments.application.create_payment import (
    CreatePayment,
    IdempotencyConflict,
    WebhookNotAllowed,
)
from payments.application.get_payment import GetPayment, PaymentNotFound
from payments.application.ports import PaymentRepository, StorageUnavailable
from payments.domain import jsonparse
from payments.domain.errors import InvalidJson
from payments.domain.timefmt import format_timestamp
from payments.observability import get_logger, request_id_var

PAYMENTS_PATH: Final = "/api/v1/payments"
READY_TIMEOUT_SECONDS: Final = 1.0
_UUID_RE: Final = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)

log = get_logger("payments.api.routes")
router = APIRouter()


@dataclass(frozen=True, slots=True)
class ApiDeps:
    repo: PaymentRepository
    create: CreatePayment
    get: GetPayment


def _deps(request: Request) -> ApiDeps:
    deps: ApiDeps = request.app.state.deps
    return deps


def _unavailable() -> ProblemError:
    return ProblemError(503, "service_unavailable", headers={"Retry-After": "2"})


@router.post(
    PAYMENTS_PATH,
    status_code=202,
    response_model=PaymentAccepted,
    responses=docs.CREATE_RESPONSES,
    openapi_extra=docs.CREATE_EXTRA,
    operation_id="createPayment",
    summary="Создать платёж",
)
async def create_payment(request: Request) -> Response:
    check_content_type(request)
    raw = await read_limited_body(request)
    key = idempotency_key(request)
    try:
        data = jsonparse.loads(raw)
    except InvalidJson:
        raise ProblemError(400, "invalid_json") from None
    payment = parse_payment_input(data)
    request_id = UUID(request_id_var.get())
    try:
        result = await _deps(request).create(key, payment, request_id)
    except IdempotencyConflict:
        raise ProblemError(409, "idempotency_conflict") from None
    except WebhookNotAllowed as exc:
        raise ProblemError(
            422, "webhook_not_allowed", errors=[FieldError("webhook_url", exc.reason)]
        ) from None
    except StorageUnavailable:
        raise _unavailable() from None
    body = PaymentAccepted(
        payment_id=str(result.payment_id),
        status=result.status.value,
        created_at=format_timestamp(result.created_at),
    )
    return JSONResponse(
        body.model_dump(),
        status_code=202,
        headers={
            "Location": f"{PAYMENTS_PATH}/{result.payment_id}",
            "Idempotency-Replayed": "true" if result.replayed else "false",
        },
    )


@router.get(
    PAYMENTS_PATH + "/{payment_id}",
    response_model=Payment,
    responses=docs.GET_RESPONSES,
    openapi_extra=docs.GET_EXTRA,
    operation_id="getPayment",
    summary="Получить платёж",
)
async def get_payment(request: Request) -> Response:
    payment_id: str = request.path_params["payment_id"]
    if _UUID_RE.fullmatch(payment_id) is None:
        raise ProblemError(
            422, "validation_error", errors=[FieldError("payment_id", "invalid_uuid")]
        )
    try:
        record = await _deps(request).get(UUID(payment_id))
    except PaymentNotFound:
        raise ProblemError(404, "payment_not_found") from None
    except StorageUnavailable:
        raise _unavailable() from None
    return JSONResponse(payment_view(record).model_dump())


@router.get(
    "/health/live",
    response_model=Health,
    responses=docs.LIVE_RESPONSES,
    operation_id="healthLive",
    summary="Процесс API жив",
)
async def health_live() -> dict[str, Any]:
    return {"status": "ok"}


@router.get(
    "/health/ready",
    response_model=Health,
    responses=docs.READY_RESPONSES,
    operation_id="healthReady",
    summary="БД доступна, ревизия схемы ожидаемая",
)
async def health_ready(request: Request) -> dict[str, Any]:
    try:
        async with asyncio.timeout(READY_TIMEOUT_SECONDS):
            ready = await _deps(request).repo.ready()
    except TimeoutError, StorageUnavailable:
        ready = False
    if not ready:
        log.warning("health.not_ready")
        raise _unavailable()
    return {"status": "ok"}
