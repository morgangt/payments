"""FastAPI application of the webhook mock (spec §7.1, §8.1).

Routes:

* ``POST /hooks/payments`` — the receiver contract of §7.1;
* ``GET /internal/events/{event_id}`` and ``GET /internal/stats`` — read-only counters for
  smoke and E2E. In Compose the mock publishes no host port and is attached only to the
  ``delivery`` network, so these are reachable from worker, qa and smoke only;
* ``GET /health`` — the Compose healthcheck.

There is deliberately no HTTP route that changes behaviour: scripted responses are queued
through :mod:`webhook_mock.cli` or a test fixture writing to the same SQLite file.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any, Final
from uuid import UUID

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from starlette.types import ASGIApp, Receive, Scope, Send

from payments.domain.timefmt import format_timestamp
from webhook_mock.config import MockSettings, load_secret
from webhook_mock.receiver import Delivery, Reason, Rejected, check_delivery
from webhook_mock.store import Mode, Outcome, Store

ABORT_SCOPE_KEY: Final = "webhook_mock.abort"

logger = logging.getLogger("webhook_mock")

type Clock = Callable[[], float]
type Sleep = Callable[[float], Awaitable[None]]


class TransportAbort:
    """Pure ASGI wrapper that lets the scripted ``drop`` mode close the TCP connection.

    ASGI has no message for "close without a response", and an exception before
    ``http.response.start`` makes the server answer 500. uvicorn's ``receive`` is a bound
    method of the request cycle that owns the asyncio transport; its ``abort`` is put into
    the scope. Under other servers (or an in-process test transport) the key is absent.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            transport = getattr(getattr(receive, "__self__", None), "transport", None)
            if isinstance(transport, asyncio.Transport):
                scope = {**scope, ABORT_SCOPE_KEY: transport.abort}
        await self.app(scope, receive, send)


async def _read_body(request: Request, limit: int) -> bytes:
    """Read at most ``limit`` bytes; a larger body is rejected without buffering it whole."""
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > limit:
            raise Rejected(Reason.BODY_TOO_LARGE)
    return bytes(body)


def _headers(request: Request) -> list[tuple[str, str]]:
    return [(key.decode("latin-1"), value.decode("latin-1")) for key, value in request.headers.raw]


def _result(outcome: Outcome) -> str:
    if outcome.recorded:
        return "recorded"
    if outcome.duplicate:
        return "duplicate"
    return "scripted"


def create_app(
    settings: MockSettings | None = None,
    *,
    clock: Clock = time.time,
    sleep: Sleep = asyncio.sleep,
) -> ASGIApp:
    """Application factory: ``uvicorn --factory webhook_mock.app:create_app``.

    The secret and the database are checked here, so a misconfigured mock fails at start.
    """
    config = settings if settings is not None else MockSettings.from_env()
    secret = load_secret(config.key_file)
    store = Store(config.db_path)
    store.initialize()

    app = FastAPI(title="webhook-mock", docs_url=None, redoc_url=None, openapi_url=None)

    @app.exception_handler(RequestValidationError)
    async def _invalid_request(request: Request, exc: RequestValidationError) -> JSONResponse:
        # The default handler echoes the input back; a fixed code is enough here.
        return JSONResponse({"error": "invalid_event_id"}, status_code=422)

    async def _respond(request: Request, delivery: Delivery, outcome: Outcome) -> Response:
        scripted = outcome.scripted
        result = _result(outcome)
        logger.info(
            "webhook %s event_id=%s attempt=%s", result, delivery.event_id, delivery.attempt
        )
        if scripted is None:
            return JSONResponse({"result": result})
        if scripted.delay_seconds:
            await sleep(scripted.delay_seconds)
        if scripted.mode is Mode.DROP:
            return await _drop(request)
        status = scripted.status if scripted.status is not None else 500
        return JSONResponse({"result": result}, status_code=status)

    @app.post("/hooks/payments")
    async def receive_webhook(request: Request) -> Response:
        try:
            body = await _read_body(request, config.max_body_bytes)
            delivery = check_delivery(_headers(request), body, secret=secret, now=int(clock()))
        except Rejected as exc:
            await asyncio.to_thread(store.count_rejection, exc.reason)
            logger.warning("webhook rejected reason=%s", exc.reason.value)
            return JSONResponse({"error": exc.reason.value}, status_code=exc.status_code)
        received_at = format_timestamp(datetime.fromtimestamp(clock(), UTC))
        outcome = await asyncio.to_thread(store.record_delivery, delivery, received_at=received_at)
        if outcome.conflict:
            conflict = Rejected(Reason.EVENT_CONFLICT)
            logger.warning(
                "webhook rejected reason=%s event_id=%s", conflict.reason.value, delivery.event_id
            )
            return JSONResponse({"error": conflict.reason.value}, status_code=conflict.status_code)
        return await _respond(request, delivery, outcome)

    @app.get("/internal/events/{event_id}")
    async def get_event(event_id: UUID) -> JSONResponse:
        view = await asyncio.to_thread(store.event, str(event_id))
        if view is None:
            return JSONResponse({"error": "not_found"}, status_code=404)
        return JSONResponse(asdict(view))

    @app.get("/internal/stats")
    async def get_stats() -> JSONResponse:
        stats = await asyncio.to_thread(store.stats)
        payload: dict[str, Any] = asdict(stats)
        payload["rejected_total"] = stats.rejected_total
        return JSONResponse(payload)

    @app.get("/health")
    async def health() -> JSONResponse:
        try:
            await asyncio.to_thread(store.ping)
        except sqlite3.Error:
            logger.exception("mock storage is unavailable")
            return JSONResponse({"status": "unavailable"}, status_code=503)
        return JSONResponse({"status": "ok"})

    return TransportAbort(app)


async def _drop(request: Request) -> Response:
    """Close the connection without any response bytes (scripted ``drop``)."""
    abort = request.scope.get(ABORT_SCOPE_KEY)
    if abort is None:
        # In-process transports surface the exception to the client as a failed call.
        raise ConnectionAbortedError("scripted connection drop")
    abort()
    # Let the server observe the lost connection so it does not try to answer.
    await asyncio.sleep(0)
    return Response(status_code=500)
