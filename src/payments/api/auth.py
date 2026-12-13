"""Outermost ASGI middleware: request id, API key, response headers, last-resort 500.

The API key is checked before routing, before the body is read and before any dependency is
touched (spec §3.1). It works on raw ASGI messages, so an unauthenticated body is never read.
"""

from __future__ import annotations

import hmac
from typing import Final
from uuid import uuid7

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from payments.api.errors import problem_body, problem_headers
from payments.observability import get_logger, request_id_var

API_KEY_HEADER: Final = b"x-api-key"
log = get_logger("payments.api")


class SecurityMiddleware:
    def __init__(self, app: ASGIApp, api_key: bytes) -> None:
        if len(api_key) < 32:
            raise ValueError("api key too short")
        self.app = app
        self._api_key = api_key

    def _authorized(self, scope: Scope) -> bool:
        values = [value for name, value in scope["headers"] if name.lower() == API_KEY_HEADER]
        # Missing, repeated and wrong keys are indistinguishable for the client.
        candidate = values[0] if len(values) == 1 else b""
        matches = hmac.compare_digest(candidate, self._api_key)
        return matches and len(values) == 1

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self.app(scope, receive, send)
            return
        if scope["type"] != "http":
            await send({"type": "websocket.close", "code": 1008})
            return

        request_id = str(uuid7())
        token = request_id_var.set(request_id)
        started = False

        async def send_with_headers(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
                headers = [
                    (k, v)
                    for k, v in message.get("headers", [])
                    if k.lower() not in {b"x-request-id", b"cache-control", b"server"}
                ]
                headers += [(b"x-request-id", request_id.encode()), (b"cache-control", b"no-store")]
                message = {**message, "headers": headers}
            await send(message)

        try:
            if not self._authorized(scope):
                log.info("http.unauthorized", method=scope.get("method"), http_status=401)
                await _send_problem(
                    send_with_headers, 401, "unauthorized", {"WWW-Authenticate": "ApiKey"}
                )
                return
            await self.app(scope, receive, send_with_headers)
            if not started:
                log.error("http.no_response")
                await _send_problem(send_with_headers, 500, "internal_error")
        except Exception:  # noqa: BLE001 - last-resort boundary, never leak a traceback
            log.error("http.unhandled_error", exc=True)  # noqa: TRY400
            # After a complete response (Starlette re-raises after its own 500 handler) there is
            # nothing to do; after a partial one, returning makes the server drop the
            # connection. Re-raising would let the server log the exception text.
            if not started:
                await _send_problem(send_with_headers, 500, "internal_error")
        finally:
            request_id_var.reset(token)


async def _send_problem(
    send: Send, status: int, code: str, headers: dict[str, str] | None = None
) -> None:
    body = problem_body(status, code)
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [*problem_headers(headers), (b"content-length", str(len(body)).encode())],
        }
    )
    await send({"type": "http.response.body", "body": body})
