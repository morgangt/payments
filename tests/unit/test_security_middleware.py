"""SecurityMiddleware in isolation: auth before routing, headers, last-resort 500."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from starlette.types import Receive, Scope, Send

from payments.api.auth import SecurityMiddleware
from payments.api.errors import TITLES, ProblemError, problem_body

pytestmark = pytest.mark.unit

KEY = b"x" * 64


class Recorder:
    def __init__(self, *, fail: str | None = None) -> None:
        self.calls = 0
        self.fail = fail

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        self.calls += 1
        if self.fail == "before":
            raise RuntimeError("password=hunter2")
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"cache-control", b"public"),
                    (b"x-request-id", b"spoof"),
                    (b"content-type", b"text/plain"),
                ],
            }
        )
        if self.fail == "after":
            raise RuntimeError("late")
        await send({"type": "http.response.body", "body": b"ok"})


def _client(app: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")


@pytest.mark.case("API-06")
async def test_inner_app_not_called_without_key() -> None:
    inner = Recorder()
    async with _client(SecurityMiddleware(inner, KEY)) as c:
        responses = [
            await c.get("/anything"),
            await c.get("/anything", headers={"X-API-Key": "y" * 64}),
            await c.get("/anything", headers=[("X-API-Key", KEY.decode())] * 2),
            await c.get("/anything", headers={"x-api-key": KEY.decode()[:-1]}),
        ]
    assert inner.calls == 0
    for r in responses:
        assert r.status_code == 401
        assert r.headers["www-authenticate"] == "ApiKey"
        assert r.headers["content-type"] == "application/problem+json"
        assert r.headers["cache-control"] == "no-store"
        assert r.json()["code"] == "unauthorized"
        assert r.json()["request_id"] == r.headers["x-request-id"]


@pytest.mark.case("API-06")
async def test_unauthenticated_body_is_never_read() -> None:
    inner = Recorder()
    received: list[object] = []
    sent: list[dict[str, Any]] = []

    async def receive() -> Any:
        received.append(1)
        return {"type": "http.request", "body": b"{" * 1000, "more_body": False}

    async def send(message: Any) -> None:
        sent.append(message)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/api/v1/payments",
        "headers": [(b"content-length", b"100000"), (b"x-api-key", b"wrong")],
    }
    await SecurityMiddleware(inner, KEY)(scope, receive, send)
    assert received == []
    assert inner.calls == 0
    assert sent[0]["status"] == 401


async def test_valid_key_any_header_case() -> None:
    inner = Recorder()
    async with _client(SecurityMiddleware(inner, KEY)) as c:
        r = await c.get("/x", headers={"x-API-key": KEY.decode()})
    assert r.status_code == 200
    assert inner.calls == 1


async def test_response_headers_are_enforced() -> None:
    async with _client(SecurityMiddleware(Recorder(), KEY)) as c:
        r = await c.get("/x", headers={"X-API-Key": KEY.decode()})
    assert r.headers.get_list("cache-control") == ["no-store"]
    [request_id] = r.headers.get_list("x-request-id")
    assert request_id != "spoof"


@pytest.mark.case("API-10")
async def test_unexpected_error_becomes_problem_500() -> None:
    async with _client(SecurityMiddleware(Recorder(fail="before"), KEY)) as c:
        r = await c.get("/x", headers={"X-API-Key": KEY.decode()})
    assert r.status_code == 500
    assert r.headers["content-type"] == "application/problem+json"
    assert r.headers["cache-control"] == "no-store"
    assert r.json()["code"] == "internal_error"
    assert r.json()["request_id"] == r.headers["x-request-id"]
    assert "hunter2" not in r.text


async def test_app_returning_without_response_gets_problem_500() -> None:
    async def silent(scope: Scope, receive: Receive, send: Send) -> None:
        return None

    async with _client(SecurityMiddleware(silent, KEY)) as c:
        r = await c.get("/x", headers={"X-API-Key": KEY.decode()})
    assert r.status_code == 500
    assert r.headers["content-type"] == "application/problem+json"
    assert r.json()["request_id"] == r.headers["x-request-id"]


async def test_error_after_response_started_is_swallowed() -> None:
    sent: list[dict[str, Any]] = []

    async def send(message: Any) -> None:
        sent.append(message)

    async def receive() -> Any:
        return {"type": "http.request", "body": b""}

    scope = {"type": "http", "method": "GET", "path": "/", "headers": [(b"x-api-key", KEY)]}
    await SecurityMiddleware(Recorder(fail="after"), KEY)(scope, receive, send)
    # Only the start went out; the server sees an incomplete response and drops it.
    assert [m["type"] for m in sent] == ["http.response.start"]


async def test_lifespan_and_websocket() -> None:
    seen: list[str] = []

    async def inner(scope: Scope, receive: Receive, send: Send) -> None:
        seen.append(scope["type"])

    sent: list[dict[str, Any]] = []

    async def send(message: Any) -> None:
        sent.append(message)

    async def receive() -> Any:
        return {}

    mw = SecurityMiddleware(inner, KEY)
    await mw({"type": "lifespan"}, receive, send)
    await mw({"type": "websocket", "headers": []}, receive, send)
    assert seen == ["lifespan"]
    assert sent == [{"type": "websocket.close", "code": 1008}]


def test_short_key_rejected() -> None:
    with pytest.raises(ValueError, match="too short"):
        SecurityMiddleware(Recorder(), b"short")


def test_problem_contract() -> None:
    body = json.loads(problem_body(422, "validation_error"))
    assert body == {
        "type": "urn:payments:error:validation_error",
        "title": TITLES["validation_error"],
        "status": 422,
        "code": "validation_error",
        "request_id": None,
    }
    with pytest.raises(ValueError, match="unknown"):
        ProblemError(400, "no_such_code")
