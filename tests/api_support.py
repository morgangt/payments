from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any
from uuid import UUID

import httpx

from payments.adapters.urlpolicy import UrlPolicy
from payments.api.app import create_app
from payments.api.auth import SecurityMiddleware
from payments.api.routes import ApiDeps
from payments.application.create_payment import CreatePayment
from payments.application.get_payment import GetPayment
from payments.domain.constants import AppEnv, WebhookUrlPolicy
from tests.fakes import FakeRepository

API_KEY = "k" * 64
HEADERS = {"X-API-Key": API_KEY, "Content-Type": "application/json"}
URL = "/api/v1/payments"
BODY: dict[str, Any] = {
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Заказ 1042",
    "metadata": {"order_id": "1042"},
    "webhook_url": "http://webhook-mock:8080/hooks/payments",
}


def build(
    repo: FakeRepository | None = None,
    policy: UrlPolicy | None = None,
    draw: Callable[[], int] = lambda: 5,
) -> tuple[SecurityMiddleware, FakeRepository]:
    repo = repo or FakeRepository()
    policy = policy or UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.TEST)
    deps = ApiDeps(repo=repo, create=CreatePayment(repo, policy, draw=draw), get=GetPayment(repo))
    return create_app(deps, API_KEY.encode()), repo


def client(app: SecurityMiddleware) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api")


async def post(
    c: httpx.AsyncClient,
    body: Any = None,
    key: str | None = "key-1",
    *,
    raw: bytes | None = None,
    headers: dict[str, str] | list[tuple[str, str]] | None = None,
) -> httpx.Response:
    content = raw if raw is not None else json.dumps(body if body is not None else BODY).encode()
    hdrs: list[tuple[str, str]] = (
        list((headers or HEADERS).items())
        if isinstance(headers or HEADERS, dict)
        else list(headers)
    )  # type: ignore[arg-type]
    if key is not None:
        hdrs.append(("Idempotency-Key", key))
    return await c.post(URL, content=content, headers=hdrs)


def is_uuid7(value: str) -> bool:
    return UUID(value).version == 7
