from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid7

import httpx
import pytest
from fastapi import FastAPI
from starlette.exceptions import HTTPException as StarletteHTTPException

from payments.adapters.urlpolicy import UrlPolicy
from payments.api.auth import SecurityMiddleware
from payments.application.ports import StorageError, StorageUnavailable
from payments.domain.constants import (
    AppEnv,
    FailureCode,
    PaymentStatus,
    WebhookStatus,
    WebhookUrlPolicy,
)
from tests.api_support import API_KEY, BODY, HEADERS, URL, build, client, is_uuid7, post

pytestmark = pytest.mark.contract
# Fixed, so that test IDs are the same in every process (mutmut selects tests by node ID).
UNKNOWN_PAYMENT = "0193c4a0-0000-7000-8000-000000000001"
TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$")


def _problem(response: httpx.Response, status: int, code: str) -> dict[str, Any]:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == "application/problem+json"
    body: dict[str, Any] = response.json()
    assert body["type"] == f"urn:payments:error:{code}"
    assert body["code"] == code
    assert body["status"] == status
    assert body["request_id"] == response.headers["x-request-id"]
    assert response.headers["cache-control"] == "no-store"
    return body


@pytest.mark.case("API-01")
async def test_create_returns_202_with_headers() -> None:
    app, repo = build()
    async with client(app) as c:
        r = await post(c)
    assert r.status_code == 202
    body = r.json()
    assert set(body) == {"payment_id", "status", "created_at"}
    assert body["status"] == "pending"
    assert is_uuid7(body["payment_id"])
    assert TS_RE.match(body["created_at"])
    assert r.headers["location"] == f"{URL}/{body['payment_id']}"
    assert r.headers["idempotency-replayed"] == "false"
    assert is_uuid7(r.headers["x-request-id"])
    assert r.headers["cache-control"] == "no-store"
    assert r.headers["content-type"] == "application/json"
    [stored] = repo.inserted
    assert str(stored.payment_id) == body["payment_id"]
    assert str(stored.request_id) == r.headers["x-request-id"]
    assert stored.amount == Decimal("1500.00")
    [task] = repo.tasks
    assert task["payload"] == {
        "version": 1,
        "message_id": str(stored.task_id),
        "payment_id": body["payment_id"],
        "kind": "payment.process",
        "attempt": 1,
    }


@pytest.mark.case("API-01")
async def test_request_id_is_new_per_response_and_not_trusted() -> None:
    app, _ = build()
    async with client(app) as c:
        sent = str(uuid7())
        r1 = await c.get("/health/live", headers={"X-API-Key": API_KEY, "X-Request-ID": sent})
        r2 = await c.get("/health/live", headers={"X-API-Key": API_KEY})
    assert r1.headers["x-request-id"] != sent
    assert r1.headers["x-request-id"] != r2.headers["x-request-id"]
    assert r1.headers.get_list("x-request-id") == [r1.headers["x-request-id"]]


@pytest.mark.case("API-02")
async def test_optional_fields_default() -> None:
    app, repo = build()
    body = {k: v for k, v in BODY.items() if k not in {"description", "metadata"}}
    async with client(app) as c:
        r = await post(c, body)
        got = await c.get(r.headers["location"], headers=HEADERS)
    assert r.status_code == 202
    assert repo.inserted[0].description == ""
    assert repo.inserted[0].metadata == {}
    assert got.json()["description"] == ""
    assert got.json()["metadata"] == {}


@pytest.mark.case("API-03")
async def test_get_pending_payment() -> None:
    app, _ = build()
    async with client(app) as c:
        created = (await post(c)).json()
        r = await c.get(f"{URL}/{created['payment_id']}", headers={"X-API-Key": API_KEY})
    assert r.status_code == 200
    assert r.headers["cache-control"] == "no-store"
    body = r.json()
    assert body == {
        "payment_id": created["payment_id"],
        "amount": "1500.00",
        "currency": "RUB",
        "description": "Заказ 1042",
        "metadata": {"order_id": "1042"},
        "webhook_url": "http://webhook-mock:8080/hooks/payments",
        "status": "pending",
        "failure_code": None,
        "created_at": created["created_at"],
        "processed_at": None,
        "webhook": {
            "event_id": None,
            "status": "not_ready",
            "attempts": 0,
            "next_attempt_at": None,
            "delivered_at": None,
        },
    }
    for forbidden in ("idempotency_key", "request_hash", "simulate_decline"):
        assert forbidden not in r.text


@pytest.mark.case("API-04")
@pytest.mark.parametrize(
    ("status", "failure", "webhook"),
    [
        (PaymentStatus.SUCCEEDED, None, WebhookStatus.DELIVERED),
        (PaymentStatus.FAILED, FailureCode.DECLINED, WebhookStatus.RETRY),
        (PaymentStatus.FAILED, FailureCode.PROCESSING_EXHAUSTED, WebhookStatus.DEAD_LETTER),
    ],
)
async def test_get_final_payment(
    status: PaymentStatus, failure: FailureCode | None, webhook: WebhookStatus
) -> None:
    app, repo = build()
    processed = datetime(2026, 12, 11, 12, 0, 3, 200000, tzinfo=UTC)
    event_id = uuid7()
    async with client(app) as c:
        pid = UUID((await post(c)).json()["payment_id"])
        repo.finish(
            pid,
            status=status,
            failure_code=failure,
            processed_at=processed,
            event_id=event_id,
            webhook_status=webhook,
            webhook_attempts={
                WebhookStatus.DELIVERED: 1,
                WebhookStatus.RETRY: 1,
                WebhookStatus.DEAD_LETTER: 3,
            }[webhook],
            next_attempt_at=processed if webhook is WebhookStatus.RETRY else None,
            delivered_at=processed if webhook is WebhookStatus.DELIVERED else None,
        )
        body = (await c.get(f"{URL}/{pid}", headers=HEADERS)).json()
    assert body["status"] == status.value
    assert body["failure_code"] == (failure.value if failure else None)
    assert body["processed_at"] == "2026-12-11T12:00:03.200000Z"
    assert body["webhook"]["event_id"] == str(event_id)
    assert body["webhook"]["status"] == webhook.value


@pytest.mark.case("API-05")
async def test_unknown_and_malformed_uuid() -> None:
    app, _ = build()
    async with client(app) as c:
        missing = await c.get(f"{URL}/{uuid7()}", headers=HEADERS)
        upper = await c.get(f"{URL}/{str(uuid7()).upper()}", headers=HEADERS)
        bad = [
            await c.get(f"{URL}/{value}", headers=HEADERS)
            for value in ("not-a-uuid", "1234", "{" + str(uuid7()) + "}", "0" * 32)
        ]
    _problem(missing, 404, "payment_not_found")
    _problem(upper, 404, "payment_not_found")
    for response in bad:
        body = _problem(response, 422, "validation_error")
        assert body["errors"] == [{"field": "payment_id", "reason": "invalid_uuid"}]


@pytest.mark.case("API-06")
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", URL),
        ("GET", f"{URL}/{UNKNOWN_PAYMENT}"),
        ("GET", "/health/live"),
        ("GET", "/health/ready"),
        ("GET", "/nope"),
        ("DELETE", URL),
        ("GET", "/docs"),
        ("GET", "/openapi.json"),
        ("GET", "/redoc"),
    ],
)
@pytest.mark.parametrize(
    "key_headers",
    [
        [],
        [("X-API-Key", "wrong" * 13)],
        [("X-API-Key", API_KEY), ("X-API-Key", API_KEY)],
        [("X-API-Key", API_KEY[:-1])],
        [("X-API-Key", API_KEY + " ")],
        [("X-API-Key", "")],
    ],
    ids=["missing", "wrong", "repeated", "short", "padded", "empty"],
)
async def test_unauthorized_everywhere(
    method: str, path: str, key_headers: list[tuple[str, str]]
) -> None:
    app, repo = build()
    repo.unavailable = True  # any dependency access would turn into a 503
    body_read = False

    async def stream() -> Any:
        nonlocal body_read
        body_read = True
        yield b"{}"

    async with client(app) as c:
        r = await c.request(
            method,
            path,
            headers=[*key_headers, ("Content-Type", "application/json")],
            content=stream() if method == "POST" else None,
        )
    body = _problem(r, 401, "unauthorized")
    assert r.headers["www-authenticate"] == "ApiKey"
    assert set(body) == {"type", "title", "status", "code", "request_id"}
    assert not body_read
    assert repo.inserted == []


@pytest.mark.case("API-07")
@pytest.mark.parametrize(
    "keys",
    [
        [],
        ["a", "a"],
        ["a", "b"],
        ["has space"],
        ["ключ".encode()],
        ["a/b"],
        ["a" * 129],
        [""],
        ["a\tb"],
    ],
)
async def test_idempotency_key_rules(keys: list[Any]) -> None:
    app, repo = build()
    async with client(app) as c:
        r = await post(
            c, key=None, headers=[*HEADERS.items(), *(("Idempotency-Key", k) for k in keys)]
        )
    _problem(r, 400, "invalid_idempotency_key")
    assert repo.inserted == []


@pytest.mark.case("API-08")
async def test_idempotency_key_boundaries_and_case() -> None:
    app, repo = build()
    async with client(app) as c:
        one = await post(c, key="a")
        max_len = await post(c, key="Z" * 128)
        too_long = await post(c, key="Z" * 129)
        upper = await post(c, key="A")
        symbols = await post(c, key="A.b_c:d-9")
    assert (one.status_code, max_len.status_code, too_long.status_code) == (202, 202, 400)
    assert upper.status_code == 202
    assert upper.headers["idempotency-replayed"] == "false"
    assert upper.json()["payment_id"] != one.json()["payment_id"]
    assert symbols.status_code == 202
    assert len(repo.inserted) == 4


@pytest.mark.case("API-09")
@pytest.mark.parametrize(
    ("content_type", "extra", "status"),
    [
        ("application/json", {}, 202),
        ("application/json; charset=utf-8", {}, 202),
        ("application/json;charset=UTF-8", {}, 202),
        ('Application/JSON; Charset="utf-8"', {}, 202),
        ("text/plain", {}, 415),
        ("application/xml", {}, 415),
        ("application/json; charset=latin-1", {}, 415),
        ("application/json; charset=utf-8; charset=utf-8", {}, 415),
        ("application/json; boundary=x", {}, 415),
        ("application/json;", {}, 415),
        ("application/jsonp", {}, 415),
        ("multipart/form-data", {}, 415),
        ("application/json", {"Content-Encoding": "gzip"}, 415),
        ("application/json", {"Content-Encoding": "identity"}, 415),
    ],
)
async def test_media_type(content_type: str, extra: dict[str, str], status: int) -> None:
    app, repo = build()
    async with client(app) as c:
        r = await post(c, headers={"X-API-Key": API_KEY, "Content-Type": content_type, **extra})
    assert r.status_code == status, r.text
    if status == 415:
        _problem(r, 415, "unsupported_media_type")
        assert repo.inserted == []


@pytest.mark.case("API-09")
async def test_missing_content_type() -> None:
    app, _ = build()
    async with client(app) as c:
        r = await c.post(
            URL,
            content=json.dumps(BODY).encode(),
            headers={"X-API-Key": API_KEY, "Idempotency-Key": "k"},
        )
    _problem(r, 415, "unsupported_media_type")


@pytest.mark.case("API-10")
async def test_problem_carries_request_id() -> None:
    app, _ = build()
    async with client(app) as c:
        r = await post(c, raw=b"{")
    body = _problem(r, 400, "invalid_json")
    assert is_uuid7(body["request_id"])
    assert body["title"]


@pytest.mark.case("API-11")
async def test_unknown_path_and_wrong_method() -> None:
    app, _ = build()
    async with client(app) as c:
        missing = await c.get("/api/v1/unknown", headers=HEADERS)
        wrong = await c.put(URL, headers=HEADERS, content=b"{}")
        wrong_get = await c.delete(f"{URL}/{uuid7()}", headers=HEADERS)
        list_get = await c.get(URL, headers=HEADERS)
        slashed = [
            await c.post(f"{URL}/", headers={**HEADERS, "Host": "evil.example"}, json=BODY),
            await c.get(f"{URL}/{uuid7()}/", headers=HEADERS),
            await c.get("/health/live/", headers=HEADERS),
        ]
    for response in slashed:
        _problem(response, 404, "not_found")
        assert "location" not in response.headers
    _problem(missing, 404, "not_found")
    _problem(wrong, 405, "method_not_allowed")
    assert wrong.headers["allow"] == "POST"
    _problem(wrong_get, 405, "method_not_allowed")
    assert wrong_get.headers["allow"] == "GET"
    _problem(list_get, 405, "method_not_allowed")


@pytest.mark.case("API-12")
async def test_health_and_disabled_docs() -> None:
    app, repo = build()
    async with client(app) as c:
        live = await c.get("/health/live", headers=HEADERS)
        ready = await c.get("/health/ready", headers=HEADERS)
        repo.is_ready = False
        not_ready = await c.get("/health/ready", headers=HEADERS)
        repo.unavailable = True
        down = await c.get("/health/ready", headers=HEADERS)
        live_when_down = await c.get("/health/live", headers=HEADERS)
        docs = [await c.get(p, headers=HEADERS) for p in ("/docs", "/redoc", "/openapi.json")]
    assert live.json() == ready.json() == {"status": "ok"}
    _problem(not_ready, 503, "service_unavailable")
    assert not_ready.headers["retry-after"] == "2"
    _problem(down, 503, "service_unavailable")
    assert live_when_down.status_code == 200
    for response in docs:
        _problem(response, 404, "not_found")


@pytest.mark.case("API-13")
async def test_zero_microseconds_keep_six_digits() -> None:
    app, repo = build()
    repo.now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=UTC)
    async with client(app) as c:
        created = (await post(c)).json()
        got = (await c.get(f"{URL}/{created['payment_id']}", headers=HEADERS)).json()
    assert created["created_at"] == got["created_at"] == "2026-12-11T12:00:00.000000Z"


@pytest.mark.case("VAL-06")
@pytest.mark.parametrize(
    ("currency", "ok"),
    [
        ("RUB", True),
        ("USD", True),
        ("EUR", True),
        ("rub", False),
        ("Usd", False),
        ("GBP", False),
        ("RUB ", False),
        ("", False),
        (643, False),
        (["RUB"], False),
    ],
)
async def test_currencies(currency: Any, ok: bool) -> None:
    app, _ = build()
    async with client(app) as c:
        r = await post(c, {**BODY, "currency": currency})
    if ok:
        assert r.status_code == 202
    else:
        body = _problem(r, 422, "validation_error")
        assert body["errors"] == [{"field": "currency", "reason": "unsupported_currency"}]


@pytest.mark.case("VAL-07")
@pytest.mark.parametrize("field", ["amount", "currency", "webhook_url"])
async def test_required_fields(field: str) -> None:
    app, repo = build()
    async with client(app) as c:
        missing = await post(c, {k: v for k, v in BODY.items() if k != field}, key="m")
        null = await post(c, {**BODY, field: None}, key="n")
    assert _problem(missing, 422, "validation_error")["errors"] == [
        {"field": field, "reason": "required"}
    ]
    assert _problem(null, 422, "validation_error")["errors"] == [
        {"field": field, "reason": "null_not_allowed"}
    ]
    assert repo.inserted == []


@pytest.mark.case("VAL-07")
@pytest.mark.parametrize("field", ["description", "metadata"])
async def test_optional_fields_reject_null(field: str) -> None:
    app, _ = build()
    async with client(app) as c:
        r = await post(c, {**BODY, field: None})
    assert _problem(r, 422, "validation_error")["errors"] == [
        {"field": field, "reason": "null_not_allowed"}
    ]


@pytest.mark.case("VAL-07")
async def test_unknown_field_and_non_object_body() -> None:
    app, _ = build()
    async with client(app) as c:
        extra = await post(c, {**BODY, "secret_card": "4111111111111111"})
        array = await post(c, [BODY])
        scalar = await post(c, "x")
    body = _problem(extra, 422, "validation_error")
    assert body["errors"] == [{"field": "body", "reason": "unknown_field"}]
    assert "4111" not in extra.text and "secret_card" not in extra.text
    assert _problem(array, 422, "validation_error")["errors"] == [
        {"field": "body", "reason": "must_be_object"}
    ]
    _problem(scalar, 422, "validation_error")


@pytest.mark.case("VAL-07")
async def test_all_errors_are_reported_without_values() -> None:
    app, _ = build()
    bad = {"amount": "-5", "currency": "XXX", "description": 5, "metadata": [], "webhook_url": 7}
    async with client(app) as c:
        r = await post(c, bad)
    body = _problem(r, 422, "validation_error")
    assert {e["field"] for e in body["errors"]} == set(bad)
    text = r.text.replace(body["request_id"], "")  # a UUID may contain "-5"
    assert "XXX" not in text and "-5" not in text


@pytest.mark.case("VAL-08")
@pytest.mark.parametrize(("count", "ok"), [(500, True), (501, False)])
@pytest.mark.parametrize("char", ["я", "😀", "a"])
async def test_description_code_points(count: int, ok: bool, char: str) -> None:
    app, repo = build()
    async with client(app) as c:
        r = await post(c, {**BODY, "description": char * count})
    if ok:
        assert r.status_code == 202
        assert repo.inserted[0].description == char * count  # not truncated
    else:
        assert _problem(r, 422, "validation_error")["errors"] == [
            {"field": "description", "reason": "too_long"}
        ]


@pytest.mark.case("VAL-08")
async def test_description_keeps_whitespace() -> None:
    app, repo = build()
    async with client(app) as c:
        await post(c, {**BODY, "description": "  a  b \n"})
    assert repo.inserted[0].description == "  a  b \n"


@pytest.mark.case("VAL-09")
async def test_metadata_size_over_http() -> None:
    app, _ = build()
    async with client(app) as c:
        ok = await post(c, {**BODY, "metadata": {"k": "a" * 4088}}, key="a")
        big = await post(c, {**BODY, "metadata": {"k": "a" * 4089}}, key="b")
    assert ok.status_code == 202
    assert _problem(big, 422, "validation_error")["errors"] == [
        {"field": "metadata", "reason": "too_large"}
    ]


@pytest.mark.case("VAL-10")
async def test_metadata_depth_over_http() -> None:
    app, _ = build()
    async with client(app) as c:
        ok = await post(c, {**BODY, "metadata": {"a": {"b": {"c": {"d": {}}}}}}, key="a")
        deep = await post(c, {**BODY, "metadata": {"a": {"b": {"c": {"d": {"e": {}}}}}}}, key="b")
        array = await post(c, {**BODY, "metadata": []}, key="c")
    assert ok.status_code == 202
    _problem(deep, 422, "validation_error")
    _problem(array, 422, "validation_error")


@pytest.mark.case("VAL-11")
@pytest.mark.parametrize(
    "raw",
    [
        b'{"amount":"1.00","amount":"2.00","currency":"RUB","webhook_url":"http://e.com/"}',
        b'{"amount":"1.00","currency":"RUB","webhook_url":"http://e.com/","metadata":{"a":1,"a":2}}',
        b'{"amount":NaN,"currency":"RUB","webhook_url":"http://e.com/"}',
        b'{"amount":Infinity,"currency":"RUB","webhook_url":"http://e.com/"}',
        b'{"amount":"1.00","currency":"RUB","description":"\xff","webhook_url":"http://e.com/"}',
        b'{"amount":"1.00",',
    ],
)
async def test_invalid_json_is_400_without_write(raw: bytes) -> None:
    app, repo = build()
    async with client(app) as c:
        r = await post(c, raw=raw)
    _problem(r, 400, "invalid_json")
    assert repo.inserted == []


@pytest.mark.case("VAL-12")
@pytest.mark.parametrize(
    ("raw", "status"),
    [
        (
            b'{"amount":"1.00","currency":"RUB","description":"a\\u0000","webhook_url":"http://e.com/"}',
            400,
        ),
        (
            b'{"amount":"1.00","currency":"RUB","metadata":{"k":"\\ud800"},"webhook_url":"http://e.com/"}',
            400,
        ),
        (
            b'{"amount":"1.00","currency":"RUB","metadata":{"n":1e300},"webhook_url":"http://e.com/"}',
            422,
        ),
        (
            b'{"amount":"1.00","currency":"RUB","metadata":{"n":9007199254740993},"webhook_url":"http://e.com/"}',
            422,
        ),
    ],
)
async def test_rejected_before_storage(raw: bytes, status: int) -> None:
    app, repo = build()
    async with client(app) as c:
        r = await post(c, raw=raw)
    assert r.status_code == status
    assert repo.inserted == []


def _padded(size: int) -> bytes:
    body = json.dumps(BODY).encode()
    return body + b" " * (size - len(body))


@pytest.mark.case("VAL-13")
async def test_body_size_limit_with_content_length() -> None:
    app, repo = build()
    async with client(app) as c:
        ok = await post(c, raw=_padded(16384), key="ok")
        too_big = await post(c, raw=_padded(16385), key="big")
    assert ok.status_code == 202
    _problem(too_big, 413, "body_too_large")
    assert len(repo.inserted) == 1


@pytest.mark.case("VAL-13")
@pytest.mark.parametrize(("size", "status"), [(16384, 202), (16385, 413)])
async def test_body_size_limit_chunked(size: int, status: int) -> None:
    app, repo = build()
    body = _padded(size)

    async def chunks() -> Any:
        for start in range(0, len(body), 1000):
            yield body[start : start + 1000]

    async with client(app) as c:
        r = await c.post(URL, content=chunks(), headers={**HEADERS, "Idempotency-Key": "c"})
    assert "content-length" not in r.request.headers
    assert r.status_code == status
    assert len(repo.inserted) == (1 if status == 202 else 0)


@pytest.mark.case("VAL-13")
@pytest.mark.parametrize("declared", ["0000000100", "00000000000000000016384"])
async def test_content_length_with_leading_zeros(declared: str) -> None:
    sent: list[dict[str, Any]] = []
    body = json.dumps(BODY).encode()
    app, _ = build()

    async def receive() -> Any:
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(message: Any) -> None:
        sent.append(message)

    await app(_scope([(b"content-length", declared.encode())]), receive, send)
    assert sent[0]["status"] == 202


def _scope(extra: list[tuple[bytes, bytes]]) -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": URL,
        "raw_path": URL.encode(),
        "query_string": b"",
        "root_path": "",
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 1),
        "headers": [
            (b"host", b"testserver"),
            (b"x-api-key", API_KEY.encode()),
            (b"content-type", b"application/json"),
            (b"idempotency-key", b"raw"),
            *extra,
        ],
    }


async def test_non_ascii_content_length_is_not_a_server_error() -> None:
    sent: list[dict[str, Any]] = []
    app, _ = build()

    async def receive() -> Any:
        return {"type": "http.request", "body": json.dumps(BODY).encode(), "more_body": False}

    async def send(message: Any) -> None:
        sent.append(message)

    await app(_scope([(b"content-length", "\u00b2".encode("latin-1"))]), receive, send)
    assert sent[0]["status"] == 202


async def test_client_disconnect_mid_upload_is_not_a_server_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sent: list[dict[str, Any]] = []
    app, repo = build()
    messages = iter(
        [
            {"type": "http.request", "body": b'{"amount"', "more_body": True},
            {"type": "http.disconnect"},
        ]
    )

    async def receive() -> Any:
        return next(messages)

    async def send(message: Any) -> None:
        sent.append(message)

    await app(_scope([]), receive, send)
    assert sent[0]["status"] != 500
    assert repo.inserted == []
    assert not [r for r in caplog.records if r.levelname == "ERROR"]


@pytest.mark.case("VAL-13")
async def test_declared_huge_length_rejected_without_reading() -> None:
    app, _ = build()
    async with client(app) as c:
        r = await c.post(
            URL,
            content=b"{}",
            headers={**HEADERS, "Idempotency-Key": "x", "Content-Length": "99999999999999999999"},
        )
    _problem(r, 413, "body_too_large")


class TestIdempotency:
    @pytest.mark.case("IDE-01")
    async def test_replay_before_processing(self) -> None:
        app, repo = build()
        async with client(app) as c:
            first = await post(c)
            second = await post(c)
        assert second.status_code == 202
        assert second.json() == first.json()
        assert second.headers["idempotency-replayed"] == "true"
        assert second.headers["location"] == first.headers["location"]
        assert len(repo.inserted) == 1

    @pytest.mark.case("IDE-02")
    async def test_replay_returns_current_status(self) -> None:
        app, repo = build()
        async with client(app) as c:
            first = (await post(c)).json()
            repo.finish(UUID(first["payment_id"]), status=PaymentStatus.SUCCEEDED)
            second = await post(c)
        assert second.json() == {**first, "status": "succeeded"}
        assert second.headers["idempotency-replayed"] == "true"

    @pytest.mark.case("IDE-02")
    async def test_replay_after_failure_keeps_failure(self) -> None:
        app, repo = build()
        async with client(app) as c:
            first = (await post(c)).json()
            repo.finish(
                UUID(first["payment_id"]),
                status=PaymentStatus.FAILED,
                failure_code=FailureCode.DECLINED,
            )
            second = await post(c)
            current = await c.get(f"{URL}/{first['payment_id']}", headers=HEADERS)
        assert second.status_code == 202
        assert second.json() == {**first, "status": "failed"}
        assert current.json()["failure_code"] == "declined"
        assert len(repo.inserted) == 1

    @pytest.mark.case("IDE-03")
    async def test_equivalent_bodies_replay(self) -> None:
        app, repo = build()
        variants = [
            {**BODY, "amount": "1500"},
            {**BODY, "amount": "1500.0"},
            dict(reversed(list(BODY.items()))),
        ]
        async with client(app) as c:
            first = await post(c)
            replays = [await post(c, body) for body in variants]
            number = await post(c, raw=json.dumps({**BODY, "amount": 1500}).encode())
        for response in [*replays, number]:
            assert response.status_code == 202
            assert response.json()["payment_id"] == first.json()["payment_id"]
        assert len(repo.inserted) == 1

    @pytest.mark.case("IDE-03")
    async def test_explicit_defaults_equal_omitted(self) -> None:
        app, _repo = build()
        bare = {k: v for k, v in BODY.items() if k not in {"description", "metadata"}}
        async with client(app) as c:
            first = await post(c, bare)
            second = await post(c, {**bare, "description": "", "metadata": {}})
        assert second.headers["idempotency-replayed"] == "true"
        assert second.json()["payment_id"] == first.json()["payment_id"]

    @pytest.mark.case("IDE-04")
    @pytest.mark.parametrize(
        "change",
        [
            {"currency": "USD"},
            {"description": "Заказ 1043"},
            {"amount": "1500.01"},
            {"webhook_url": "http://webhook-mock:8080/hooks/payments?x"},
            {"metadata": {"order_id": "1042", "x": [1, 2]}},
        ],
    )
    async def test_conflict(self, change: dict[str, Any]) -> None:
        app, repo = build()
        async with client(app) as c:
            await post(c)
            r = await post(c, {**BODY, **change})
        body = _problem(r, 409, "idempotency_conflict")
        text = r.text.replace(body["request_id"], "")  # a UUID may contain "1042"
        assert "1042" not in text and "webhook" not in json.dumps(body)
        assert len(repo.inserted) == 1
        assert repo.inserted[0].currency == "RUB"

    @pytest.mark.case("IDE-05")
    async def test_two_keys_two_payments(self) -> None:
        app, repo = build()
        async with client(app) as c:
            a = await post(c, key="a")
            b = await post(c, key="b")
        assert a.json()["payment_id"] != b.json()["payment_id"]
        assert len(repo.inserted) == 2

    @pytest.mark.case("IDE-09")
    async def test_invalid_request_does_not_take_the_key(self) -> None:
        app, _repo = build()
        async with client(app) as c:
            bad = await post(c, {**BODY, "amount": "0"})
            good = await post(c)
        assert bad.status_code == 422
        assert good.status_code == 202
        assert good.headers["idempotency-replayed"] == "false"

    @pytest.mark.case("IDE-11")
    async def test_replay_wins_over_policy(self) -> None:
        strict = UrlPolicy(
            WebhookUrlPolicy.ALLOWLIST, AppEnv.PRODUCTION, ["https://hooks.example.com/p"]
        )
        loose = UrlPolicy(
            WebhookUrlPolicy.ALLOWLIST,
            AppEnv.PRODUCTION,
            ["https://hooks.example.com/p", "https://other.example.com/p"],
        )
        body = {**BODY, "webhook_url": "https://other.example.com/p"}
        app, repo = build(policy=loose)
        async with client(app) as c:
            first = await post(c, body)
        app2, _ = build(repo=repo, policy=strict)
        async with client(app2) as c:
            replay = await post(c, body)
            new_key = await post(c, body, key="another")
        assert replay.status_code == 202
        assert replay.json()["payment_id"] == first.json()["payment_id"]
        body2 = _problem(new_key, 422, "webhook_not_allowed")
        assert body2["errors"] == [{"field": "webhook_url", "reason": "not_in_allowlist"}]


@pytest.mark.case("SEC-01")
async def test_policy_violation_is_422_without_write() -> None:
    app, repo = build()
    async with client(app) as c:
        r = await post(c, {**BODY, "webhook_url": "http://user@example.com/x"})
        private = await post(c, {**BODY, "webhook_url": "http://10.0.0.1/x"}, key="p")
        long_url = await post(c, {**BODY, "webhook_url": "https://e.com/" + "a" * 2048}, key="l")
    assert _problem(r, 422, "webhook_not_allowed")["errors"] == [
        {"field": "webhook_url", "reason": "userinfo_not_allowed"}
    ]
    _problem(private, 422, "webhook_not_allowed")
    assert _problem(long_url, 422, "validation_error")["errors"] == [
        {"field": "webhook_url", "reason": "invalid_length"}
    ]
    assert repo.inserted == []


@pytest.mark.case("PAY-08")
@pytest.mark.parametrize("draw_value", [0, 1, 9])
async def test_client_cannot_choose_outcome(draw_value: int) -> None:
    app, repo = build(draw=lambda: draw_value)
    async with client(app) as c:
        await post(
            c,
            {**BODY, "metadata": {"simulate_decline": True, "outcome": "fail"}, "amount": "0.01"},
            key="a",
            headers={**HEADERS, "X-Simulate": "decline", "X-Outcome": "success"},
        )
    assert repo.inserted[0].simulate_decline is (draw_value == 0)


async def test_storage_unavailable_is_503() -> None:
    app, repo = build()
    repo.unavailable = True
    async with client(app) as c:
        r = await post(c)
        g = await c.get(f"{URL}/{uuid7()}", headers=HEADERS)
    for response in (r, g):
        _problem(response, 503, "service_unavailable")
        assert response.headers["retry-after"] == "2"


async def test_storage_unavailable_during_insert_is_503() -> None:
    app, repo = build()

    async def broken(_: Any) -> Any:
        raise StorageUnavailable

    repo.create = broken  # type: ignore[method-assign,assignment]
    async with client(app) as c:
        _problem(await post(c), 503, "service_unavailable")


async def test_unexpected_error_is_500_without_traceback() -> None:
    app, repo = build()

    async def boom(_: Any) -> Any:
        raise RuntimeError("secret detail /etc/passwd")

    repo.find_by_key = boom  # type: ignore[method-assign,assignment]
    async with client(app) as c:
        r = await post(c)
    body = _problem(r, 500, "internal_error")
    assert "secret" not in r.text and "Traceback" not in r.text
    assert set(body) == {"type", "title", "status", "code", "request_id"}


async def test_storage_error_is_500_without_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    # A failure a retry cannot fix (constraint, privilege, schema drift) is not an outage:
    # 500 without Retry-After, so that clients do not hammer a broken deployment (§3.5).
    app, repo = build()

    async def rejected(_: UUID) -> None:
        raise StorageError

    monkeypatch.setattr(repo, "get", rejected)
    async with client(app) as c:
        r = await c.get(f"{URL}/{uuid7()}", headers=HEADERS)
    _problem(r, 500, "internal_error")
    assert "retry-after" not in r.headers


# --- app-level fallbacks ------------------------------------------------------------------
# The routes map their own errors; whatever escapes a route, or is raised by the framework
# itself, still answers in the problem format. The probe route stands for "any route".


def _with_probe(endpoint: Callable[..., Awaitable[Any]]) -> SecurityMiddleware:
    app, _ = build()
    inner: FastAPI = app.app  # type: ignore[assignment]
    inner.add_api_route("/probe", endpoint, methods=["GET"])
    return app


@pytest.mark.case("API-10")
async def test_framework_validation_error_is_a_problem_without_the_input() -> None:
    async def typed(limit: int) -> dict[str, int]:
        return {"limit": limit}

    async with client(_with_probe(typed)) as c:
        r = await c.get("/probe", params={"limit": "secret-value"}, headers=HEADERS)
    body = _problem(r, 422, "validation_error")
    assert body["errors"] == [{"field": "request", "reason": "invalid"}]
    assert "secret-value" not in r.text


@pytest.mark.case("API-10")
# Any framework status but 404/405 is a defect, 503 included: the service's own 503 comes from
# StorageUnavailable (test below), never from a stray HTTPException that only looks like it.
@pytest.mark.parametrize("status", [400, 403, 418, 503])
async def test_unexpected_framework_status_is_500(status: int) -> None:
    async def failing() -> None:
        raise StarletteHTTPException(status, detail="secret detail", headers={"X-Leak": "1"})

    async with client(_with_probe(failing)) as c:
        r = await c.get("/probe", headers=HEADERS)
    _problem(r, 500, "internal_error")
    assert "secret" not in r.text
    assert "x-leak" not in r.headers


@pytest.mark.case("API-10")
async def test_storage_unavailable_escaping_a_route_is_503() -> None:
    async def outage() -> None:
        raise StorageUnavailable

    async with client(_with_probe(outage)) as c:
        r = await c.get("/probe", headers=HEADERS)
    _problem(r, 503, "service_unavailable")
    assert r.headers["retry-after"] == "2"


# Not QA-01: that is the contract compared with app.openapi(); this is only its caching.
def test_openapi_schema_is_built_once() -> None:
    app, _ = build()
    inner: FastAPI = app.app  # type: ignore[assignment]
    first = inner.openapi()
    assert inner.openapi() is first
    assert inner.openapi_schema is first
