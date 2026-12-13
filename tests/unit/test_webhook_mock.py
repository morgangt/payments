from __future__ import annotations

import asyncio
import io
import json
import os
import runpy
import socket
import sqlite3
import subprocess
import sys
from collections.abc import AsyncIterator
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import pytest
import uvicorn
from hypothesis import given
from hypothesis import strategies as st

from payments import observability
from payments.adapters.signing import decode_secret, sign
from payments.observability import ALLOWED_FIELDS, JsonFormatter
from tests.vectors import APPENDIX_B
from webhook_mock import cli
from webhook_mock.app import create_app
from webhook_mock.config import (
    DEFAULT_DB_PATH,
    DEFAULT_KEY_FILE,
    DEFAULT_MAX_BODY_BYTES,
    MockSettings,
    load_secret,
)
from webhook_mock.receiver import Reason, Rejected, check_delivery, is_canonical_uuid
from webhook_mock.store import Mode, Scripted, Store

pytestmark = pytest.mark.unit

B2 = APPENDIX_B["b2"]
SECRET_HEX: str = B2["secret"]
SECRET = decode_secret(SECRET_HEX)
BODY: bytes = B2["body"].encode("utf-8")
TS: int = B2["timestamp"]
EVENT_ID: str = B2["event"]["event_id"]
PAYMENT_ID: str = B2["event"]["payment_id"]
OTHER_ID = "0b6a3c1e-5f2d-4e8a-9c7b-1d2e3f4a5b6c"
URL = "/hooks/payments"
LOG_KEYS = {"ts", "level", "service", "logger", "action", *ALLOWED_FIELDS, "error_type", "frames"}
HEADER_NAMES = ("X-Webhook-Id", "X-Webhook-Timestamp", "X-Webhook-Attempt", "X-Webhook-Signature")


def _headers(
    body: bytes = BODY,
    *,
    ts: int = TS,
    event_id: str = EVENT_ID,
    attempt: str = "1",
    secret: bytes = SECRET,
) -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "X-Webhook-Id": event_id,
        "X-Webhook-Timestamp": str(ts),
        "X-Webhook-Attempt": attempt,
        "X-Webhook-Signature": sign(secret, ts, body),
    }


def _body(**changes: Any) -> bytes:
    document = json.loads(BODY)
    data = changes.pop("data", None)
    document.update(changes)
    if isinstance(data, dict):
        document["data"].update(data)
    elif data is not None:
        document["data"] = data
    return json.dumps(document, separators=(",", ":"), sort_keys=True).encode()


@dataclass
class Clock:
    now: float = float(TS)

    def __call__(self) -> float:
        return self.now


@dataclass
class Sleeps:
    calls: list[float] = field(default_factory=list)

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


@pytest.fixture
def secret_file(tmp_path: Path) -> Path:
    path = tmp_path / "webhook_key"
    path.write_text(SECRET_HEX + "\n", encoding="ascii")
    return path


@pytest.fixture
def settings(tmp_path: Path, secret_file: Path) -> MockSettings:
    return MockSettings(db_path=tmp_path / "mock.sqlite3", key_file=secret_file)


@pytest.fixture
def store(settings: MockSettings) -> Store:
    """The test-fixture route to scripted responses (spec §7.1): the same SQLite file."""
    return Store(settings.db_path)


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def sleeps() -> Sleeps:
    return Sleeps()


@pytest.fixture
async def client(
    settings: MockSettings, clock: Clock, sleeps: Sleeps
) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(settings, clock=clock, sleep=sleeps)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://webhook-mock:8080") as c:
        yield c


async def _post(
    client: httpx.AsyncClient,
    body: bytes = BODY,
    headers: dict[str, str] | list[tuple[str, str]] | None = None,
) -> httpx.Response:
    return await client.post(
        URL, content=body, headers=_headers(body) if headers is None else headers
    )


async def _event(client: httpx.AsyncClient, event_id: str = EVENT_ID) -> dict[str, Any]:
    response = await client.get(f"/internal/events/{event_id}")
    assert response.status_code == 200
    payload: dict[str, Any] = response.json()
    return payload


async def _stats(client: httpx.AsyncClient) -> dict[str, Any]:
    response = await client.get("/internal/stats")
    assert response.status_code == 200
    payload: dict[str, Any] = response.json()
    return payload


def _json_logs(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    """Records as the production formatter emits them (allowlisted fields only)."""
    formatter = JsonFormatter("webhook-mock")
    return [
        json.loads(formatter.format(record))
        for record in caplog.records
        if record.name == "webhook_mock"
    ]


async def _assert_rejected(response: httpx.Response, status: int, reason: Reason) -> None:
    assert response.status_code == status
    assert response.json() == {"error": reason.value}


# --- valid deliveries and deduplication ---------------------------------------------------


@pytest.mark.case("WH-02")
async def test_appendix_b_delivery_is_recorded_once(client: httpx.AsyncClient) -> None:
    headers = _headers()
    assert headers["X-Webhook-Signature"] == B2["signature"]
    response = await _post(client)
    assert response.status_code == 200
    assert response.json() == {"result": "recorded"}
    assert await _event(client) == {
        "event_id": EVENT_ID,
        "payment_id": PAYMENT_ID,
        "event_type": "payment.succeeded",
        "status": "succeeded",
        "calls": 1,
        "duplicate_calls": 0,
        "effects": 1,
        "first_received_at": "2026-12-11T12:00:03.000000Z",
        "last_received_at": "2026-12-11T12:00:03.000000Z",
        "last_attempt": 1,
        "recorded_at": "2026-12-11T12:00:03.000000Z",
    }


@pytest.mark.case("WH-07")
async def test_duplicate_returns_2xx_without_second_effect(
    client: httpx.AsyncClient, clock: Clock
) -> None:
    assert (await _post(client)).status_code == 200
    clock.now = TS + 7
    retry = _headers(ts=TS + 7, attempt="2")
    response = await _post(client, headers=retry)
    assert response.status_code == 200
    assert response.json() == {"result": "duplicate"}
    event = await _event(client)
    assert (event["calls"], event["effects"], event["duplicate_calls"]) == (2, 1, 1)
    assert event["last_attempt"] == 2
    assert event["first_received_at"] == "2026-12-11T12:00:03.000000Z"
    assert event["last_received_at"] == "2026-12-11T12:00:10.000000Z"
    assert event["recorded_at"] == "2026-12-11T12:00:03.000000Z"


@pytest.mark.case("WH-07")
async def test_concurrent_duplicates_apply_one_effect(client: httpx.AsyncClient) -> None:
    responses = await asyncio.gather(*(_post(client) for _ in range(12)))
    assert {r.status_code for r in responses} == {200}
    results = sorted(r.json()["result"] for r in responses)
    assert results == ["duplicate"] * 11 + ["recorded"]
    event = await _event(client)
    assert (event["calls"], event["effects"], event["duplicate_calls"]) == (12, 1, 11)


async def test_failed_event_is_accepted(client: httpx.AsyncClient) -> None:
    body = _body(
        event_id=OTHER_ID,
        event_type="payment.failed",
        data={"status": "failed", "failure_code": "declined"},
    )
    response = await _post(client, body, _headers(body, event_id=OTHER_ID))
    assert response.status_code == 200
    event = await _event(client, OTHER_ID)
    assert (event["event_type"], event["status"], event["effects"]) == (
        "payment.failed",
        "failed",
        1,
    )


@pytest.mark.parametrize("content_type", ["application/json; charset=utf-8", "Application/JSON"])
async def test_tolerated_content_type_spellings(
    client: httpx.AsyncClient, content_type: str
) -> None:
    headers = _headers() | {"Content-Type": content_type}
    assert (await _post(client, headers=headers)).status_code == 200


async def test_body_exactly_at_limit_is_accepted(
    tmp_path: Path, secret_file: Path, clock: Clock
) -> None:
    settings = MockSettings(
        db_path=tmp_path / "small.sqlite3", key_file=secret_file, max_body_bytes=400
    )
    body = BODY + b" " * (400 - len(BODY))
    app = create_app(settings, clock=clock)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://m") as c:
        assert (await _post(c, body)).status_code == 200
        too_big = body + b" "
        await _assert_rejected(await _post(c, too_big), 413, Reason.BODY_TOO_LARGE)


# --- rejections ---------------------------------------------------------------------------


async def test_wrong_secret_is_rejected(client: httpx.AsyncClient) -> None:
    headers = _headers(secret=bytes(32))
    await _assert_rejected(await _post(client, headers=headers), 401, Reason.BAD_SIGNATURE)
    assert (await client.get(f"/internal/events/{EVENT_ID}")).status_code == 404


@pytest.mark.parametrize("position", [0, 1, len(BODY) // 2, len(BODY) - 1])
async def test_tampered_body_byte_is_rejected(client: httpx.AsyncClient, position: int) -> None:
    tampered = bytearray(BODY)
    tampered[position] ^= 0x01
    response = await _post(client, bytes(tampered), _headers())
    await _assert_rejected(response, 401, Reason.BAD_SIGNATURE)


@pytest.mark.parametrize(
    "signature",
    [
        "v1=" + "0" * 64,
        B2["signature"].upper(),
        B2["signature"][3:],
        "v2=" + B2["signature"][3:],
        B2["signature"] + "0",
        B2["signature"][:-1],
        "",
    ],
)
async def test_malformed_or_wrong_signature_is_rejected(
    client: httpx.AsyncClient, signature: str
) -> None:
    headers = _headers() | {"X-Webhook-Signature": signature}
    await _assert_rejected(await _post(client, headers=headers), 401, Reason.BAD_SIGNATURE)


@pytest.mark.case("WH-04")
@pytest.mark.parametrize("skew", [-300, 0, 300])
async def test_timestamp_window_is_inclusive(
    client: httpx.AsyncClient, clock: Clock, skew: int
) -> None:
    clock.now = TS + skew
    assert (await _post(client)).status_code == 200


@pytest.mark.case("WH-04")
@pytest.mark.parametrize("skew", [-301, 301, -86_400, 86_400])
async def test_stale_and_future_timestamps_are_rejected(
    client: httpx.AsyncClient, clock: Clock, skew: int
) -> None:
    clock.now = TS + skew
    await _assert_rejected(await _post(client), 401, Reason.STALE_TIMESTAMP)
    assert (await client.get(f"/internal/events/{EVENT_ID}")).status_code == 404


@pytest.mark.case("WH-04")
async def test_fractional_clock_is_truncated_to_seconds(
    client: httpx.AsyncClient, clock: Clock
) -> None:
    clock.now = TS + 300.999
    assert (await _post(client)).status_code == 200


@pytest.mark.parametrize("timestamp", ["", "abc", "-1", "+1796990403", "1796990403.0", "1" * 13])
async def test_malformed_timestamp_is_rejected(client: httpx.AsyncClient, timestamp: str) -> None:
    headers = _headers() | {"X-Webhook-Timestamp": timestamp}
    await _assert_rejected(await _post(client, headers=headers), 401, Reason.STALE_TIMESTAMP)


@pytest.mark.case("WH-05")
async def test_header_id_differs_from_body(client: httpx.AsyncClient) -> None:
    headers = _headers(event_id=OTHER_ID)
    await _assert_rejected(await _post(client, headers=headers), 400, Reason.ID_MISMATCH)
    for event_id in (EVENT_ID, OTHER_ID):
        assert (await client.get(f"/internal/events/{event_id}")).status_code == 404
    assert (await _stats(client))["rejected"] == {"id_mismatch": 1}


@pytest.mark.case("WH-05")
async def test_body_id_differs_from_header(client: httpx.AsyncClient) -> None:
    body = _body(event_id=OTHER_ID)
    response = await _post(client, body, _headers(body))
    await _assert_rejected(response, 400, Reason.ID_MISMATCH)


@pytest.mark.case("WH-05")
async def test_id_comparison_is_exact(client: httpx.AsyncClient) -> None:
    body = _body(event_id=EVENT_ID.upper())
    response = await _post(client, body, _headers(body))
    await _assert_rejected(response, 400, Reason.ID_MISMATCH)


@pytest.mark.parametrize("name", HEADER_NAMES)
async def test_missing_header_is_rejected(client: httpx.AsyncClient, name: str) -> None:
    headers = _headers()
    del headers[name]
    await _assert_rejected(await _post(client, headers=headers), 400, Reason.MISSING_HEADER)


@pytest.mark.parametrize("name", HEADER_NAMES)
async def test_duplicated_header_is_rejected(client: httpx.AsyncClient, name: str) -> None:
    pairs = [*_headers().items(), (name, _headers()[name])]
    await _assert_rejected(await _post(client, headers=pairs), 400, Reason.DUPLICATE_HEADER)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("X-Webhook-Id", EVENT_ID.upper()),
        ("X-Webhook-Id", EVENT_ID.replace("-", "")),
        ("X-Webhook-Id", "{" + EVENT_ID + "}"),
        ("X-Webhook-Id", "not-a-uuid"),
        ("X-Webhook-Attempt", "0"),
        ("X-Webhook-Attempt", "4"),
        ("X-Webhook-Attempt", "01"),
        ("X-Webhook-Attempt", "-1"),
        ("X-Webhook-Attempt", "one"),
        ("X-Webhook-Attempt", "1000"),
    ],
)
async def test_invalid_header_value_is_rejected(
    client: httpx.AsyncClient, name: str, value: str
) -> None:
    headers = _headers() | {name: value}
    await _assert_rejected(await _post(client, headers=headers), 400, Reason.INVALID_HEADER)


@pytest.mark.parametrize("attempt", ["1", "2", "3"])
async def test_every_documented_attempt_is_accepted(
    client: httpx.AsyncClient, attempt: str
) -> None:
    response = await _post(client, headers=_headers(attempt=attempt))
    assert response.status_code == 200
    assert (await _event(client))["last_attempt"] == int(attempt)


@pytest.mark.parametrize(
    "content_type",
    [
        None,
        "text/plain",
        "application/jsonx",
        "application/x-www-form-urlencoded",
        "application/json; charset=latin-1",
        "multipart/form-data; boundary=x",
    ],
)
async def test_wrong_content_type_is_rejected(
    client: httpx.AsyncClient, content_type: str | None
) -> None:
    headers = _headers()
    del headers["Content-Type"]
    if content_type is not None:
        headers["Content-Type"] = content_type
    response = await _post(client, headers=headers)
    await _assert_rejected(response, 415, Reason.UNSUPPORTED_MEDIA_TYPE)


async def test_duplicated_content_type_is_rejected(client: httpx.AsyncClient) -> None:
    pairs = [*_headers().items(), ("Content-Type", "application/json")]
    response = await _post(client, headers=pairs)
    await _assert_rejected(response, 415, Reason.UNSUPPORTED_MEDIA_TYPE)


async def test_oversized_body_is_rejected(client: httpx.AsyncClient) -> None:
    body = BODY + b" " * (DEFAULT_MAX_BODY_BYTES + 1 - len(BODY))
    await _assert_rejected(await _post(client, body), 413, Reason.BODY_TOO_LARGE)


async def test_oversized_streamed_body_is_rejected(client: httpx.AsyncClient) -> None:
    async def chunks() -> AsyncIterator[bytes]:
        for _ in range(DEFAULT_MAX_BODY_BYTES // 1024 + 2):
            yield b" " * 1024

    response = await client.post(URL, content=chunks(), headers=_headers())
    await _assert_rejected(response, 413, Reason.BODY_TOO_LARGE)


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"not json",
        b"[]",
        b'"' + EVENT_ID.encode() + b'"',
        b"\xef\xbb\xbf" + BODY,
        b'{"event_id":"' + EVENT_ID.encode() + b'","event_id":"' + EVENT_ID.encode() + b'"}',
        _body(event_id=None),
        _body(event_type="payment.refunded"),
        _body(event_type=1),
        _body(data=[]),
        _body(event_type="payment.failed"),
        _body(data={"status": "pending"}),
        _body(data={"payment_id": PAYMENT_ID.upper()}),
        _body(data={"payment_id": 7}),
    ],
)
async def test_signed_but_malformed_body_is_rejected(
    client: httpx.AsyncClient, body: bytes
) -> None:
    response = await _post(client, body, _headers(body))
    await _assert_rejected(response, 400, Reason.MALFORMED_BODY)


@pytest.mark.case("WH-07")
async def test_same_id_with_different_body_is_a_conflict(client: httpx.AsyncClient) -> None:
    assert (await _post(client)).status_code == 200
    body = _body(event_type="payment.failed", data={"status": "failed"})
    await _assert_rejected(await _post(client, body, _headers(body)), 409, Reason.EVENT_CONFLICT)
    event = await _event(client)
    assert (event["calls"], event["effects"], event["status"]) == (1, 1, "succeeded")
    assert (await _stats(client))["rejected"] == {"event_conflict": 1}


async def test_responses_and_logs_never_contain_secrets(
    client: httpx.AsyncClient, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("DEBUG", logger="webhook_mock")
    responses = [
        await _post(client),
        await _post(client, headers=_headers(secret=bytes(32))),
        await _post(client, headers=_headers(event_id=OTHER_ID)),
        await client.get(f"/internal/events/{EVENT_ID}"),
        await client.get("/internal/stats"),
    ]
    forbidden = [SECRET_HEX, B2["signature"], B2["signature"][3:], sign(bytes(32), TS, BODY)]
    logged = _json_logs(caplog)
    for text in [*(r.text for r in responses), *map(json.dumps, logged)]:
        for value in forbidden:
            assert value not in text
    assert all(set(entry) <= LOG_KEYS for entry in logged)


async def test_deliveries_are_logged_with_allowed_fields(
    client: httpx.AsyncClient, store: Store, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="webhook_mock")
    store.push_scripted(Scripted(Mode.RESPOND, 503))
    await _post(client)
    await _post(client, headers=_headers(attempt="2"))
    await _post(client, headers=_headers(attempt="3"))
    await _post(client, headers=_headers(secret=bytes(32)))
    body = _body(data={"amount": "1.00"})
    await _post(client, body, _headers(body))
    entries = [
        {k: v for k, v in entry.items() if k not in {"ts", "service", "logger"}}
        for entry in _json_logs(caplog)
    ]
    common = {"event_id": EVENT_ID}
    assert entries == [
        {
            "level": "INFO",
            "action": "mock.delivery.scripted",
            **common,
            "attempt": 1,
            "kind": "respond",
            "http_status": 503,
        },
        {
            "level": "INFO",
            "action": "mock.delivery.recorded",
            **common,
            "attempt": 2,
            "http_status": 200,
        },
        {
            "level": "INFO",
            "action": "mock.delivery.duplicate",
            **common,
            "attempt": 3,
            "http_status": 200,
        },
        {
            "level": "WARNING",
            "action": "mock.delivery.rejected",
            "reason": "bad_signature",
            "http_status": 401,
        },
        {
            "level": "WARNING",
            "action": "mock.delivery.rejected",
            **common,
            "reason": "event_conflict",
            "http_status": 409,
        },
    ]


# --- scripted responses -------------------------------------------------------------------


@pytest.mark.case("WH-07")
async def test_scripted_500_twice_then_success(client: httpx.AsyncClient, store: Store) -> None:
    store.push_scripted(Scripted(Mode.RESPOND, 500), times=2)
    statuses = [
        (await _post(client, headers=_headers(attempt=str(n)))).status_code for n in (1, 2, 3)
    ]
    assert statuses == [500, 500, 200]
    event = await _event(client)
    assert (event["calls"], event["effects"], event["last_attempt"]) == (3, 1, 3)
    assert event["recorded_at"] == event["last_received_at"]
    assert store.pending_scripted() == []


async def test_scripted_error_before_first_success_records_nothing(
    client: httpx.AsyncClient, store: Store
) -> None:
    store.push_scripted(Scripted(Mode.RESPOND, 503))
    response = await _post(client)
    assert response.status_code == 503
    assert response.json() == {"result": "scripted"}
    event = await _event(client)
    assert (event["calls"], event["effects"], event["recorded_at"]) == (1, 0, None)


@pytest.mark.parametrize("status", [301, 404, 429])
async def test_scripted_non_5xx_errors(
    client: httpx.AsyncClient, store: Store, status: int
) -> None:
    store.push_scripted(Scripted(Mode.RESPOND, status))
    assert (await _post(client)).status_code == status
    assert (await _event(client))["effects"] == 0


async def test_scripted_2xx_records_the_event(client: httpx.AsyncClient, store: Store) -> None:
    store.push_scripted(Scripted(Mode.RESPOND, 202))
    response = await _post(client)
    assert response.status_code == 202
    assert response.json() == {"result": "recorded"}
    assert (await _event(client))["effects"] == 1


@pytest.mark.case("WH-07", "FLT-06")
async def test_accept_then_fail_keeps_one_effect(client: httpx.AsyncClient, store: Store) -> None:
    store.push_scripted(Scripted(Mode.ACCEPT_THEN_FAIL, 500))
    lost = await _post(client)
    assert lost.status_code == 500
    assert lost.json() == {"result": "recorded"}
    retry = await _post(client, headers=_headers(attempt="2"))
    assert retry.status_code == 200
    assert retry.json() == {"result": "duplicate"}
    event = await _event(client)
    assert (event["calls"], event["effects"], event["duplicate_calls"]) == (2, 1, 1)


async def test_scripted_delay_is_played_after_the_write(
    client: httpx.AsyncClient, store: Store, sleeps: Sleeps
) -> None:
    store.push_scripted(Scripted(Mode.RESPOND, 200, delay_seconds=1.5))
    assert (await _post(client)).status_code == 200
    assert sleeps.calls == [1.5]
    assert (await _post(client)).status_code == 200
    assert sleeps.calls == [1.5]


async def test_scripted_drop_in_process_fails_the_call(
    client: httpx.AsyncClient, store: Store, sleeps: Sleeps
) -> None:
    store.push_scripted(Scripted(Mode.DROP, delay_seconds=0.25))
    with pytest.raises(ConnectionAbortedError):
        await _post(client)
    assert sleeps.calls == [0.25]
    event = await _event(client)
    assert (event["calls"], event["effects"]) == (1, 0)


async def test_rejected_calls_do_not_consume_scripted_responses(
    client: httpx.AsyncClient, store: Store
) -> None:
    store.push_scripted(Scripted(Mode.RESPOND, 500))
    await _assert_rejected(
        await _post(client, headers=_headers(secret=bytes(32))), 401, Reason.BAD_SIGNATURE
    )
    assert (await _post(client)).status_code == 500
    assert (await _post(client)).status_code == 200


async def test_conflict_does_not_consume_scripted_responses(
    client: httpx.AsyncClient, store: Store
) -> None:
    assert (await _post(client)).status_code == 200
    store.push_scripted(Scripted(Mode.RESPOND, 500))
    body = _body(data={"amount": "1.00"})
    assert (await _post(client, body, _headers(body))).status_code == 409
    assert len(store.pending_scripted()) == 1


@pytest.mark.parametrize(
    ("mode", "status", "delay"),
    [
        (Mode.RESPOND, None, 0.0),
        (Mode.RESPOND, 199, 0.0),
        (Mode.RESPOND, 600, 0.0),
        (Mode.RESPOND, 500, -0.1),
        (Mode.RESPOND, 500, 60.5),
        (Mode.DROP, 500, 0.0),
        (Mode.ACCEPT_THEN_FAIL, 200, 0.0),
        (Mode.ACCEPT_THEN_FAIL, None, 0.0),
    ],
)
def test_invalid_scripted_responses(mode: Mode, status: int | None, delay: float) -> None:
    with pytest.raises(ValueError, match=r"delay|status"):
        Scripted(mode, status, delay)


def test_push_scripted_needs_positive_times(store: Store) -> None:
    store.initialize()
    with pytest.raises(ValueError, match="times"):
        store.push_scripted(Scripted(Mode.RESPOND, 500), times=0)


# --- internal routes and health -----------------------------------------------------------


async def test_unknown_event_is_404(client: httpx.AsyncClient) -> None:
    response = await client.get(f"/internal/events/{OTHER_ID}")
    assert response.status_code == 404
    assert response.json() == {"error": "not_found"}


@pytest.mark.parametrize("event_id", ["not-a-uuid", "1", "9ed0379a-c6e1-484d-b54d-44c5bf79c21"])
async def test_invalid_event_id_is_422_without_echo(
    client: httpx.AsyncClient, event_id: str
) -> None:
    response = await client.get(f"/internal/events/{event_id}")
    assert response.status_code == 422
    assert response.json() == {"error": "invalid_event_id"}


async def test_event_lookup_normalizes_uuid_spelling(client: httpx.AsyncClient) -> None:
    assert (await _post(client)).status_code == 200
    assert (await _event(client, EVENT_ID.upper()))["event_id"] == EVENT_ID


async def test_stats_count_calls_effects_and_rejections(
    client: httpx.AsyncClient, store: Store
) -> None:
    store.push_scripted(Scripted(Mode.RESPOND, 500), times=3)
    assert (await _stats(client))["scripted_pending"] == 3
    await _post(client)
    await _post(client)
    await _post(client, headers=_headers(secret=bytes(32)))
    await _post(client, headers=_headers(event_id=OTHER_ID))
    await _post(client, BODY + b" " * DEFAULT_MAX_BODY_BYTES)
    await _post(client)
    await _post(client)
    assert await _stats(client) == {
        "events": 1,
        "recorded": 1,
        "calls": 4,
        "duplicate_calls": 0,
        "effects": 1,
        "rejected": {"bad_signature": 1, "body_too_large": 1, "id_mismatch": 1},
        "rejected_total": 3,
        "scripted_pending": 0,
    }


async def test_internal_routes_do_not_accept_writes(client: httpx.AsyncClient) -> None:
    for path in (f"/internal/events/{EVENT_ID}", "/internal/stats", "/health"):
        assert (await client.post(path)).status_code == 405
    assert (await client.get("/internal/next")).status_code == 404
    assert (await client.get("/docs")).status_code == 404
    assert (await client.get("/openapi.json")).status_code == 404
    assert (await client.get(URL)).status_code == 405


async def test_health_ok(client: httpx.AsyncClient) -> None:
    response = await client.get("/health")
    assert (response.status_code, response.json()) == (200, {"status": "ok"})


async def test_health_reports_broken_storage(
    client: httpx.AsyncClient, settings: MockSettings
) -> None:
    with closing(sqlite3.connect(settings.db_path, autocommit=True)) as conn:
        conn.execute("DROP TABLE scripted_responses")
    response = await client.get("/health")
    assert (response.status_code, response.json()) == (503, {"status": "unavailable"})


# --- storage and configuration ------------------------------------------------------------


async def test_database_uses_wal(client: httpx.AsyncClient, settings: MockSettings) -> None:
    with closing(sqlite3.connect(settings.db_path, autocommit=True)) as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"


def test_initialize_requires_wal() -> None:
    with pytest.raises(RuntimeError, match="WAL"):
        Store(Path(":memory:")).initialize()


def test_failed_transaction_is_rolled_back(store: Store) -> None:
    store.initialize()

    def violate_check() -> None:
        with store._transaction() as conn:
            conn.execute("INSERT INTO rejections (reason, count) VALUES ('x', 1)")
            conn.execute("INSERT INTO rejections (reason, count) VALUES ('y', 0)")

    with pytest.raises(sqlite3.IntegrityError):
        violate_check()
    assert store.stats().rejected == {}


def test_settings_from_env() -> None:
    assert MockSettings.from_env({}) == MockSettings(
        db_path=DEFAULT_DB_PATH, key_file=DEFAULT_KEY_FILE, max_body_bytes=DEFAULT_MAX_BODY_BYTES
    )
    custom = MockSettings.from_env(
        {"MOCK_DB_PATH": "/var/mock.db", "MOCK_WEBHOOK_KEY_FILE": "/run/secrets/k"}
    )
    assert (custom.db_path, custom.key_file) == (Path("/var/mock.db"), Path("/run/secrets/k"))


def test_settings_default_to_process_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MOCK_DB_PATH", "/srv/mock.sqlite3")
    assert MockSettings.from_env().db_path == Path("/srv/mock.sqlite3")


def test_create_app_reads_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, secret_file: Path
) -> None:
    monkeypatch.setenv("MOCK_DB_PATH", str(tmp_path / "env.sqlite3"))
    monkeypatch.setenv("MOCK_WEBHOOK_KEY_FILE", str(secret_file))
    create_app()
    assert (tmp_path / "env.sqlite3").exists()


@pytest.mark.parametrize(
    "content",
    [b"", b"abc", SECRET_HEX[:-1].encode(), SECRET_HEX.encode() + b"0", "é".encode() * 32],
)
def test_bad_secret_file_fails_start(tmp_path: Path, content: bytes) -> None:
    path = tmp_path / "webhook_key"
    path.write_bytes(content)
    with pytest.raises(RuntimeError, match="webhook secret") as exc:
        create_app(MockSettings(db_path=tmp_path / "m.sqlite3", key_file=path))
    assert SECRET_HEX[:16] not in str(exc.value)


def test_missing_secret_file_fails_start(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="not readable"):
        load_secret(tmp_path / "absent")


def test_secret_tolerates_trailing_newline(secret_file: Path) -> None:
    assert load_secret(secret_file) == SECRET


# --- pure receiver checks (property-based) ------------------------------------------------


def _pairs(headers: dict[str, str]) -> list[tuple[str, str]]:
    return [(key.lower(), value) for key, value in headers.items()]


@pytest.mark.case("WH-04")
@given(st.integers(min_value=-300, max_value=300))
def test_property_window_accepts_inclusive_range(skew: int) -> None:
    delivery = check_delivery(_pairs(_headers()), BODY, secret=SECRET, now=TS + skew)
    assert (delivery.event_id, delivery.payment_id, delivery.attempt) == (EVENT_ID, PAYMENT_ID, 1)


@pytest.mark.case("WH-04")
@given(st.integers(min_value=301, max_value=10**9), st.sampled_from([-1, 1]))
def test_property_window_rejects_outside(distance: int, sign_: int) -> None:
    with pytest.raises(Rejected) as exc:
        check_delivery(_pairs(_headers()), BODY, secret=SECRET, now=TS + sign_ * distance)
    assert exc.value.reason is Reason.STALE_TIMESTAMP


@given(st.integers(min_value=0, max_value=len(BODY) - 1), st.integers(min_value=1, max_value=255))
def test_property_any_tampered_byte_is_rejected(position: int, mask: int) -> None:
    tampered = bytearray(BODY)
    tampered[position] ^= mask
    with pytest.raises(Rejected) as exc:
        check_delivery(_pairs(_headers()), bytes(tampered), secret=SECRET, now=TS)
    assert exc.value.reason is Reason.BAD_SIGNATURE


@pytest.mark.case("WH-05")
@given(st.uuids())
def test_property_foreign_header_id_is_a_mismatch(other: UUID) -> None:
    header_id = str(other)
    if header_id == EVENT_ID:
        return
    with pytest.raises(Rejected) as exc:
        check_delivery(_pairs(_headers(event_id=header_id)), BODY, secret=SECRET, now=TS)
    assert exc.value.reason is Reason.ID_MISMATCH
    assert exc.value.status_code == 400


@given(st.uuids())
def test_property_only_canonical_uuid_spelling(value: UUID) -> None:
    text = str(value)
    assert is_canonical_uuid(text)
    assert not is_canonical_uuid(value.hex)
    assert not is_canonical_uuid("{" + text + "}")
    assert not is_canonical_uuid(f"urn:uuid:{text}")
    assert is_canonical_uuid(text.upper()) == (text.upper() == text)


# --- CLI ----------------------------------------------------------------------------------


def _cli(db: Path, *argv: str) -> tuple[int, Any]:
    out = io.StringIO()
    code = cli.main(["--db", str(db), *argv], env={}, out=out)
    return code, json.loads(out.getvalue()) if out.getvalue() else None


def test_cli_queues_scripted_responses_in_order(tmp_path: Path) -> None:
    db = tmp_path / "cli.sqlite3"
    assert _cli(db, "next", "--status", "500", "--times", "2") == (
        0,
        {"queued": 2, "mode": "respond", "status": 500, "delay_seconds": 0.0},
    )
    assert _cli(db, "next", "--drop", "--delay", "1.5")[0] == 0
    assert _cli(db, "next", "--accept-then-fail")[0] == 0
    assert _cli(db, "next", "--accept-then-fail", "--status", "502")[0] == 0
    assert _cli(db, "next", "--status", "204")[0] == 0
    assert _cli(db, "queue") == (
        0,
        [
            {"mode": "respond", "status": 500, "delay_seconds": 0.0},
            {"mode": "respond", "status": 500, "delay_seconds": 0.0},
            {"mode": "drop", "status": None, "delay_seconds": 1.5},
            {"mode": "accept_then_fail", "status": 500, "delay_seconds": 0.0},
            {"mode": "accept_then_fail", "status": 502, "delay_seconds": 0.0},
            {"mode": "respond", "status": 204, "delay_seconds": 0.0},
        ],
    )
    assert _cli(db, "clear") == (0, {"cleared": 6})
    assert _cli(db, "queue") == (0, [])


@pytest.mark.parametrize(
    "argv",
    [
        ["next"],
        ["next", "--status", "99"],
        ["next", "--status", "600"],
        ["next", "--status", "500", "--times", "0"],
        ["next", "--status", "500", "--times", "101"],
        ["next", "--status", "500", "--delay", "61"],
        ["next", "--status", "500", "--delay", "-1"],
        ["next", "--drop", "--status", "500"],
        ["next", "--drop", "--accept-then-fail"],
        ["next", "--accept-then-fail", "--status", "200"],
        ["next", "--status", "abc"],
        ["event", "not-a-uuid"],
        ["unknown"],
        [],
    ],
)
def test_cli_rejects_invalid_arguments(
    tmp_path: Path, argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    db = tmp_path / "cli.sqlite3"
    with pytest.raises(SystemExit) as exc:
        cli.main(["--db", str(db), *argv], env={}, out=io.StringIO())
    assert exc.value.code == 2
    if db.exists():
        assert Store(db).pending_scripted() == []
    capsys.readouterr()


async def test_cli_scripts_the_running_app(
    client: httpx.AsyncClient, settings: MockSettings
) -> None:
    assert _cli(settings.db_path, "next", "--status", "500")[0] == 0
    assert (await _post(client)).status_code == 500
    assert (await _post(client)).status_code == 200
    code, event = _cli(settings.db_path, "event", EVENT_ID)
    assert code == 0
    assert (event["calls"], event["effects"]) == (2, 1)
    assert _cli(settings.db_path, "event", OTHER_ID) == (1, {"error": "not_found"})
    code, stats = _cli(settings.db_path, "stats")
    assert (code, stats["calls"], stats["effects"], stats["rejected_total"]) == (0, 2, 1, 0)


def test_cli_uses_mock_db_path_from_environment(tmp_path: Path) -> None:
    db = tmp_path / "env.sqlite3"
    out = io.StringIO()
    assert cli.main(["next", "--status", "503"], env={"MOCK_DB_PATH": str(db)}, out=out) == 0
    assert Store(db).pending_scripted() == [Scripted(Mode.RESPOND, 503)]


def test_cli_runs_as_module(tmp_path: Path) -> None:
    db = tmp_path / "module.sqlite3"
    env = {**os.environ, "PYTHONPATH": str(Path(cli.__file__).parents[1])}
    result = subprocess.run(
        [sys.executable, "-m", "webhook_mock.cli", "--db", str(db), "stats"],
        capture_output=True,
        text=True,
        env=env,
        check=False,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["events"] == 0


def test_cli_default_output_is_stdout(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["--db", str(tmp_path / "o.sqlite3"), "queue"]) == 0
    assert json.loads(capsys.readouterr().out) == []


def test_main_module_starts_uvicorn_factory(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    configured: list[tuple[str, str]] = []
    monkeypatch.setattr(uvicorn, "run", lambda *a, **kw: calls.append((a, kw)))
    monkeypatch.setattr(observability, "configure_logging", lambda *a: configured.append(a))
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("MOCK_PORT", "18080")
    monkeypatch.delenv("MOCK_HOST", raising=False)
    runpy.run_module("webhook_mock", run_name="__main__")
    assert calls == [
        (
            ("webhook_mock.app:create_app",),
            {
                "factory": True,
                "host": "0.0.0.0",
                "port": 18080,
                "proxy_headers": False,
                "server_header": False,
                "access_log": False,
                "log_config": None,
            },
        )
    ]
    assert configured == [("webhook-mock", "DEBUG")]


# --- real server: connection drop and healthcheck -----------------------------------------


@pytest.fixture
async def server(settings: MockSettings, clock: Clock) -> AsyncIterator[int]:
    app = create_app(settings, clock=clock)
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port: int = sock.getsockname()[1]
    config = uvicorn.Config(app, log_config=None, access_log=False, lifespan="on")
    instance = uvicorn.Server(config)
    task = asyncio.create_task(instance.serve(sockets=[sock]))
    try:
        while not instance.started:
            await asyncio.sleep(0.01)
        yield port
    finally:
        instance.should_exit = True
        await task
        sock.close()


async def test_scripted_drop_closes_connection_without_reply(server: int, store: Store) -> None:
    store.push_scripted(Scripted(Mode.DROP))
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{server}", trust_env=False) as c:
        with pytest.raises(httpx.RemoteProtocolError):
            await _post(c)
        response = await _post(c, headers=_headers(attempt="2"))
        assert response.status_code == 200
        assert response.json() == {"result": "recorded"}
        event = await _event(c)
    assert (event["calls"], event["effects"], event["last_attempt"]) == (2, 1, 2)


async def test_cli_health_probe(server: int) -> None:
    assert await asyncio.to_thread(cli.main, ["health"], env={"MOCK_PORT": str(server)}) == 0


def test_cli_health_probe_fails_without_server() -> None:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    assert cli.main(["health"], env={"MOCK_PORT": str(port)}) == 1


@pytest.mark.parametrize("status", [204, 205, 304])
async def test_scripted_bodiless_status_keeps_the_connection(
    server: int, store: Store, status: int, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("WARNING")
    store.push_scripted(Scripted(Mode.RESPOND, status))
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{server}", trust_env=False) as c:
        response = await _post(c)
        assert response.status_code == status
        assert response.content == b""
        follow_up = await _post(c, headers=_headers(attempt="2"))
        assert follow_up.status_code == 200
        event = await _event(c)
    assert (event["calls"], event["effects"]) == (2, 1)
    # A body after 204/304 makes h11 fail inside uvicorn and tear the connection down.
    assert not [r for r in caplog.records if r.levelname in {"ERROR", "CRITICAL"}]


async def test_scripted_accept_then_fail_over_real_server(server: int, store: Store) -> None:
    store.push_scripted(Scripted(Mode.ACCEPT_THEN_FAIL, 502))
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{server}", trust_env=False) as c:
        lost = await _post(c)
        assert (lost.status_code, lost.json()) == (502, {"result": "recorded"})
        assert (await _post(c, headers=_headers(attempt="2"))).json() == {"result": "duplicate"}


# --- raw ASGI: client disconnect and declared length ---------------------------------------


async def _call_raw(
    app: Any, headers: list[tuple[bytes, bytes]], messages: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": URL,
        "raw_path": URL.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": headers,
        "client": ("127.0.0.1", 50000),
        "server": ("127.0.0.1", 8080),
    }
    inbox = list(messages)
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        assert inbox, "the app read more than the test provided"
        return inbox.pop(0)

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    await app(scope, receive, send)
    return sent


def _raw_headers(**overrides: str) -> list[tuple[bytes, bytes]]:
    headers = {k.lower(): v for k, v in _headers().items()} | overrides
    return [(k.encode(), v.encode()) for k, v in headers.items()]


async def test_client_disconnect_mid_body_is_quiet(
    settings: MockSettings, clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("DEBUG")
    app = create_app(settings, clock=clock)
    messages: list[dict[str, Any]] = [
        {"type": "http.request", "body": BODY[:100], "more_body": True},
        {"type": "http.disconnect"},
    ]
    await _call_raw(app, _raw_headers(**{"content-length": str(len(BODY))}), messages)
    assert not [r for r in caplog.records if r.levelname in {"ERROR", "CRITICAL"}]
    assert [e["action"] for e in _json_logs(caplog)] == ["mock.delivery.client_disconnected"]
    stats = Store(settings.db_path).stats()
    assert (stats.calls, stats.rejected) == (0, {})


@pytest.mark.parametrize("declared", [str(DEFAULT_MAX_BODY_BYTES + 1), "9" * 13, "9" * 5000])
async def test_declared_length_above_limit_is_rejected_unread(
    settings: MockSettings, clock: Clock, declared: str
) -> None:
    app = create_app(settings, clock=clock)
    sent = await _call_raw(app, _raw_headers(**{"content-length": declared}), [])
    assert sent[0]["status"] == 413
    assert json.loads(sent[1]["body"]) == {"error": "body_too_large"}


@pytest.mark.parametrize("declared", ["abc", "-1", "١٢٣"])
async def test_unusable_declared_length_falls_back_to_reading(
    settings: MockSettings, clock: Clock, declared: str
) -> None:
    app = create_app(settings, clock=clock)
    messages = [{"type": "http.request", "body": BODY, "more_body": False}]
    sent = await _call_raw(app, _raw_headers(**{"content-length": declared}), messages)
    assert sent[0]["status"] == 200


async def test_duplicated_declared_length_falls_back_to_reading(
    settings: MockSettings, clock: Clock
) -> None:
    app = create_app(settings, clock=clock)
    headers = [*_raw_headers(), (b"content-length", b"1"), (b"content-length", b"999999")]
    messages = [{"type": "http.request", "body": BODY, "more_body": False}]
    sent = await _call_raw(app, headers, messages)
    assert sent[0]["status"] == 200
