"""``tools/smoke.py`` against the real API app and the real webhook mock, in process.

No Docker: both ASGI apps sit behind one transport that routes by host (``api`` and
``webhook-mock``). The consumer is played by :class:`Worker`, a hook that runs when the smoke
client polls the payment: it finalises the record in the fake repository and delivers the
signed event to the mock exactly like the real worker would (up to three attempts).
"""

from __future__ import annotations

import asyncio
import json
import re
import subprocess
import sys
import tempfile
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import UUID, uuid7

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st
from tools import smoke
from tools.smoke import read_api_key

from payments.adapters.signing import PaymentEvent, event_body, sign, webhook_headers
from payments.domain.constants import FailureCode, PaymentStatus, WebhookStatus
from tests.api_support import API_KEY, build
from tests.fakes import FakeRepository
from webhook_mock.app import create_app as create_mock
from webhook_mock.config import MockSettings
from webhook_mock.store import Mode, Scripted, Store

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
WEBHOOK_SECRET_HEX = "5e" * 32
WEBHOOK_SECRET = bytes.fromhex(WEBHOOK_SECRET_HEX)
TS = 1_796_000_000  # the mock's clock and the signing time agree
API_HOST = "api"
MOCK_HOST = "webhook-mock"
PAYMENT_PATH = re.compile(r"/api/v1/payments/([0-9a-f-]{36})")
LINE = re.compile(r"smoke: (ok|FAIL) +[a-z-]+ +\d+ ms(  .+)?")
STEPS = ["api-key", "live", "ready", "create", "replay", "conflict", "final", "webhook", "mock"]

type Tamper = Callable[[httpx.Request, httpx.Response], Awaitable[httpx.Response]]


# --- the in-process stack ------------------------------------------------------------------


@dataclass
class FakeTime:
    """Monotonic clock and sleep for the tool; sleeping only moves the clock."""

    now: float = 1000.0
    sleeps: list[float] = field(default_factory=list)

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@dataclass
class Worker:
    """Plays the consumer when the payment is polled.

    ``outcome`` ``None`` keeps the payment pending. ``deliver`` sends the signed event to the
    mock with up to three attempts; ``report`` overrides the delivery status the API shows
    afterwards (a stuck or lying worker).
    """

    repo: FakeRepository
    mock: httpx.AsyncBaseTransport
    outcome: PaymentStatus | None = PaymentStatus.SUCCEEDED
    deliver: bool = True
    report: WebhookStatus | None = None
    after_polls: int = 1
    polls: int = 0
    attempts: list[int] = field(default_factory=list)

    async def on_poll(self, payment_id: UUID) -> None:
        self.polls += 1
        record = self.repo.payments[payment_id]
        if self.outcome is None or self.polls <= self.after_polls:
            return
        if record.status is not PaymentStatus.PENDING:
            return
        failure = FailureCode.DECLINED if self.outcome is PaymentStatus.FAILED else None
        event_id = uuid7()
        self.repo.finish(
            payment_id,
            status=self.outcome,
            failure_code=failure,
            processed_at=self.repo.now,
            event_id=event_id,
            webhook_status=WebhookStatus.SCHEDULED,
            next_attempt_at=self.repo.now,
        )
        status = await self._deliver(record.amount, event_id, payment_id, failure)
        if self.report is not None:
            status = self.report
        delivered = status is WebhookStatus.DELIVERED
        self.repo.finish(
            payment_id,
            webhook_status=status,
            webhook_attempts=max(len(self.attempts), 1 if delivered else 0),
            next_attempt_at=self.repo.now if status is WebhookStatus.SCHEDULED else None,
            delivered_at=self.repo.now if delivered else None,
        )

    async def _deliver(
        self, amount: Any, event_id: UUID, payment_id: UUID, failure: FailureCode | None
    ) -> WebhookStatus:
        if not self.deliver:
            return WebhookStatus.SCHEDULED
        assert self.outcome is not None
        body = event_body(
            PaymentEvent(
                event_id=event_id,
                payment_id=payment_id,
                amount=f"{amount:.2f}",
                currency="RUB",
                status=self.outcome,
                failure_code=failure,
                processed_at=self.repo.now,
            )
        )
        async with httpx.AsyncClient(
            transport=self.mock, base_url=f"http://{MOCK_HOST}:8080"
        ) as client:
            for attempt in (1, 2, 3):
                self.attempts.append(attempt)
                headers = webhook_headers(
                    event_id=event_id,
                    attempt=attempt,
                    timestamp=TS,
                    signature=sign(WEBHOOK_SECRET, TS, body),
                )
                response = await client.post("/hooks/payments", content=body, headers=headers)
                if response.is_success:
                    return WebhookStatus.DELIVERED
        return WebhookStatus.DEAD_LETTER


class Router(httpx.AsyncBaseTransport):
    """Routes by host to in-process ASGI apps; an unknown host cannot be connected to."""

    def __init__(self, routes: dict[str, httpx.AsyncBaseTransport]) -> None:
        self.routes = routes
        self.requests: list[httpx.Request] = []
        self.worker: Worker | None = None
        self.tamper: Tamper | None = None

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        transport = self.routes.get(request.url.host)
        if transport is None:
            raise httpx.ConnectError("no route to host", request=request)
        found = PAYMENT_PATH.fullmatch(request.url.path)
        if self.worker is not None and request.method == "GET" and found:
            await self.worker.on_poll(UUID(found.group(1)))
        response = await transport.handle_async_request(request)
        if self.tamper is not None:
            await response.aread()
            response = await self.tamper(request, response)
        return response


@dataclass
class Stack:
    router: Router
    repo: FakeRepository
    worker: Worker
    store: Store
    key_file: Path
    time: FakeTime

    def run(self, *extra: str) -> int:
        argv = ["--api-key-file", str(self.key_file), *extra]
        return smoke.main(argv, transport=self.router, clock=self.time, sleep=self.time.sleep)

    def hosts(self) -> list[str]:
        return [request.url.host for request in self.router.requests]

    def api_requests(self, method: str | None = None) -> list[httpx.Request]:
        return [
            r
            for r in self.router.requests
            if r.url.host == API_HOST and (method is None or r.method == method)
        ]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "SMOKE_API_URL",
        "SMOKE_MOCK_URL",
        "SMOKE_WEBHOOK_URL",
        "SMOKE_API_KEY_FILE",
        "SMOKE_TIMEOUT",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def stack(tmp_path: Path) -> Stack:
    api_app, repo = build()
    secret_file = tmp_path / "webhook_key"
    secret_file.write_text(WEBHOOK_SECRET_HEX + "\n", encoding="ascii")
    settings = MockSettings(db_path=tmp_path / "mock.sqlite3", key_file=secret_file)
    mock_transport = httpx.ASGITransport(app=create_mock(settings, clock=lambda: float(TS)))
    router = Router(
        {API_HOST: httpx.ASGITransport(app=api_app), MOCK_HOST: mock_transport},
    )
    router.worker = Worker(repo, mock_transport)
    key_file = tmp_path / "api_key"
    key_file.write_text(API_KEY + "\n", encoding="ascii")  # a stray newline is trimmed
    return Stack(router, repo, router.worker, Store(settings.db_path), key_file, FakeTime())


def _output(capsys: pytest.CaptureFixture[str]) -> tuple[str, str]:
    captured = capsys.readouterr()
    for line in captured.out.splitlines():
        assert LINE.fullmatch(line) or line.startswith(("smoke: all", "smoke: skip")), line
    assert API_KEY not in captured.out + captured.err
    assert WEBHOOK_SECRET_HEX not in captured.out + captured.err
    return captured.out, captured.err


def _verdicts(out: str) -> list[tuple[str, str]]:
    return [
        (match.group(1), line.split()[2])
        for line in out.splitlines()
        if (match := LINE.fullmatch(line))
    ]


def _failed_at(out: str, err: str, step: str, reason: str) -> None:
    verdicts = _verdicts(out)
    index = STEPS.index(step)
    assert verdicts == [*(("ok", name) for name in STEPS[:index]), ("FAIL", step)]
    fail_line = out.splitlines()[index]
    assert reason in fail_line, fail_line
    assert err.strip() == f"smoke: FAILED at step {step}"


async def _replace(
    response: httpx.Response,
    *,
    status: int | None = None,
    headers: dict[str, str | None] | None = None,
    body: Callable[[dict[str, Any]], None] | bytes | None = None,
) -> httpx.Response:
    new_headers = {k: v for k, v in response.headers.items() if k != "content-length"}
    for name, value in (headers or {}).items():
        new_headers.pop(name.lower(), None)
        if value is not None:
            new_headers[name.lower()] = value
    content = response.content
    if isinstance(body, bytes):
        content = body
    elif body is not None:
        data = json.loads(content)
        body(data)
        content = json.dumps(data).encode()
    return httpx.Response(
        status if status is not None else response.status_code,
        headers=new_headers,
        content=content,
    )


def _nth_post(n: int) -> Callable[[httpx.Request], bool]:
    seen: list[int] = []

    def matches(request: httpx.Request) -> bool:
        if request.method != "POST" or request.url.host != API_HOST:
            return False
        seen.append(1)
        return len(seen) == n

    return matches


# --- happy paths ---------------------------------------------------------------------------


@pytest.mark.case("OPS-02")
def test_full_scenario_passes_and_is_confirmed_by_the_mock(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    assert stack.run() == 0
    out, err = _output(capsys)
    assert _verdicts(out) == [("ok", name) for name in STEPS]
    assert out.splitlines()[-1].startswith("smoke: all steps passed")
    assert err == ""
    (payment_id,) = stack.repo.payments
    assert f"payment {payment_id}" in out
    assert "succeeded" in out
    assert "event recorded once, calls 1" in out
    # One payment, three POSTs with one key: create, replay and the conflicting amount.
    posts = stack.api_requests("POST")
    assert len(posts) == 3
    keys = {request.headers["idempotency-key"] for request in posts}
    assert len(keys) == 1
    assert re.fullmatch(r"smoke-[0-9a-f]{32}", keys.pop())
    amounts = [json.loads(request.content)["amount"] for request in posts]
    assert amounts == ["100.00", "100.00", "100.01"]
    assert {json.loads(r.content)["webhook_url"] for r in posts} == {
        "http://webhook-mock:8080/hooks/payments"
    }
    event = stack.store.event(str(stack.repo.payments[payment_id].event_id))
    assert event is not None
    assert (event.calls, event.effects) == (1, 1)


@pytest.mark.case("OPS-02", "SEC-08")
def test_api_key_goes_to_the_api_only(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    assert stack.run() == 0
    _output(capsys)
    assert set(stack.hosts()) == {API_HOST, MOCK_HOST}
    for request in stack.router.requests:
        if request.url.host == API_HOST:
            assert request.headers.get_list("x-api-key") == [API_KEY]
        else:
            assert "x-api-key" not in request.headers
    smoke_mock_calls = [r for r in stack.router.requests if r.url.path.startswith("/internal")]
    assert [r.method for r in smoke_mock_calls] == ["GET"]


@pytest.mark.case("OPS-02")
def test_declined_outcome_is_accepted_too(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    stack.worker.outcome = PaymentStatus.FAILED
    assert stack.run() == 0
    out, _ = _output(capsys)
    assert "failed (declined)" in out


@pytest.mark.case("OPS-02")
def test_lost_response_retried_keeps_a_single_effect(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    stack.store.push_scripted(Scripted(Mode.ACCEPT_THEN_FAIL, 500))
    assert stack.run() == 0
    out, _ = _output(capsys)
    assert stack.worker.attempts == [1, 2]
    assert "event recorded once, calls 2" in out
    assert "attempts 2" in out


@pytest.mark.case("OPS-02")
def test_waits_for_the_worker_with_polling(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    stack.worker.after_polls = 5
    assert stack.run("--poll-interval", "0.25") == 0
    _output(capsys)
    assert stack.time.sleeps == [0.25] * 5
    assert len(stack.api_requests("GET")) == 2 + 6 + 1  # health, polls, delivery check


def test_no_mock_skips_the_mock_step_for_an_external_receiver(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    assert stack.run("--no-mock", "--webhook-url", "https://receiver.example/hooks") == 0
    out, _ = _output(capsys)
    assert _verdicts(out) == [("ok", name) for name in STEPS[:-1]]
    assert "smoke: skip mock     (--no-mock)" in out
    assert MOCK_HOST not in [r.url.host for r in stack.router.requests if r.method == "GET"]


@pytest.mark.case("OPS-02")
def test_empty_mock_url_in_the_environment_still_checks_the_mock(
    stack: Stack, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    # An empty variable counts as unset, as for every other SMOKE_* variable: it never turns
    # the delivery check off.
    monkeypatch.setenv("SMOKE_MOCK_URL", "")
    assert stack.run() == 0
    out, _ = _output(capsys)
    assert _verdicts(out) == [("ok", name) for name in STEPS]
    assert "skip" not in out
    assert MOCK_HOST in [r.url.host for r in stack.router.requests if r.method == "GET"]


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--mock-url", ""], "--mock-url: "),
        (["--no-mock"], "--no-mock needs a --webhook-url of the external receiver"),
        (
            ["--no-mock", "--webhook-url", smoke.DEFAULT_WEBHOOK_URL],
            "--no-mock needs a --webhook-url of the external receiver",
        ),
        (
            ["--no-mock", "--mock-url", "http://receiver.test"],
            "not allowed with argument",
        ),
    ],
    ids=["empty-mock-url", "no-mock-default-receiver", "no-mock-mock-receiver", "both"],
)
def test_the_mock_step_is_skipped_only_explicitly(
    stack: Stack, capsys: pytest.CaptureFixture[str], argv: list[str], message: str
) -> None:
    with pytest.raises(SystemExit) as info:
        stack.run(*argv)
    assert info.value.code == 2
    assert message in capsys.readouterr().err
    assert stack.router.requests == []


def test_urls_and_timeout_come_from_the_environment(
    stack: Stack, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    stack.router.routes["payments.test"] = stack.router.routes.pop(API_HOST)
    stack.router.routes["receiver.test"] = stack.router.routes.pop(MOCK_HOST)
    monkeypatch.setenv("SMOKE_API_URL", "http://payments.test/")
    monkeypatch.setenv("SMOKE_MOCK_URL", "http://receiver.test")
    monkeypatch.setenv("SMOKE_WEBHOOK_URL", "http://webhook-mock:8080/hooks/payments")
    monkeypatch.setenv("SMOKE_API_KEY_FILE", str(stack.key_file))
    monkeypatch.setenv("SMOKE_TIMEOUT", "5")
    code = smoke.main([], transport=stack.router, clock=stack.time, sleep=stack.time.sleep)
    assert code == 0
    _output(capsys)
    assert set(stack.hosts()) == {"payments.test", "receiver.test"}


def test_environment_proxies_are_ignored(
    stack: Stack, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "all_proxy"):
        monkeypatch.setenv(name, "http://proxy.invalid:3128")
    assert stack.run() == 0
    _output(capsys)


# --- the API key file ----------------------------------------------------------------------


@pytest.mark.case("SEC-09")
def test_missing_key_file_fails_before_any_request(
    stack: Stack, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    stack.key_file = tmp_path / "absent"
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "api-key", f"cannot read {stack.key_file}")
    assert stack.router.requests == []


@pytest.mark.case("SEC-09")
@pytest.mark.parametrize(
    ("content", "reason"),
    [
        (b"", "is empty"),
        (b" \n\t\n", "is empty"),
        (API_KEY.encode()[:32] + b" " + API_KEY.encode()[32:], "characters not allowed"),
        (b"\x00" + API_KEY.encode(), "characters not allowed"),
        (API_KEY.encode() + "й".encode(), "not ASCII"),
        (API_KEY.encode() * 17, "larger than 1024 bytes"),
    ],
    ids=["empty", "whitespace", "inner-space", "nul", "non-ascii", "oversized"],
)
def test_malformed_key_file_fails_without_echoing_it(
    stack: Stack, capsys: pytest.CaptureFixture[str], content: bytes, reason: str
) -> None:
    stack.key_file.write_bytes(content)
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "api-key", reason)
    assert stack.router.requests == []
    assert API_KEY[:16] not in out + err


@pytest.mark.case("SEC-09")
def test_key_file_that_is_a_directory_fails(
    stack: Stack, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    stack.key_file = tmp_path
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "api-key", "cannot read")


@pytest.mark.case("SEC-08")
def test_wrong_key_stops_at_live_and_is_not_printed(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    wrong = "f" * 64
    stack.key_file.write_text(wrong, encoding="ascii")
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "live", "HTTP 401, expected 200")
    assert wrong not in out + err


@pytest.mark.case("SEC-09")
@given(
    key=st.text(st.characters(min_codepoint=0x21, max_codepoint=0x7E), min_size=1, max_size=200),
    tail=st.text(" \t\r\n\x0b\x0c", max_size=8),
)
def test_read_api_key_strips_only_trailing_whitespace(key: str, tail: str) -> None:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "api_key"
        path.write_bytes((key + tail).encode("ascii"))
        assert read_api_key(path) == key


@given(content=st.binary(max_size=64))
def test_read_api_key_errors_never_contain_the_content(content: bytes) -> None:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "api_key"
        path.write_bytes(b"secret-" + content + b" x")  # inner space: always rejected
        with pytest.raises(smoke.StepFailed) as info:
            read_api_key(path)
        message = str(info.value)
        assert "secret-" not in message
        assert message.startswith(f"{path} ")


# --- health --------------------------------------------------------------------------------


@pytest.mark.case("OPS-02")
def test_not_ready_stops_before_creating_a_payment(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    stack.repo.is_ready = False
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "ready", "HTTP 503, expected 200")
    assert stack.api_requests("POST") == []
    assert stack.repo.payments == {}


def test_unreachable_api_is_reported_by_error_class(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    del stack.router.routes[API_HOST]
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "live", "request failed (ConnectError)")


def test_request_timeout_is_reported(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    async def hang(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        if request.url.path == "/health/ready":
            raise httpx.ReadTimeout("slow", request=request)
        return response

    stack.router.tamper = hang
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "ready", "timed out (ReadTimeout)")


class _Trickle(httpx.AsyncByteStream):
    """A body that arrives a byte at a time: each read is quick, the whole is not."""

    def __init__(self, content: bytes, pause: float) -> None:
        self.content = content
        self.pause = pause

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for byte in self.content:
            await asyncio.sleep(self.pause)  # real time: httpx and asyncio.timeout see it
            yield bytes([byte])


@pytest.mark.parametrize(
    ("step", "host", "path"),
    [("ready", API_HOST, "/health/ready"), ("mock", MOCK_HOST, "/internal/events/")],
)
def test_a_trickling_response_is_bounded_as_a_whole(
    stack: Stack, capsys: pytest.CaptureFixture[str], step: str, host: str, path: str
) -> None:
    async def trickle(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        if request.url.host == host and request.url.path.startswith(path):
            # 1 s in all, 0.02 s per read: far below the per-read timeout of httpx.
            body = (response.content + b" " * 50)[:50]
            headers = {k: v for k, v in response.headers.items() if k != "content-length"}
            return httpx.Response(
                response.status_code, headers=headers, stream=_Trickle(body, 0.02)
            )
        return response

    stack.router.tamper = trickle
    started = time.monotonic()
    assert stack.run("--request-timeout", "0.2") == 1
    elapsed = time.monotonic() - started
    out, err = _output(capsys)
    _failed_at(out, err, step, "request took longer than 0.2 s")
    assert elapsed < 1.0


def test_redirects_are_not_followed(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    async def redirect(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        if request.url.path == "/health/live":
            return await _replace(
                response, status=307, headers={"Location": "http://webhook-mock:8080/health"}
            )
        return response

    stack.router.tamper = redirect
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "live", "HTTP 307, expected 200")
    assert stack.hosts() == [API_HOST]


# --- response headers ----------------------------------------------------------------------


def _is_payment_get(request: httpx.Request) -> bool:
    return request.method == "GET" and PAYMENT_PATH.fullmatch(request.url.path) is not None


def _api_path(path: str) -> Callable[[httpx.Request], bool]:
    return lambda request: request.url.host == API_HOST and request.url.path == path


_MATCHERS: dict[str, Callable[[], Callable[[httpx.Request], bool]]] = {
    "live": lambda: _api_path("/health/live"),
    "ready": lambda: _api_path("/health/ready"),
    "create": lambda: _nth_post(1),
    "replay": lambda: _nth_post(2),
    "conflict": lambda: _nth_post(3),
    "final": lambda: _is_payment_get,
}


@pytest.mark.case("OPS-02")
@pytest.mark.parametrize(
    ("step", "header", "reason"),
    [
        ("live", ("X-Request-ID", None), "X-Request-ID is missing or not a UUID"),
        ("ready", ("Cache-Control", None), "Cache-Control is not no-store"),
        ("create", ("X-Request-ID", "not-a-uuid"), "X-Request-ID is missing or not a UUID"),
        ("replay", ("Cache-Control", "private"), "Cache-Control is not no-store"),
        ("conflict", ("X-Request-ID", None), "X-Request-ID is missing or not a UUID"),
        ("final", ("Cache-Control", "no-store, max-age=60"), "Cache-Control is not no-store"),
    ],
)
def test_missing_or_wrong_api_headers_fail_the_step(
    stack: Stack,
    capsys: pytest.CaptureFixture[str],
    step: str,
    header: tuple[str, str | None],
    reason: str,
) -> None:
    matches = _MATCHERS[step]()
    name, value = header

    async def tamper(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        return await _replace(response, headers={name: value}) if matches(request) else response

    stack.router.tamper = tamper
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, step, reason)


# --- create, replay, conflict --------------------------------------------------------------


@pytest.mark.case("OPS-02")
@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"headers": {"Idempotency-Replayed": "true"}}, "Idempotency-Replayed is not false"),
        ({"headers": {"Location": "/api/v1/payments/other"}}, "Location"),
        ({"body": lambda d: d.update(status="succeeded")}, "status is 'succeeded'"),
        ({"body": lambda d: d.update(payment_id="42")}, "payment_id is missing or not a UUID"),
        ({"body": lambda d: d.pop("created_at")}, "created_at is missing"),
        ({"body": b"[]"}, "not a JSON object"),
        ({"body": b"<html>"}, "not JSON"),
        ({"status": 200}, "HTTP 200, expected 202"),
    ],
    ids=["replayed", "location", "status", "id", "created-at", "array", "html", "http-200"],
)
def test_wrong_create_response_fails(
    stack: Stack, capsys: pytest.CaptureFixture[str], change: dict[str, Any], reason: str
) -> None:
    first = _nth_post(1)

    async def tamper(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        return await _replace(response, **change) if first(request) else response

    stack.router.tamper = tamper
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "create", reason)


@pytest.mark.case("OPS-02")
@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (
            {"body": lambda d: d.update(payment_id="019b1a2c-3d4e-7f60-8a9b-0c1d2e3f4a5b")},
            "payment_id is '019b1a2c-3d4e-7f60-8a9b-0c1d2e3f4a5b', expected",
        ),
        (
            {"body": lambda d: d.update(created_at="2026-12-11T12:00:01.000000Z")},
            "created_at is",
        ),
        ({"body": lambda d: d.update(status="unknown")}, "status is 'unknown'"),
        ({"headers": {"Idempotency-Replayed": "false"}}, "Idempotency-Replayed is not true"),
        ({"headers": {"Idempotency-Replayed": None}}, "Idempotency-Replayed is not true"),
        ({"status": 409}, "HTTP 409, expected 202"),
    ],
    ids=["other-id", "other-created-at", "bad-status", "not-replayed", "no-header", "http-409"],
)
def test_replay_mismatch_fails(
    stack: Stack, capsys: pytest.CaptureFixture[str], change: dict[str, Any], reason: str
) -> None:
    second = _nth_post(2)

    async def tamper(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        return await _replace(response, **change) if second(request) else response

    stack.router.tamper = tamper
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "replay", reason)


@pytest.mark.case("OPS-02")
@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"status": 202}, "HTTP 202, expected 409"),
        ({"body": lambda d: d.update(code="conflict")}, "code is 'conflict'"),
    ],
    ids=["accepted", "other-code"],
)
def test_undetected_conflict_fails(
    stack: Stack, capsys: pytest.CaptureFixture[str], change: dict[str, Any], reason: str
) -> None:
    third = _nth_post(3)

    async def tamper(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        return await _replace(response, **change) if third(request) else response

    stack.router.tamper = tamper
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "conflict", reason)


# --- final status and delivery -------------------------------------------------------------


@pytest.mark.case("OPS-02")
def test_payment_that_stays_pending_times_out(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    stack.worker.outcome = None
    assert stack.run("--timeout", "2", "--poll-interval", "0.75") == 1
    out, err = _output(capsys)
    _failed_at(out, err, "final", "no final status within 2 s; status 'pending'")
    assert stack.time.sleeps == [0.75, 0.75, 0.5]  # the last sleep ends at the deadline
    assert "2000 ms" in out.splitlines()[6]


def _slow_polls(seconds: float) -> Tamper:
    async def slow(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        if request.method == "GET" and PAYMENT_PATH.fullmatch(request.url.path):
            await asyncio.sleep(seconds)  # real time: asyncio.timeout sees it
        return response

    return slow


@pytest.mark.case("OPS-02")
def test_a_poll_still_running_at_the_deadline_is_cut_there(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    # 0.3 s left, 5 s allowed per request: the deadline is the tighter bound.
    stack.worker.outcome = None
    stack.router.tamper = _slow_polls(1.0)
    started = time.monotonic()
    assert stack.run("--timeout", "0.3", "--request-timeout", "5") == 1
    elapsed = time.monotonic() - started
    out, err = _output(capsys)
    _failed_at(out, err, "final", "no final status within 0.3 s; the request was cut at the")
    assert elapsed < 1.0


def test_a_slow_poll_well_before_the_deadline_is_a_request_timeout(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    stack.router.tamper = _slow_polls(1.0)
    assert stack.run("--request-timeout", "0.2") == 1
    out, err = _output(capsys)
    _failed_at(out, err, "final", "request took longer than 0.2 s")


@pytest.mark.case("OPS-02")
def test_no_poll_starts_after_the_deadline(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    # The answer that ends the final step arrives exactly at the deadline: nothing is left
    # for the delivery step, which fails without another request.
    async def late(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        if request.method == "GET" and PAYMENT_PATH.fullmatch(request.url.path):
            stack.time.now += 60.0
        return response

    stack.worker.after_polls = 0  # the first poll already sees the outcome
    stack.router.tamper = late
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "webhook", "no webhook delivery within 60 s; no time left for a request")
    assert len(stack.api_requests("GET")) == 2 + 1  # health, the one poll of the final step


def test_default_timeout_is_sixty_seconds(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    stack.worker.outcome = None
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "final", "within 60 s")
    assert sum(stack.time.sleeps) == pytest.approx(60.0)
    assert set(stack.time.sleeps) == {0.5}


@pytest.mark.case("OPS-02")
def test_stuck_delivery_times_out(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    stack.worker.deliver = False
    assert stack.run("--timeout", "3") == 1
    out, err = _output(capsys)
    _failed_at(out, err, "webhook", "no webhook delivery within 3 s; status 'succeeded'")
    assert "webhook 'scheduled'" in out
    # One deadline for both stages: started at create, not reset by the final step.
    assert sum(stack.time.sleeps) == pytest.approx(3.0)


@pytest.mark.case("OPS-02")
def test_dead_letter_fails_without_waiting(
    stack: Stack, capsys: pytest.CaptureFixture[str]
) -> None:
    stack.store.push_scripted(Scripted(Mode.RESPOND, 500), times=3)
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "webhook", "delivery ended in dead_letter")
    assert stack.worker.attempts == [1, 2, 3]
    assert stack.time.sleeps == [0.5]


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"body": lambda d: d.update(failure_code=None, status="failed")}, "failure_code None"),
        ({"body": lambda d: d.update(processed_at=None)}, "processed_at is missing"),
        ({"body": lambda d: d.update(amount="100.01")}, "amount is '100.01'"),
        ({"body": lambda d: d.update(payment_id=str(uuid7()))}, "payment_id is"),
        ({"status": 404}, "HTTP 404, expected 200"),
    ],
    ids=["failed-no-code", "no-processed-at", "amount", "other-payment", "not-found"],
)
def test_inconsistent_final_payment_fails(
    stack: Stack, capsys: pytest.CaptureFixture[str], change: dict[str, Any], reason: str
) -> None:
    async def tamper(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        if _is_payment_get(request) and stack.worker.polls > stack.worker.after_polls:
            return await _replace(response, **change)
        return response

    stack.router.tamper = tamper
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "final", reason)


def test_delivered_without_event_id_fails(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    async def tamper(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        if _is_payment_get(request):
            return await _replace(response, body=lambda d: d["webhook"].update(event_id=None))
        return response

    stack.router.tamper = tamper
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "webhook", "webhook.event_id is missing")


# --- confirmation by the mock --------------------------------------------------------------


@pytest.mark.case("OPS-02")
def test_event_unknown_to_the_mock_fails(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    stack.worker.deliver = False
    stack.worker.report = WebhookStatus.DELIVERED  # the API claims a delivery that never was
    assert stack.run() == 1
    out, err = _output(capsys)
    event_id = next(iter(stack.repo.payments.values())).event_id
    _failed_at(out, err, "mock", f"mock has no event {event_id}")


@pytest.mark.case("OPS-02")
def test_event_without_effect_fails(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    stack.store.push_scripted(Scripted(Mode.RESPOND, 500), times=3)
    stack.worker.report = WebhookStatus.DELIVERED
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "mock", "effects is 0, expected 1")


@pytest.mark.case("OPS-02")
@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"effects": 2}, "effects is 2, expected 1"),
        ({"status": "failed"}, "status is 'failed', expected 'succeeded'"),
        ({"payment_id": "019b1a2c-3d4e-7f60-8a9b-0c1d2e3f4a5b"}, "payment_id is"),
        ({"event_id": "019b1a2c-4a1f-7c2d-9e8f-1a2b3c4d5e6f"}, "event_id is"),
    ],
    ids=["two-effects", "other-status", "other-payment", "other-event"],
)
def test_mock_view_mismatch_fails(
    stack: Stack, capsys: pytest.CaptureFixture[str], change: dict[str, Any], reason: str
) -> None:
    async def tamper(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        if request.url.host == MOCK_HOST and request.url.path.startswith("/internal/events/"):
            return await _replace(response, body=lambda d: d.update(change))
        return response

    stack.router.tamper = tamper
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "mock", reason)


def test_mock_error_status_fails(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    async def tamper(request: httpx.Request, response: httpx.Response) -> httpx.Response:
        if request.url.host == MOCK_HOST and request.method == "GET":
            return await _replace(response, status=503, body=b'{"status":"unavailable"}')
        return response

    stack.router.tamper = tamper
    assert stack.run() == 1
    out, err = _output(capsys)
    _failed_at(out, err, "mock", "HTTP 503, expected 200")


# --- command line --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "argv",
    [
        ["--api-url", "ftp://api:8000"],
        ["--api-url", "api:8000/x"],
        ["--api-url", "http://user:pw@api:8000"],
        ["--api-url", "http://api:8000/?q=1"],
        ["--mock-url", "file:///etc/passwd"],
        ["--webhook-url", ""],
        ["--api-key-file", ""],
        ["--timeout", "0"],
        ["--timeout", "-1"],
        ["--timeout", "nan"],
        ["--timeout", "3601"],
        ["--poll-interval", "x"],
        ["--request-timeout", "inf"],
    ],
)
def test_bad_options_are_usage_errors(
    stack: Stack, capsys: pytest.CaptureFixture[str], argv: list[str]
) -> None:
    with pytest.raises(SystemExit) as info:
        stack.run(*argv)
    assert info.value.code == 2
    assert stack.router.requests == []
    capsys.readouterr()


def test_bad_timeout_from_the_environment_is_a_usage_error(
    stack: Stack, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SMOKE_TIMEOUT", "soon")
    with pytest.raises(SystemExit) as info:
        stack.run()
    assert info.value.code == 2
    assert "--timeout: not a number: 'soon'" in capsys.readouterr().err


def test_webhook_url_is_sent_verbatim(stack: Stack, capsys: pytest.CaptureFixture[str]) -> None:
    url = "http://webhook-mock:8080/hooks/payments"
    stack.run("--webhook-url", url)
    _output(capsys)
    assert {json.loads(r.content)["webhook_url"] for r in stack.api_requests("POST")} == {url}


@pytest.mark.case("SEC-09")
def test_script_runs_as_a_program(tmp_path: Path) -> None:
    result = subprocess.run(
        [sys.executable, "tools/smoke.py", "--api-key-file", str(tmp_path / "missing")],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 1
    assert result.stdout.startswith("smoke: FAIL api-key")
    assert result.stderr == "smoke: FAILED at step api-key\n"
