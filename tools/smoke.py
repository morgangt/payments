"""End-to-end smoke check of a running stack (spec §8.1 ``smoke``, §8.3; test plan OPS-02).

Runs as a one-shot container attached to the ingress and delivery networks::

    python tools/smoke.py                                    # Compose defaults
    python tools/smoke.py --api-url http://127.0.0.1:8000 --timeout 90

Steps, each reported on its own line with ``ok``/``FAIL`` and its duration:

1. ``api-key``  — read the API key file; trailing whitespace is stripped (§8.2);
2. ``live``, ``ready`` — ``/health/live`` and ``/health/ready`` answer 200;
3. ``create``   — ``POST /api/v1/payments`` with a fresh ``Idempotency-Key``: 202, ``Location``,
   ``Idempotency-Replayed: false``, status ``pending``;
4. ``replay``   — the same request again: 202, the same ``payment_id`` and ``created_at``,
   ``Idempotency-Replayed: true``;
5. ``conflict`` — the same key with another amount: 409 ``idempotency_conflict``;
6. ``final``    — ``GET`` until the payment is ``succeeded`` or ``failed`` (both are fine);
7. ``webhook``  — ``GET`` until the delivery is ``delivered``; ``dead_letter`` fails at once;
8. ``mock``     — ``GET /internal/events/{event_id}`` on the webhook mock: the event was
   recorded for this payment with exactly one local effect.

Steps 6 and 7 share one deadline (``--timeout``, 60 s by default, §8.3), which bounds their
requests too: a GET still running at the deadline is cut there, not at ``--request-timeout``,
so the two steps never take longer than ``--timeout`` in all. Every API response
must carry a UUID ``X-Request-ID`` and ``Cache-Control: no-store`` (§3). The first failure stops
the run. The exit code is 0 only when every step passed, 1 when a step failed, 2 on bad usage.

The API key is sent to the API only, never to the mock, and never printed; neither are
response bodies — failures name the step, the HTTP status and the offending field. HTTP goes
through httpx without environment proxies and without redirects. Every request, body
included, must finish within ``--request-timeout``: httpx's own timeouts apply to each read,
so without this bound a server trickling bytes could hold one request for much longer.
Options may also come from ``SMOKE_*`` variables; an empty variable counts as unset. The mock
step is skipped only on request: ``--no-mock`` (for an external receiver), which needs a
``--webhook-url`` other than the mock's default.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import os
import re
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, TextIO

import httpx

DEFAULT_API_URL: Final = "http://api:8000"
DEFAULT_MOCK_URL: Final = "http://webhook-mock:8080"
DEFAULT_WEBHOOK_URL: Final = "http://webhook-mock:8080/hooks/payments"
DEFAULT_KEY_FILE: Final = "/run/secrets/api_key"
DEFAULT_TIMEOUT_SECONDS: Final = 60.0  # terminal status and delivery, spec §8.3
DEFAULT_POLL_SECONDS: Final = 0.5
DEFAULT_REQUEST_SECONDS: Final = 5.0
CONNECT_SECONDS: Final = 2.0

PAYMENTS_PATH: Final = "/api/v1/payments"
AMOUNT: Final = "100.00"
CONFLICT_AMOUNT: Final = "100.01"
CURRENCY: Final = "RUB"
FINAL_STATUSES: Final = frozenset({"succeeded", "failed"})
# 64 hex characters in practice; anything bigger than this is not an API key.
MAX_KEY_FILE_BYTES: Final = 1024
_KEY_RE: Final = re.compile(r"[\x21-\x7e]+")  # printable ASCII, safe as a header value

type Clock = Callable[[], float]
type Sleep = Callable[[float], Awaitable[None]]
type Json = dict[str, Any]


class StepFailed(Exception):
    """A check did not hold. The message is printed: it never contains secrets or bodies."""


class RequestTimedOut(StepFailed):
    """A whole request, body included, did not finish within its bound."""


@dataclass(frozen=True, slots=True)
class Config:
    api_url: str
    mock_url: str  # empty only with --no-mock: skip the mock step
    webhook_url: str
    key_file: Path
    timeout: float = DEFAULT_TIMEOUT_SECONDS
    poll_interval: float = DEFAULT_POLL_SECONDS
    request_timeout: float = DEFAULT_REQUEST_SECONDS


@dataclass(slots=True)
class _Payment:
    """What the steps learn about the smoke payment as they go."""

    key: str
    payment_id: str = ""
    created_at: str = ""
    status: str = ""
    event_id: str = ""
    deadline: float = 0.0


# --- small checks ------------------------------------------------------------------------


def read_api_key(path: Path) -> str:
    """The API key from its file with trailing whitespace stripped (§8.2).

    Errors name the file and the reason only; the content never reaches a message.
    """
    try:
        with path.open("rb") as handle:
            raw = handle.read(MAX_KEY_FILE_BYTES + 1)
    except OSError as exc:
        reason = exc.strerror or type(exc).__name__
        raise StepFailed(f"cannot read {path}: {reason}") from None
    if len(raw) > MAX_KEY_FILE_BYTES:
        raise StepFailed(f"{path} is larger than {MAX_KEY_FILE_BYTES} bytes")
    try:
        key = raw.decode("ascii").rstrip()
    except UnicodeDecodeError:
        raise StepFailed(f"{path} is not ASCII") from None
    if _KEY_RE.fullmatch(key) is None:
        raise StepFailed(f"{path} is empty or holds characters not allowed in a key")
    return key


def _is_uuid(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        uuid.UUID(value)
    except ValueError:
        return False
    return True


def _check_api_headers(response: httpx.Response) -> None:
    """Every API answer carries a fresh request ID and forbids caching (§3)."""
    if not _is_uuid(response.headers.get("x-request-id")):
        raise StepFailed("X-Request-ID is missing or not a UUID")
    if response.headers.get("cache-control") != "no-store":
        raise StepFailed("Cache-Control is not no-store")


def _expect_status(response: httpx.Response, expected: int) -> None:
    if response.status_code != expected:
        raise StepFailed(f"HTTP {response.status_code}, expected {expected}")


def _json_object(response: httpx.Response) -> Json:
    try:
        data = response.json()
    except ValueError:
        raise StepFailed("response body is not JSON") from None
    if not isinstance(data, dict):
        raise StepFailed("response body is not a JSON object")
    return data


def _field(data: Mapping[str, Any], name: str, expected: object) -> None:
    if data.get(name) != expected:
        raise StepFailed(f"{name} is {_show(data.get(name))}, expected {_show(expected)}")


def _show(value: object) -> str:
    """Short, quoted rendering of a field value; long values are cut."""
    text = repr(value)
    return text if len(text) <= 80 else text[:77] + "..."


def _http_base(value: str) -> str:
    """Normalise a base URL; only absolute http(s) URLs without credentials are accepted."""
    try:
        url = httpx.URL(value)
    except httpx.InvalidURL:
        raise ValueError("not a valid URL") from None
    if url.scheme not in {"http", "https"} or not url.host:
        raise ValueError("expected an absolute http:// or https:// URL")
    if url.userinfo or url.query or url.fragment:
        raise ValueError("credentials, query and fragment are not allowed")
    return str(url).rstrip("/")


# --- the scenario ------------------------------------------------------------------------


class Smoke:
    def __init__(
        self,
        config: Config,
        api: httpx.AsyncClient,
        mock: httpx.AsyncClient | None,
        *,
        clock: Clock,
        sleep: Sleep,
    ) -> None:
        self.config = config
        self.api = api
        self.mock = mock
        self.clock = clock
        self.sleep = sleep
        self.payment = _Payment(key=f"smoke-{uuid.uuid4().hex}")

    def _body(self, amount: str = AMOUNT) -> Json:
        return {
            "amount": amount,
            "currency": CURRENCY,
            "description": "smoke check",
            "metadata": {"source": "smoke"},
            "webhook_url": self.config.webhook_url,
        }

    async def _bounded(
        self, request: Awaitable[httpx.Response], limit: float | None = None
    ) -> httpx.Response:
        """One whole request, body included, within ``limit`` (``request_timeout`` by default).

        httpx applies its read timeout to each read, so a server that sends a byte now and
        then would keep the request going far longer than that.
        """
        if limit is None:
            limit = self.config.request_timeout
        try:
            async with asyncio.timeout(limit):
                return await request
        except TimeoutError:
            raise RequestTimedOut(f"request took longer than {limit:g} s") from None

    async def _api_get(self, path: str, limit: float | None = None) -> httpx.Response:
        response = await self._bounded(self.api.get(path), limit)
        _check_api_headers(response)
        return response

    async def _post(self, amount: str = AMOUNT) -> httpx.Response:
        response = await self._bounded(
            self.api.post(
                PAYMENTS_PATH,
                json=self._body(amount),
                headers={"Idempotency-Key": self.payment.key},
            )
        )
        _check_api_headers(response)
        return response

    async def live(self) -> str:
        _expect_status(await self._api_get("/health/live"), 200)
        return ""

    async def ready(self) -> str:
        _expect_status(await self._api_get("/health/ready"), 200)
        return ""

    async def create(self) -> str:
        response = await self._post()
        _expect_status(response, 202)
        data = _json_object(response)
        payment_id = data.get("payment_id")
        if not _is_uuid(payment_id):
            raise StepFailed("payment_id is missing or not a UUID")
        assert isinstance(payment_id, str)  # noqa: S101 - narrowed by _is_uuid
        _field(data, "status", "pending")
        if not isinstance(data.get("created_at"), str):
            raise StepFailed("created_at is missing")
        if response.headers.get("idempotency-replayed") != "false":
            raise StepFailed("Idempotency-Replayed is not false")
        if response.headers.get("location") != f"{PAYMENTS_PATH}/{payment_id}":
            raise StepFailed("Location does not point to the payment")
        self.payment.payment_id = payment_id
        self.payment.created_at = data["created_at"]
        # The deadline for the outcome and the delivery starts with the payment (§8.3).
        self.payment.deadline = self.clock() + self.config.timeout
        return f"payment {payment_id}"

    async def replay(self) -> str:
        response = await self._post()
        _expect_status(response, 202)
        data = _json_object(response)
        _field(data, "payment_id", self.payment.payment_id)
        _field(data, "created_at", self.payment.created_at)
        if data.get("status") not in {"pending", *FINAL_STATUSES}:
            raise StepFailed(f"status is {_show(data.get('status'))}")
        if response.headers.get("idempotency-replayed") != "true":
            raise StepFailed("Idempotency-Replayed is not true")
        return "same payment_id"

    async def conflict(self) -> str:
        response = await self._post(CONFLICT_AMOUNT)
        _expect_status(response, 409)
        _field(_json_object(response), "code", "idempotency_conflict")
        return "idempotency_conflict"

    async def _poll(self, done: Callable[[Json], bool], waiting_for: str) -> Json:
        """GET the payment until ``done`` holds or the shared deadline passes.

        Each GET gets at most the time left until the deadline.
        """
        path = f"{PAYMENTS_PATH}/{self.payment.payment_id}"
        seen: Json | None = None
        while True:
            remaining = self.payment.deadline - self.clock()
            if remaining <= 0:
                raise self._too_late(waiting_for, _seen(seen))
            limit = min(self.config.request_timeout, remaining)
            try:
                response = await self._api_get(path, limit)
            except RequestTimedOut:
                if limit < self.config.request_timeout:
                    raise self._too_late(
                        waiting_for, "the request was cut at the deadline"
                    ) from None
                raise
            _expect_status(response, 200)
            seen = _json_object(response)
            _field(seen, "payment_id", self.payment.payment_id)
            if done(seen):
                return seen
            remaining = self.payment.deadline - self.clock()
            if remaining <= 0:
                raise self._too_late(waiting_for, _seen(seen))
            await self.sleep(min(self.config.poll_interval, remaining))

    def _too_late(self, waiting_for: str, detail: str) -> StepFailed:
        return StepFailed(f"no {waiting_for} within {self.config.timeout:g} s; {detail}")

    async def final(self) -> str:
        data = await self._poll(lambda d: d.get("status") in FINAL_STATUSES, "final status")
        status = data["status"]
        _field(data, "amount", AMOUNT)
        _field(data, "currency", CURRENCY)
        if not isinstance(data.get("processed_at"), str):
            raise StepFailed("processed_at is missing")
        failure = data.get("failure_code")
        if (status == "failed") != (failure is not None):
            raise StepFailed(f"failure_code {_show(failure)} does not match status {status}")
        self.payment.status = status
        return status if failure is None else f"{status} ({failure})"

    async def webhook(self) -> str:
        def settled(data: Json) -> bool:
            return _webhook(data).get("status") in {"delivered", "dead_letter"}

        data = await self._poll(settled, "webhook delivery")
        hook = _webhook(data)
        if hook.get("status") != "delivered":
            raise StepFailed(f"delivery ended in {hook.get('status')}")
        event_id = hook.get("event_id")
        if not _is_uuid(event_id):
            raise StepFailed("webhook.event_id is missing or not a UUID")
        assert isinstance(event_id, str)  # noqa: S101 - narrowed by _is_uuid
        self.payment.event_id = event_id
        return f"delivered, attempts {hook.get('attempts')}"

    async def mock_event(self) -> str:
        if self.mock is None:
            raise StepFailed("no mock URL configured")
        response = await self._bounded(self.mock.get(f"/internal/events/{self.payment.event_id}"))
        if response.status_code == 404:
            raise StepFailed(f"mock has no event {self.payment.event_id}")
        _expect_status(response, 200)
        data = _json_object(response)
        _field(data, "event_id", self.payment.event_id)
        _field(data, "payment_id", self.payment.payment_id)
        _field(data, "status", self.payment.status)
        _field(data, "effects", 1)
        return f"event recorded once, calls {data.get('calls')}"


def _seen(data: Json | None) -> str:
    """What the last answer showed, for the failure message."""
    if data is None:
        return "no time left for a request"
    return f"status {_show(data.get('status'))}, webhook {_show(_webhook(data).get('status'))}"


def _webhook(data: Mapping[str, Any]) -> Mapping[str, Any]:
    hook = data.get("webhook")
    return hook if isinstance(hook, dict) else {}


@dataclass(slots=True)
class _Reporter:
    out: TextIO
    clock: Clock

    async def step(self, name: str, action: Callable[[], Awaitable[str]]) -> bool:
        started = self.clock()
        try:
            detail = await action()
        except StepFailed as exc:
            self._line("FAIL", name, started, str(exc))
            return False
        except httpx.TimeoutException as exc:
            self._line("FAIL", name, started, f"timed out ({type(exc).__name__})")
            return False
        except httpx.HTTPError as exc:
            # The class name is enough; messages of some errors carry request details.
            self._line("FAIL", name, started, f"request failed ({type(exc).__name__})")
            return False
        self._line("ok", name, started, detail)
        return True

    def _line(self, verdict: str, name: str, started: float, detail: str) -> None:
        elapsed_ms = max(0.0, self.clock() - started) * 1000
        line = f"smoke: {verdict:<4} {name:<8} {elapsed_ms:7.0f} ms"
        print(f"{line}  {detail}" if detail else line, file=self.out, flush=True)


async def run(
    config: Config,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    clock: Clock = time.monotonic,
    sleep: Sleep = asyncio.sleep,
    out: TextIO | None = None,
) -> str | None:
    """Run every step in order; ``None`` when all passed, else the name of the failed step."""
    reporter = _Reporter(out if out is not None else sys.stdout, clock)
    keys: list[str] = []

    async def load_key() -> str:
        keys.append(read_api_key(config.key_file))
        return str(config.key_file)

    if not await reporter.step("api-key", load_key):
        return "api-key"
    timeout = httpx.Timeout(
        config.request_timeout, connect=min(CONNECT_SECONDS, config.request_timeout)
    )
    common: dict[str, Any] = {
        "timeout": timeout,
        "follow_redirects": False,
        "trust_env": False,
        "transport": transport,
    }
    async with contextlib.AsyncExitStack() as stack:
        # Two clients: the API key is attached to API requests only, never sent to the mock.
        api = await stack.enter_async_context(
            httpx.AsyncClient(base_url=config.api_url, headers={"X-API-Key": keys[0]}, **common)
        )
        mock = None
        if config.mock_url:
            mock = await stack.enter_async_context(
                httpx.AsyncClient(base_url=config.mock_url, **common)
            )
        smoke = Smoke(config, api, mock, clock=clock, sleep=sleep)
        steps: list[tuple[str, Callable[[], Awaitable[str]]]] = [
            ("live", smoke.live),
            ("ready", smoke.ready),
            ("create", smoke.create),
            ("replay", smoke.replay),
            ("conflict", smoke.conflict),
            ("final", smoke.final),
            ("webhook", smoke.webhook),
        ]
        if mock is not None:
            steps.append(("mock", smoke.mock_event))
        for name, action in steps:
            if not await reporter.step(name, action):
                return name
    if not config.mock_url:
        print("smoke: skip mock     (--no-mock)", file=reporter.out)
    return None


# --- CLI ---------------------------------------------------------------------------------


def _env(name: str, default: str) -> str:
    return os.environ.get(name) or default


def _positive(value: str) -> float:
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a number: {value!r}") from None
    if not 0 < number <= 3600:  # an hour is far beyond any sane smoke run
        raise argparse.ArgumentTypeError(f"must be in (0, 3600], got {value!r}")
    return number


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="smoke",
        description="Smoke check of a running stack: health, create, replay, conflict, "
        "final status, webhook delivery confirmed by the mock.",
    )
    parser.add_argument(
        "--api-url",
        default=_env("SMOKE_API_URL", DEFAULT_API_URL),
        help=f"API base URL (env SMOKE_API_URL, default {DEFAULT_API_URL})",
    )
    mock = parser.add_mutually_exclusive_group()
    mock.add_argument(
        "--mock-url",
        help=f"webhook mock base URL (env SMOKE_MOCK_URL, default {DEFAULT_MOCK_URL})",
    )
    mock.add_argument(
        "--no-mock",
        action="store_true",
        help="skip the mock step, for a receiver that is not the mock; "
        "needs a --webhook-url other than the default",
    )
    parser.add_argument(
        "--webhook-url",
        default=_env("SMOKE_WEBHOOK_URL", DEFAULT_WEBHOOK_URL),
        help=f"webhook_url of the payment (env SMOKE_WEBHOOK_URL, default {DEFAULT_WEBHOOK_URL})",
    )
    parser.add_argument(
        "--api-key-file",
        default=_env("SMOKE_API_KEY_FILE", DEFAULT_KEY_FILE),
        help=f"file with the API key (env SMOKE_API_KEY_FILE, default {DEFAULT_KEY_FILE})",
    )
    parser.add_argument(
        "--timeout",
        type=_positive,
        default=_env("SMOKE_TIMEOUT", str(DEFAULT_TIMEOUT_SECONDS)),
        help="seconds to wait for the final status and the delivery "
        f"(env SMOKE_TIMEOUT, default {DEFAULT_TIMEOUT_SECONDS:g})",
    )
    parser.add_argument(
        "--poll-interval",
        type=_positive,
        default=DEFAULT_POLL_SECONDS,
        help=f"seconds between GET requests (default {DEFAULT_POLL_SECONDS:g})",
    )
    parser.add_argument(
        "--request-timeout",
        type=_positive,
        default=DEFAULT_REQUEST_SECONDS,
        help=f"timeout of one HTTP request in seconds (default {DEFAULT_REQUEST_SECONDS:g})",
    )
    return parser


def _config(parser: argparse.ArgumentParser, argv: Sequence[str] | None) -> Config:
    args = parser.parse_args(argv)
    try:
        api_url = _http_base(args.api_url)
    except ValueError as exc:
        parser.error(f"--api-url: {exc}")
    # The payment's webhook_url is sent verbatim: judging it is the API's job (§7.2).
    if not args.webhook_url:
        parser.error("--webhook-url must not be empty")
    # Skipping the mock is never the result of an empty value: an unset variable or a typo
    # in a compose file would otherwise pass the smoke without checking the delivery at all.
    mock_url = ""
    if args.no_mock:
        if args.webhook_url == DEFAULT_WEBHOOK_URL:
            parser.error("--no-mock needs a --webhook-url of the external receiver")
    else:
        if args.mock_url is None:
            args.mock_url = _env("SMOKE_MOCK_URL", DEFAULT_MOCK_URL)
        try:
            mock_url = _http_base(args.mock_url)
        except ValueError as exc:
            parser.error(f"--mock-url: {exc}")
    if not args.api_key_file:
        parser.error("--api-key-file must not be empty")
    return Config(
        api_url=api_url,
        mock_url=mock_url,
        webhook_url=args.webhook_url,
        key_file=Path(args.api_key_file),
        timeout=args.timeout,
        poll_interval=args.poll_interval,
        request_timeout=args.request_timeout,
    )


def main(
    argv: Sequence[str] | None = None,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    clock: Clock = time.monotonic,
    sleep: Sleep = asyncio.sleep,
) -> int:
    """CLI entry point: 0 when every step passed, 1 when one failed, 2 on bad usage.

    ``transport``, ``clock`` and ``sleep`` are for tests only and have no CLI options.
    """
    config = _config(_parser(), argv)
    started = clock()
    failed = asyncio.run(run(config, transport=transport, clock=clock, sleep=sleep))
    if failed is not None:
        print(f"smoke: FAILED at step {failed}", file=sys.stderr)
        return 1
    print(f"smoke: all steps passed in {clock() - started:.1f} s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
