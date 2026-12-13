"""Webhook transport without real sockets: policy order, pinning, classification (spec §7.2).

The network backend is a recording fake, so "no connection" is asserted directly: the fake
records every connect request and never opens a socket.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import ssl
import time
from collections.abc import Iterable

import httpcore
import httpx
import pytest

from payments.adapters.http_transport import (
    DEFAULT_CONNECT_TIMEOUT_SECONDS,
    DEFAULT_DEADLINE_SECONDS,
    DeliveryResult,
    PinnedNetworkBackend,
    PinningViolation,
    WebhookTransport,
    classify_exception,
    default_ssl_context,
    status_error,
    system_resolver,
)
from payments.adapters.urlpolicy import UrlPolicy
from payments.domain.constants import (
    MOCK_WEBHOOK_URL,
    AppEnv,
    DeliveryError,
    WebhookUrlPolicy,
)

pytestmark = pytest.mark.unit

PUBLIC_V4 = "93.184.215.14"
PUBLIC_V4_OTHER = "151.101.1.69"
PUBLIC_V6 = "2606:4700:4700::1111"
HOOK_URL = "https://hooks.example.com/payments"
ANY = UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.LOCAL)
ANY_TEST = UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.TEST)
STRICT = UrlPolicy(WebhookUrlPolicy.ALLOWLIST, AppEnv.PRODUCTION, [HOOK_URL])
BOTH = pytest.mark.parametrize("policy", [ANY, STRICT], ids=["any_public", "allowlist"])
BODY = b'{"event_id":"x"}'
HEADERS = {"Content-Type": "application/json"}

FORBIDDEN_ANSWERS = [
    "127.0.0.1",
    "127.255.255.254",
    "::1",
    "10.0.0.1",
    "172.16.0.1",
    "192.168.1.1",
    "100.64.0.1",
    "169.254.169.254",
    "fd00:ec2::254",
    "fe80::1",
    "fc00::1",
    "::ffff:127.0.0.1",
    "::ffff:169.254.169.254",
    "::ffff:10.0.0.1",
    "64:ff9b::a9fe:a9fe",
    "2002:a9fe:a9fe::1",
    "0.0.0.0",
    "::",
    "224.0.0.1",
    "ff02::1",
    "240.0.0.1",
    "255.255.255.255",
    "192.0.2.1",
    "2001:db8::1",
]


class FakeResolver:
    """Returns the scripted answers one per call; records every lookup."""

    def __init__(self, *answers: list[str]) -> None:
        self._answers = list(answers)
        self.calls: list[tuple[str, int]] = []

    async def __call__(self, host: str, port: int) -> list[str]:
        self.calls.append((host, port))
        index = min(len(self.calls), len(self._answers)) - 1
        return list(self._answers[index])


class RecordingBackend(httpcore.AsyncNetworkBackend):
    """Records connect requests and refuses them; never touches the network."""

    def __init__(self, *, hang: bool = False) -> None:
        self.connects: list[tuple[str, int]] = []
        self._hang = hang

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.connects.append((host, port))
        if self._hang:
            await asyncio.Event().wait()
        raise httpcore.ConnectError("refused")

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


def _transport(
    policy: UrlPolicy,
    resolver: FakeResolver,
    backend: RecordingBackend,
    *,
    deadline_seconds: float = 5.0,
    connect_timeout_seconds: float = 2.0,
) -> WebhookTransport:
    return WebhookTransport(
        policy,
        resolver=resolver,
        network_backend=backend,
        deadline_seconds=deadline_seconds,
        connect_timeout_seconds=connect_timeout_seconds,
    )


# --- SEC-03: forbidden destinations never reach the network ---------------------------------


@pytest.mark.case("SEC-03")
@BOTH
@pytest.mark.parametrize("address", FORBIDDEN_ANSWERS)
async def test_forbidden_address_is_rejected_without_connect(
    policy: UrlPolicy, address: str
) -> None:
    resolver = FakeResolver([address])
    backend = RecordingBackend()
    result = await _transport(policy, resolver, backend).deliver(HOOK_URL, BODY, HEADERS)
    assert result.error is DeliveryError.DESTINATION_FORBIDDEN
    assert result.status_code is None
    assert not result.delivered
    assert resolver.calls == [("hooks.example.com", 443)]
    assert backend.connects == []


@pytest.mark.case("SEC-03")
@pytest.mark.parametrize(
    "url",
    [
        "https://127.0.0.1/hook",
        "https://[::1]/hook",
        "http://169.254.169.254/latest/meta-data",
        "https://[::ffff:7f00:1]/hook",
        "https://user@hooks.example.com/hook",
        "ftp://hooks.example.com/hook",
        "https://0x7f.1/hook",
        "https://hooks.example.com/hook#frag",
    ],
)
async def test_syntax_violation_is_rejected_before_dns(url: str) -> None:
    resolver = FakeResolver([PUBLIC_V4])
    backend = RecordingBackend()
    result = await _transport(ANY, resolver, backend).deliver(url, BODY, HEADERS)
    assert result.error is DeliveryError.DESTINATION_FORBIDDEN
    assert resolver.calls == []
    assert backend.connects == []


@pytest.mark.case("SEC-03")
@pytest.mark.parametrize(
    "url",
    [
        "http://webhook-mock:8081/hooks/payments",
        "http://webhook-mock:8080/hooks/other",
        "https://webhook-mock:8080/hooks/payments",
    ],
)
async def test_mock_lookalikes_get_the_full_address_check(url: str) -> None:
    resolver = FakeResolver(["172.18.0.5"])
    backend = RecordingBackend()
    result = await _transport(ANY_TEST, resolver, backend).deliver(url, BODY, HEADERS)
    assert result.error is DeliveryError.DESTINATION_FORBIDDEN
    assert len(resolver.calls) == 1
    assert backend.connects == []


@pytest.mark.case("SEC-03")
@pytest.mark.parametrize("url", ["https://other.example.com/payments", MOCK_WEBHOOK_URL])
async def test_allowlist_rejects_unlisted_url_before_dns(url: str) -> None:
    resolver = FakeResolver(["172.18.0.5"])
    backend = RecordingBackend()
    result = await _transport(STRICT, resolver, backend).deliver(url, BODY, HEADERS)
    assert result.error is DeliveryError.DESTINATION_FORBIDDEN
    assert (resolver.calls, backend.connects) == ([], [])


@pytest.mark.case("SEC-03")
@BOTH
async def test_empty_and_garbage_answers_are_forbidden(policy: UrlPolicy) -> None:
    for answer in ([], ["not-an-ip"], ["999.1.1.1"]):
        backend = RecordingBackend()
        result = await _transport(policy, FakeResolver(answer), backend).deliver(
            HOOK_URL, BODY, HEADERS
        )
        assert result.error is DeliveryError.DESTINATION_FORBIDDEN
        assert backend.connects == []


# --- SEC-04: mixed answers and changing answers ---------------------------------------------


@pytest.mark.case("SEC-04")
@BOTH
@pytest.mark.parametrize("forbidden", ["127.0.0.1", "10.1.2.3", "::ffff:169.254.169.254"])
@pytest.mark.parametrize("forbidden_first", [True, False])
async def test_mixed_answer_is_rejected_as_a_whole(
    policy: UrlPolicy, forbidden: str, forbidden_first: bool
) -> None:
    answer = [forbidden, PUBLIC_V4] if forbidden_first else [PUBLIC_V4, PUBLIC_V6, forbidden]
    backend = RecordingBackend()
    resolver = FakeResolver(answer)
    result = await _transport(policy, resolver, backend).deliver(HOOK_URL, BODY, HEADERS)
    assert result.error is DeliveryError.DESTINATION_FORBIDDEN
    assert len(resolver.calls) == 1
    assert backend.connects == []


@pytest.mark.case("SEC-04")
@BOTH
async def test_connects_only_to_validated_addresses_with_one_lookup(policy: UrlPolicy) -> None:
    # Any later lookup would see a private address; there must not be one.
    resolver = FakeResolver([PUBLIC_V4, PUBLIC_V6], ["127.0.0.1"])
    backend = RecordingBackend()
    result = await _transport(policy, resolver, backend).deliver(HOOK_URL, BODY, HEADERS)
    assert result.error is DeliveryError.NETWORK_ERROR
    assert len(resolver.calls) == 1
    assert backend.connects == [(PUBLIC_V4, 443), (PUBLIC_V6, 443)]


@pytest.mark.case("SEC-04")
@BOTH
async def test_rebinding_between_attempts_is_checked_again(policy: UrlPolicy) -> None:
    resolver = FakeResolver([PUBLIC_V4], ["127.0.0.1"], [PUBLIC_V4_OTHER])
    backend = RecordingBackend()
    transport = _transport(policy, resolver, backend)

    first = await transport.deliver(HOOK_URL, BODY, HEADERS)
    second = await transport.deliver(HOOK_URL, BODY, HEADERS)
    third = await transport.deliver(HOOK_URL, BODY, HEADERS)

    assert [first.error, second.error, third.error] == [
        DeliveryError.NETWORK_ERROR,
        DeliveryError.DESTINATION_FORBIDDEN,
        DeliveryError.NETWORK_ERROR,
    ]
    assert len(resolver.calls) == 3
    assert backend.connects == [(PUBLIC_V4, 443), (PUBLIC_V4_OTHER, 443)]


@pytest.mark.case("SEC-04")
@pytest.mark.parametrize(
    ("url", "target"),
    [
        (f"https://{PUBLIC_V4}/hook", (PUBLIC_V4, 443)),
        (f"http://{PUBLIC_V4}:8080/hook?a=1", (PUBLIC_V4, 8080)),
        (f"https://[{PUBLIC_V6}]:8443/hook", (PUBLIC_V6, 8443)),
        ("https://[2606:4700:4700:0:0:0:0:1111]/hook", (PUBLIC_V6, 443)),
    ],
)
async def test_ip_literal_is_not_resolved_and_is_pinned(url: str, target: tuple[str, int]) -> None:
    resolver = FakeResolver(["127.0.0.1"])
    backend = RecordingBackend()
    result = await _transport(ANY, resolver, backend).deliver(url, BODY, HEADERS)
    assert result.error is DeliveryError.NETWORK_ERROR
    assert resolver.calls == []
    assert backend.connects == [target]


@pytest.mark.case("SEC-04")
async def test_mock_exception_is_resolved_and_pinned_without_range_check() -> None:
    resolver = FakeResolver(["172.18.0.5"], ["10.9.9.9"])
    backend = RecordingBackend()
    transport = _transport(ANY_TEST, resolver, backend)
    first = await transport.deliver(MOCK_WEBHOOK_URL, BODY, HEADERS)
    second = await transport.deliver(MOCK_WEBHOOK_URL, BODY, HEADERS)
    assert first.error is second.error is DeliveryError.NETWORK_ERROR
    assert resolver.calls == [("webhook-mock", 8080), ("webhook-mock", 8080)]
    assert backend.connects == [("172.18.0.5", 8080), ("10.9.9.9", 8080)]


# --- pinned backend ------------------------------------------------------------------------


def _pinned(url: str, addresses: list[str], backend: RecordingBackend) -> PinnedNetworkBackend:
    destination = ANY.check_syntax(url)
    validated = ANY.check_addresses(destination, addresses)
    return PinnedNetworkBackend(backend, destination, validated, 1.0)


@pytest.mark.case("SEC-04")
@pytest.mark.parametrize(
    ("host", "port"),
    [
        ("evil.example.com", 443),
        ("hooks.example.com.", 443),
        ("hooks.example.com", 8443),
        ("127.0.0.1", 443),
        (PUBLIC_V4, 443),
    ],
)
async def test_pinned_backend_refuses_any_other_target(host: str, port: int) -> None:
    backend = RecordingBackend()
    pinned = _pinned(HOOK_URL, [PUBLIC_V4], backend)
    with pytest.raises(PinningViolation):
        await pinned.connect_tcp(host, port)
    assert backend.connects == []


@pytest.mark.case("SEC-04")
@pytest.mark.parametrize("host", ["::1", "[::1]", "not-an-ip", "2606:4700:4700::1112"])
async def test_pinned_backend_compares_ip_literals_by_value(host: str) -> None:
    backend = RecordingBackend()
    pinned = _pinned(f"https://[{PUBLIC_V6}]/hook", [PUBLIC_V6], backend)
    with pytest.raises(PinningViolation):
        await pinned.connect_tcp(host, 443)
    with pytest.raises(httpcore.ConnectError):
        await pinned.connect_tcp(f"[{PUBLIC_V6.upper()}]", 443)
    assert backend.connects == [(PUBLIC_V6, 443)]


@pytest.mark.case("SEC-04")
async def test_pinned_backend_accepts_requested_host_case_insensitively() -> None:
    backend = RecordingBackend()
    pinned = _pinned(HOOK_URL, [PUBLIC_V4], backend)
    with pytest.raises(httpcore.ConnectError):
        await pinned.connect_tcp("HOOKS.example.com", 443)
    assert backend.connects == [(PUBLIC_V4, 443)]


@pytest.mark.case("SEC-04")
async def test_pinned_backend_refuses_unix_sockets_and_empty_pins() -> None:
    backend = RecordingBackend()
    pinned = _pinned(HOOK_URL, [PUBLIC_V4], backend)
    with pytest.raises(PinningViolation):
        await pinned.connect_unix_socket("/var/run/docker.sock")
    with pytest.raises(ValueError, match="validated address"):
        PinnedNetworkBackend(backend, ANY.check_syntax(HOOK_URL), [], 1.0)
    await pinned.sleep(0)
    assert backend.connects == []


async def test_pinning_violation_is_classified_as_forbidden() -> None:
    assert classify_exception(PinningViolation()) is DeliveryError.DESTINATION_FORBIDDEN
    assert "hooks" not in str(PinningViolation())


# --- deadline and connect timeout ----------------------------------------------------------


@pytest.mark.case("WH-10")
async def test_connect_timeout_is_enforced_even_if_backend_ignores_it() -> None:
    backend = RecordingBackend(hang=True)
    transport = _transport(
        ANY,
        FakeResolver([PUBLIC_V4, PUBLIC_V4_OTHER]),
        backend,
        deadline_seconds=2.0,
        connect_timeout_seconds=0.2,
    )
    started = time.monotonic()
    result = await transport.deliver(HOOK_URL, BODY, HEADERS)
    elapsed = time.monotonic() - started
    assert result.error is DeliveryError.TIMEOUT
    assert 0.2 <= elapsed < 1.0
    assert result.duration_seconds == pytest.approx(elapsed, abs=0.05)
    # The budget is shared: a hanging first address leaves nothing for the second.
    assert backend.connects == [(PUBLIC_V4, 443)]


@pytest.mark.case("WH-10")
async def test_deadline_covers_dns_resolution() -> None:
    async def hanging(host: str, port: int) -> list[str]:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    backend = RecordingBackend()
    transport = WebhookTransport(
        ANY,
        resolver=hanging,
        network_backend=backend,
        deadline_seconds=0.3,
        connect_timeout_seconds=0.1,
    )
    started = time.monotonic()
    result = await transport.deliver(HOOK_URL, BODY, HEADERS)
    assert result.error is DeliveryError.TIMEOUT
    assert 0.3 <= time.monotonic() - started < 1.0
    assert backend.connects == []


async def test_dns_failure_is_a_network_error() -> None:
    async def failing(host: str, port: int) -> list[str]:
        raise socket.gaierror(socket.EAI_NONAME, "Name or service not known")

    backend = RecordingBackend()
    result = await WebhookTransport(ANY, resolver=failing, network_backend=backend).deliver(
        HOOK_URL, BODY, HEADERS
    )
    assert result == DeliveryResult(None, DeliveryError.NETWORK_ERROR, result.duration_seconds)
    assert backend.connects == []


# --- construction and input ----------------------------------------------------------------


def test_defaults_follow_the_spec() -> None:
    transport = WebhookTransport(ANY)
    assert (DEFAULT_DEADLINE_SECONDS, DEFAULT_CONNECT_TIMEOUT_SECONDS) == (5.0, 2.0)
    assert transport.deadline_seconds == 5.0
    assert transport.connect_timeout_seconds == 2.0


@pytest.mark.parametrize(
    ("deadline", "connect"), [(0, 0), (-1, 1), (5, 0), (5, -1), (5, 5.01), (float("nan"), 1)]
)
def test_rejects_invalid_timeouts(deadline: float, connect: float) -> None:
    with pytest.raises(ValueError, match=r"deadline|timeout"):
        WebhookTransport(ANY, deadline_seconds=deadline, connect_timeout_seconds=connect)


def test_default_tls_context_verifies() -> None:
    context = default_ssl_context()
    assert context.verify_mode is ssl.CERT_REQUIRED
    assert context.check_hostname
    assert context.minimum_version >= ssl.TLSVersion.TLSv1_2


def test_rejects_non_verifying_tls_context() -> None:
    no_hostname = ssl.create_default_context()
    no_hostname.check_hostname = False
    no_verify = ssl.create_default_context()
    no_verify.check_hostname = False
    no_verify.verify_mode = ssl.CERT_NONE
    for context in (no_hostname, no_verify):
        with pytest.raises(ValueError, match="verify"):
            WebhookTransport(ANY, ssl_context=context)


@pytest.mark.parametrize(
    "name",
    [
        "Host",
        "content-length",
        "Transfer-Encoding",
        "Connection",
        "Cookie",
        "Authorization",
        "Proxy-Authorization",
        "X-API-Key",
        "Idempotency-Key",
    ],
)
async def test_reserved_headers_are_a_programming_error(name: str) -> None:
    backend = RecordingBackend()
    resolver = FakeResolver([PUBLIC_V4])
    transport = _transport(ANY, resolver, backend)
    with pytest.raises(ValueError, match="reserved headers") as exc:
        await transport.deliver(HOOK_URL, BODY, {**HEADERS, name: "secret-value"})
    assert "secret-value" not in str(exc.value)
    assert (resolver.calls, backend.connects) == ([], [])


# --- classification ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (200, None),
        (201, None),
        (202, None),
        (204, None),
        (299, None),
        (300, DeliveryError.HTTP_3XX),
        (301, DeliveryError.HTTP_3XX),
        (399, DeliveryError.HTTP_3XX),
        (400, DeliveryError.HTTP_4XX),
        (408, DeliveryError.HTTP_4XX),
        (429, DeliveryError.HTTP_4XX),
        (499, DeliveryError.HTTP_4XX),
        (500, DeliveryError.HTTP_5XX),
        (503, DeliveryError.HTTP_5XX),
        (599, DeliveryError.HTTP_5XX),
        (100, DeliveryError.PROTOCOL_ERROR),
        (101, DeliveryError.PROTOCOL_ERROR),
        (199, DeliveryError.PROTOCOL_ERROR),
        (600, DeliveryError.PROTOCOL_ERROR),
        (999, DeliveryError.PROTOCOL_ERROR),
    ],
)
def test_status_classification(status: int, expected: DeliveryError | None) -> None:
    assert status_error(status) is expected


def _chained(outer: Exception, cause: BaseException) -> Exception:
    outer.__cause__ = cause
    return outer


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (TimeoutError(), DeliveryError.TIMEOUT),
        (httpcore.ConnectTimeout("x"), DeliveryError.TIMEOUT),
        (httpcore.ReadTimeout("x"), DeliveryError.TIMEOUT),
        (httpcore.WriteTimeout("x"), DeliveryError.TIMEOUT),
        (httpcore.PoolTimeout("x"), DeliveryError.TIMEOUT),
        (httpx.ReadTimeout("x"), DeliveryError.TIMEOUT),
        (ConnectionRefusedError(), DeliveryError.NETWORK_ERROR),
        (ConnectionResetError(), DeliveryError.NETWORK_ERROR),
        (socket.gaierror(), DeliveryError.NETWORK_ERROR),
        (httpcore.ConnectError("x"), DeliveryError.NETWORK_ERROR),
        (httpcore.ReadError("x"), DeliveryError.NETWORK_ERROR),
        (httpcore.WriteError("x"), DeliveryError.NETWORK_ERROR),
        (httpx.ConnectError("x"), DeliveryError.NETWORK_ERROR),
        (ssl.SSLCertVerificationError(), DeliveryError.PROTOCOL_ERROR),
        (_chained(httpcore.ConnectError("x"), ssl.SSLError()), DeliveryError.PROTOCOL_ERROR),
        (
            _chained(httpcore.ConnectError("x"), _chained(OSError(), ssl.SSLEOFError())),
            DeliveryError.PROTOCOL_ERROR,
        ),
        (httpcore.RemoteProtocolError("x"), DeliveryError.PROTOCOL_ERROR),
        (httpcore.LocalProtocolError("x"), DeliveryError.PROTOCOL_ERROR),
        (httpcore.UnsupportedProtocol("x"), DeliveryError.PROTOCOL_ERROR),
        (httpx.RemoteProtocolError("x"), DeliveryError.PROTOCOL_ERROR),
        (httpx.InvalidURL("x"), DeliveryError.PROTOCOL_ERROR),
    ],
)
def test_exception_classification(exc: Exception, expected: DeliveryError) -> None:
    assert classify_exception(exc) is expected


def test_classification_survives_cause_cycles() -> None:
    first = httpcore.ConnectError("a")
    second = OSError("b")
    first.__cause__ = second
    second.__context__ = first
    assert classify_exception(first) is DeliveryError.NETWORK_ERROR


def test_result_exposes_no_payload_fields() -> None:
    result = DeliveryResult(200, None, 0.1)
    assert result.delivered
    assert set(DeliveryResult.__slots__) == {"status_code", "error", "duration_seconds"}
    assert not DeliveryResult(503, DeliveryError.HTTP_5XX, 0.1).delivered


# --- default resolver ----------------------------------------------------------------------


async def test_system_resolver_returns_unique_addresses() -> None:
    addresses = await system_resolver("localhost", 443)
    assert addresses
    assert len(addresses) == len(set(addresses))
    assert all(ipaddress.ip_address(address).is_loopback for address in addresses)


async def test_system_resolver_passes_literals_through() -> None:
    assert await system_resolver("127.0.0.1", 80) == ["127.0.0.1"]


@pytest.mark.case("SEC-04")
async def test_duplicate_answers_are_tried_once() -> None:
    backend = RecordingBackend()
    resolver = FakeResolver([PUBLIC_V4, PUBLIC_V4, PUBLIC_V6, PUBLIC_V4])
    await _transport(ANY, resolver, backend).deliver(HOOK_URL, BODY, HEADERS)
    assert backend.connects == [(PUBLIC_V4, 443), (PUBLIC_V6, 443)]
