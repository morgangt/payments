"""Outbound webhook HTTP client with a pinned, policy-checked destination address.

Spec §7.2, §2.1 (HTTP row), invariant I10. Decision of spike 0.3: HTTPX ``AsyncClient`` on top
of a custom transport whose ``httpcore`` connection pool gets a pinned network backend; no
``httpcore`` patches are needed.

Every :meth:`WebhookTransport.deliver` call, in order and under one total deadline:

1. :meth:`UrlPolicy.check_syntax` on the URL (no DNS);
2. one resolution of *all* A/AAAA records (IP literals are not resolved);
3. :meth:`UrlPolicy.check_addresses` on the whole answer (a mixed answer is rejected);
4. a fresh single-connection pool whose backend ignores the host ``httpcore`` asks for and
   connects only to the validated addresses. The URL keeps the original hostname, so the
   ``Host`` header, TLS SNI and certificate verification all use it.

There is no second DNS lookup anywhere, so the answer cannot change between the check and the
connection (DNS rebinding). Redirects are not followed, the environment (proxies, CA bundle
variables) is never read, cookies are neither stored nor sent, the body is streamed and only
a small prefix is read and discarded.

Loopback destinations are reachable only through the mock exception of the policy itself.
Tests that talk to local servers substitute a ``UrlPolicy`` subclass; nothing in the runtime
configuration can widen the address check.
"""

from __future__ import annotations

import asyncio
import contextlib
import http.cookiejar
import ipaddress
import socket
import ssl
import time
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from typing import Final, cast

import httpcore
import httpx

from payments.adapters.urlpolicy import Destination, DestinationForbidden, IPAddress, UrlPolicy
from payments.domain.constants import DeliveryError

type Resolver = Callable[[str, int], Awaitable[list[str]]]

DEFAULT_DEADLINE_SECONDS: Final = 5.0
DEFAULT_CONNECT_TIMEOUT_SECONDS: Final = 2.0
RESPONSE_READ_LIMIT: Final = 64 * 1024

# Headers the transport owns. A caller supplying one of them is a programming error.
_RESERVED_HEADERS: Final = frozenset(
    {
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "cookie",
        "authorization",
        "proxy-authorization",
        "x-api-key",
        "idempotency-key",
    }
)
_DEFAULT_HEADERS: Final = {
    "User-Agent": "payments-webhook/1",
    "Accept": "*/*",
    "Accept-Encoding": "identity",
    "Connection": "close",
}
_TIMEOUTS: Final = (TimeoutError, httpcore.TimeoutException, httpx.TimeoutException)
_NETWORK: Final = (OSError, httpcore.NetworkError, httpx.NetworkError)


class PinningViolation(Exception):
    """``httpcore`` asked for a connection other than the pinned destination."""

    def __init__(self) -> None:
        super().__init__("connection target differs from the pinned destination")


_TRANSPORT_ERRORS: Final = (
    PinningViolation,
    OSError,
    httpcore.TimeoutException,
    httpcore.NetworkError,
    httpcore.ProtocolError,
    httpcore.UnsupportedProtocol,
    httpx.HTTPError,
    httpx.InvalidURL,
)


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    """Outcome of one HTTP call. Never carries the URL, headers or response body."""

    status_code: int | None
    error: DeliveryError | None
    duration_seconds: float

    @property
    def delivered(self) -> bool:
        return self.error is None


async def system_resolver(host: str, port: int) -> list[str]:
    """All A and AAAA addresses of ``host`` in resolver order, without duplicates."""
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(
        host, port, family=socket.AF_UNSPEC, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
    )
    return list(dict.fromkeys(str(info[4][0]) for info in infos))


def default_ssl_context() -> ssl.SSLContext:
    """Verifying TLS ≥ 1.2 context with the bundled CA set; ``SSL_CERT_FILE`` is ignored."""
    context = httpx.create_ssl_context(verify=True, trust_env=False)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context


def status_error(status_code: int) -> DeliveryError | None:
    """Any 2xx is success (spec §7.2); a final status outside 2xx…5xx is a protocol error."""
    if 200 <= status_code <= 299:
        return None
    if 300 <= status_code <= 399:
        return DeliveryError.HTTP_3XX
    if 400 <= status_code <= 499:
        return DeliveryError.HTTP_4XX
    if 500 <= status_code <= 599:
        return DeliveryError.HTTP_5XX
    return DeliveryError.PROTOCOL_ERROR


def _caused_by_tls(exc: BaseException) -> bool:
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        if isinstance(current, ssl.SSLError):
            return True
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return False


def classify_exception(exc: BaseException) -> DeliveryError:
    """Map a transport failure to a safe reason code; the exception text is never used."""
    if isinstance(exc, PinningViolation):
        return DeliveryError.DESTINATION_FORBIDDEN
    if isinstance(exc, _TIMEOUTS):
        return DeliveryError.TIMEOUT
    if _caused_by_tls(exc):
        return DeliveryError.PROTOCOL_ERROR
    if isinstance(exc, _NETWORK):
        return DeliveryError.NETWORK_ERROR
    return DeliveryError.PROTOCOL_ERROR


def _same_host(destination: Destination, requested: str) -> bool:
    if destination.ip_literal is None:
        return requested.lower() == destination.host
    try:
        return ipaddress.ip_address(requested.strip("[]")) == destination.ip_literal
    except ValueError:
        return False


class _HandshakeStream(httpcore.AsyncNetworkStream):
    """Plain stream right after connect: TLS must finish within the same connect budget."""

    def __init__(self, inner: httpcore.AsyncNetworkStream, connect_deadline: float) -> None:
        self._inner = inner
        self._connect_deadline = connect_deadline

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:  # noqa: ASYNC109
        return await self._inner.read(max_bytes, timeout)

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:  # noqa: ASYNC109
        await self._inner.write(buffer, timeout)

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109 - httpcore backend interface
    ) -> httpcore.AsyncNetworkStream:
        try:
            async with asyncio.timeout_at(self._connect_deadline):
                return await self._inner.start_tls(ssl_context, server_hostname, timeout)
        except TimeoutError:
            await self._inner.aclose()
            raise httpcore.ConnectTimeout("connect timeout") from None
        except BaseException:
            # httpcore does not close a stream whose handshake was cancelled.
            await self._inner.aclose()
            raise

    def get_extra_info(self, info: str) -> object:
        return self._inner.get_extra_info(info)


class PinnedNetworkBackend(httpcore.AsyncNetworkBackend):
    """Connects only to pre-validated addresses of one destination.

    The host requested by ``httpcore`` must be the destination host; it is used for nothing
    else (SNI and certificate checks happen later against the URL hostname). Validated
    addresses are tried in order; TCP connect and TLS handshake share one connect budget.
    """

    def __init__(
        self,
        inner: httpcore.AsyncNetworkBackend,
        destination: Destination,
        addresses: Sequence[IPAddress],
        connect_timeout: float,
    ) -> None:
        if not addresses:
            raise ValueError("at least one validated address is required")
        self._inner = inner
        self._destination = destination
        self._addresses = tuple(dict.fromkeys(addresses))
        self._connect_timeout = connect_timeout

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109 - httpcore backend interface
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        if port != self._destination.port or not _same_host(self._destination, host):
            raise PinningViolation
        budget = self._connect_timeout if timeout is None else min(timeout, self._connect_timeout)
        connect_deadline = asyncio.get_running_loop().time() + budget
        try:
            async with asyncio.timeout_at(connect_deadline):
                stream = await self._connect_first(port, budget, local_address, socket_options)
        except TimeoutError:
            raise httpcore.ConnectTimeout("connect timeout") from None
        return _HandshakeStream(stream, connect_deadline)

    async def _connect_first(
        self,
        port: int,
        budget: float,
        local_address: str | None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None,
    ) -> httpcore.AsyncNetworkStream:
        *fallbacks, last = self._addresses
        for address in fallbacks:
            with contextlib.suppress(httpcore.ConnectError):
                return await self._inner.connect_tcp(
                    str(address), port, budget, local_address, socket_options
                )
        return await self._inner.connect_tcp(str(last), port, budget, local_address, socket_options)

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,  # noqa: ASYNC109 - httpcore backend interface
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise PinningViolation

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class _ResponseStream(httpx.AsyncByteStream):
    def __init__(self, response: httpcore.Response) -> None:
        self._response = response

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in self._response.aiter_stream():
            yield chunk

    async def aclose(self) -> None:
        await self._response.aclose()


class _PoolTransport(httpx.AsyncBaseTransport):
    """HTTPX transport over a caller-built ``httpcore`` pool (no proxies, no env)."""

    def __init__(self, pool: httpcore.AsyncConnectionPool) -> None:
        self._pool = pool

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        core_request = httpcore.Request(
            method=request.method,
            url=httpcore.URL(
                scheme=request.url.raw_scheme,
                host=request.url.raw_host,
                port=request.url.port,
                target=request.url.raw_path,
            ),
            headers=request.headers.raw,
            content=request.stream,
            extensions=request.extensions,
        )
        response = await self._pool.handle_async_request(core_request)
        return httpx.Response(
            status_code=response.status,
            headers=response.headers,
            stream=_ResponseStream(response),
            extensions=response.extensions,
        )

    async def aclose(self) -> None:
        await self._pool.aclose()


def _cookie_jar() -> http.cookiejar.CookieJar:
    """A jar whose policy refuses every domain: nothing is stored, nothing is sent."""
    return http.cookiejar.CookieJar(http.cookiejar.DefaultCookiePolicy(allowed_domains=[]))


def _check_headers(headers: Mapping[str, str]) -> None:
    reserved = sorted(name.lower() for name in headers if name.lower() in _RESERVED_HEADERS)
    if reserved:
        raise ValueError(f"reserved headers must not be supplied: {', '.join(reserved)}")


class _Attempt:
    __slots__ = ("status_code",)

    def __init__(self) -> None:
        self.status_code: int | None = None


class WebhookTransport:
    """One POST per :meth:`deliver` call; outcome classified per spec §7.2."""

    def __init__(
        self,
        policy: UrlPolicy,
        *,
        resolver: Resolver = system_resolver,
        deadline_seconds: float = DEFAULT_DEADLINE_SECONDS,
        connect_timeout_seconds: float = DEFAULT_CONNECT_TIMEOUT_SECONDS,
        ssl_context: ssl.SSLContext | None = None,
        network_backend: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        if not deadline_seconds > 0:
            raise ValueError("deadline must be positive")
        if not 0 < connect_timeout_seconds <= deadline_seconds:
            raise ValueError("connect timeout must be positive and within the deadline")
        context = default_ssl_context() if ssl_context is None else ssl_context
        if not context.check_hostname or context.verify_mode is not ssl.CERT_REQUIRED:
            raise ValueError("TLS context must verify the certificate and the hostname")
        self._policy = policy
        self._resolver = resolver
        self._deadline = deadline_seconds
        self._connect_timeout = connect_timeout_seconds
        self._ssl_context = context
        self._network_backend = (
            httpcore.AnyIOBackend() if network_backend is None else network_backend
        )

    @property
    def deadline_seconds(self) -> float:
        return self._deadline

    @property
    def connect_timeout_seconds(self) -> float:
        return self._connect_timeout

    async def deliver(self, url: str, body: bytes, headers: Mapping[str, str]) -> DeliveryResult:
        """POST ``body`` to ``url``. Never raises for network, HTTP or policy failures."""
        _check_headers(headers)
        attempt = _Attempt()
        started = time.monotonic()
        error: DeliveryError | None
        try:
            async with asyncio.timeout(self._deadline):
                destination = self._policy.check_syntax(url)
                addresses = await self._resolve(destination)
                await self._exchange(destination, addresses, body, headers, attempt)
            error = None
        except DestinationForbidden:
            error = DeliveryError.DESTINATION_FORBIDDEN
        except _TRANSPORT_ERRORS as exc:
            error = classify_exception(exc)
        duration = time.monotonic() - started
        if attempt.status_code is not None:
            # The receiver has answered; a failure while discarding the body changes nothing.
            error = status_error(attempt.status_code)
        return DeliveryResult(attempt.status_code, error, duration)

    async def _resolve(self, destination: Destination) -> list[IPAddress]:
        if destination.ip_literal is not None:
            answer = [str(destination.ip_literal)]
        else:
            answer = await self._resolver(destination.host, destination.port)
        return self._policy.check_addresses(destination, answer)

    async def _exchange(
        self,
        destination: Destination,
        addresses: Sequence[IPAddress],
        body: bytes,
        headers: Mapping[str, str],
        attempt: _Attempt,
    ) -> None:
        backend = PinnedNetworkBackend(
            self._network_backend, destination, addresses, self._connect_timeout
        )
        pool = httpcore.AsyncConnectionPool(
            ssl_context=self._ssl_context,
            max_connections=1,
            max_keepalive_connections=0,
            http1=True,
            http2=False,
            retries=0,
            network_backend=backend,
        )
        client = httpx.AsyncClient(
            transport=_PoolTransport(pool),
            headers=_DEFAULT_HEADERS,
            cookies=_cookie_jar(),
            timeout=httpx.Timeout(self._deadline, connect=self._connect_timeout),
            follow_redirects=False,
            trust_env=False,
        )
        async with (
            client,
            client.stream("POST", destination.url, content=body, headers=dict(headers)) as resp,
        ):
            attempt.status_code = resp.status_code
            received = 0
            # httpx types this as an iterator; it is an async generator that must be closed.
            raw = cast(AsyncGenerator[bytes], resp.aiter_raw())
            async with contextlib.aclosing(raw) as chunks:
                async for chunk in chunks:
                    received += len(chunk)
                    if received >= RESPONSE_READ_LIMIT:
                        break
