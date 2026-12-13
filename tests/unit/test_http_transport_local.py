"""Webhook transport against local HTTP/TLS servers on 127.0.0.1 (spec §7.2, I10).

Needs no Docker: servers are asyncio sockets in the test process, certificates come from a
throwaway ``trustme`` CA, and names such as ``hooks.test.example`` are mapped by a fake
resolver. Loopback is forbidden by the real policy, so these tests use :class:`LoopbackPolicy`,
a test-only subclass that accepts answers made solely of 127.0.0.0/8 addresses. The runtime
has no setting that can do the same.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import ipaddress
import socket
import ssl
import struct
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path

import httpcore
import pytest
import trustme
from cryptography import x509

from payments.adapters.http_transport import RESPONSE_READ_LIMIT, WebhookTransport
from payments.adapters.urlpolicy import Destination, IPAddress, UrlPolicy
from payments.domain.constants import AppEnv, DeliveryError, WebhookUrlPolicy

pytestmark = pytest.mark.unit

HOST = "hooks.test.example"
BODY = b'{"event_id":"9ed0379a-c6e1-484d-b54d-44c5bf79c210"}'
HEADERS = {
    "Content-Type": "application/json",
    "X-Webhook-Id": "9ed0379a-c6e1-484d-b54d-44c5bf79c210",
    "X-Webhook-Attempt": "1",
}
_LOOPBACK = ipaddress.ip_network("127.0.0.0/8")


class LoopbackPolicy(UrlPolicy):
    """Test-only policy: an answer made only of 127.0.0.0/8 addresses counts as public."""

    @staticmethod
    def check_addresses(destination: Destination, addresses: Iterable[str]) -> list[IPAddress]:
        answer = list(addresses)
        with contextlib.suppress(ValueError):
            parsed = [ipaddress.ip_address(address) for address in answer]
            if parsed and all(address in _LOOPBACK for address in parsed):
                return parsed
        return UrlPolicy.check_addresses(destination, answer)


POLICY = LoopbackPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.TEST)


class Resolver:
    def __init__(self, mapping: dict[str, list[str]]) -> None:
        self._mapping = mapping
        self.calls: list[str] = []

    async def __call__(self, host: str, port: int) -> list[str]:
        self.calls.append(host)
        return list(self._mapping[host])


# --- client side recording -----------------------------------------------------------------


class CountingStream(httpcore.AsyncNetworkStream):
    def __init__(self, inner: httpcore.AsyncNetworkStream, backend: CountingBackend) -> None:
        self._inner = inner
        self._backend = backend

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:  # noqa: ASYNC109
        data = await self._inner.read(max_bytes, timeout)
        self._backend.bytes_read += len(data)
        return data

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:  # noqa: ASYNC109
        await self._inner.write(buffer, timeout)

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109
    ) -> httpcore.AsyncNetworkStream:
        self._backend.server_hostnames.append(server_hostname)
        inner = await self._inner.start_tls(ssl_context, server_hostname, timeout)
        return CountingStream(inner, self._backend)

    def get_extra_info(self, info: str) -> object:
        return self._inner.get_extra_info(info)


class CountingBackend(httpcore.AsyncNetworkBackend):
    """Real sockets via AnyIO; records connect targets, TLS server names and bytes read."""

    def __init__(self) -> None:
        self._inner = httpcore.AnyIOBackend()
        self.connects: list[tuple[str, int]] = []
        self.server_hostnames: list[str | None] = []
        self.bytes_read = 0

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.connects.append((host, port))
        stream = await self._inner.connect_tcp(host, port, timeout, local_address, socket_options)
        return CountingStream(stream, self)

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


# --- local server --------------------------------------------------------------------------

type Handler = Callable[
    [asyncio.StreamReader, asyncio.StreamWriter, "LocalServer"], Awaitable[None]
]


@dataclass
class Request:
    head: bytes
    body: bytes

    @property
    def request_line(self) -> str:
        return self.head.split(b"\r\n", 1)[0].decode("ascii")

    def header(self, name: str) -> list[str]:
        values = []
        for line in self.head.split(b"\r\n")[1:]:
            key, _, value = line.decode("latin-1").partition(":")
            if key.strip().lower() == name.lower():
                values.append(value.strip())
        return values


@dataclass
class LocalServer:
    handler: Handler
    ssl_context: ssl.SSLContext | None = None
    host: str = "127.0.0.1"
    port: int = 0
    connections: int = 0
    peers: list[str] = field(default_factory=list)
    requests: list[Request] = field(default_factory=list)
    sni: list[str | None] = field(default_factory=list)
    bytes_written: int = 0
    _server: asyncio.Server | None = None
    _tasks: set[asyncio.Task[None]] = field(default_factory=set)

    async def __aenter__(self) -> LocalServer:
        if self.ssl_context is not None:
            self.ssl_context.sni_callback = self._on_sni
        self._server = await asyncio.start_server(
            self._on_connection, self.host, 0, ssl=self.ssl_context
        )
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        assert self._server is not None
        self._server.close()
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._server.abort_clients()
        await self._server.wait_closed()

    def _on_sni(self, _obj: ssl.SSLObject, name: str | None, _ctx: ssl.SSLContext) -> None:
        self.sni.append(name)

    async def _on_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)
        self.connections += 1
        self.peers.append(writer.get_extra_info("peername")[0])
        try:
            with contextlib.suppress(ConnectionError, asyncio.IncompleteReadError, ssl.SSLError):
                await self.handler(reader, writer, self)
        finally:
            writer.close()
            with contextlib.suppress(ConnectionError, ssl.SSLError):
                await writer.wait_closed()
            self._tasks.discard(task)

    async def read_request(self, reader: asyncio.StreamReader) -> Request:
        head = await reader.readuntil(b"\r\n\r\n")
        request = Request(head, b"")
        length = int((request.header("content-length") or ["0"])[0])
        request.body = await reader.readexactly(length)
        self.requests.append(request)
        return request


def respond(status: int, *extra: str, body: bytes = b"") -> Handler:
    async def handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
    ) -> None:
        await server.read_request(reader)
        lines = [f"HTTP/1.1 {status} Status", f"Content-Length: {len(body)}", *extra]
        writer.write(("\r\n".join(lines) + "\r\n\r\n").encode("ascii") + body)
        await writer.drain()

    return handler


async def hang(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
) -> None:
    await server.read_request(reader)
    await asyncio.Event().wait()


def _reset(writer: asyncio.StreamWriter) -> None:
    sock = writer.get_extra_info("socket")
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    writer.transport.abort()


def reset_after(prefix: bytes) -> Handler:
    async def handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
    ) -> None:
        await server.read_request(reader)
        if prefix:
            writer.write(prefix)
            await writer.drain()
            await asyncio.sleep(0.05)
        _reset(writer)

    return handler


# --- fixtures ------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def ca() -> trustme.CA:
    return trustme.CA()


@pytest.fixture(scope="module")
def client_tls(ca: trustme.CA) -> ssl.SSLContext:
    context = ssl.create_default_context()
    ca.configure_trust(context)
    return context


def server_tls(ca: trustme.CA, *identities: str) -> ssl.SSLContext:
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ca.issue_cert(*identities).configure_cert(context)
    return context


@dataclass
class Harness:
    transport: WebhookTransport
    resolver: Resolver
    backend: CountingBackend


def harness(
    client_tls: ssl.SSLContext,
    answer: list[str] | None = None,
    *,
    deadline: float = 3.0,
    connect: float = 1.0,
) -> Harness:
    resolver = Resolver({HOST: answer or ["127.0.0.1"]})
    backend = CountingBackend()
    transport = WebhookTransport(
        POLICY,
        resolver=resolver,
        deadline_seconds=deadline,
        connect_timeout_seconds=connect,
        ssl_context=client_tls,
        network_backend=backend,
    )
    return Harness(transport, resolver, backend)


@contextlib.asynccontextmanager
async def serve(handler: Handler, tls: ssl.SSLContext | None = None) -> AsyncIterator[LocalServer]:
    async with LocalServer(handler, tls) as server:
        yield server


def url(server: LocalServer, path: str = "/hook?x=1") -> str:
    scheme = "http" if server.ssl_context is None else "https"
    return f"{scheme}://{HOST}:{server.port}{path}"


# --- status codes --------------------------------------------------------------------------


@pytest.mark.case("WH-08")
@pytest.mark.parametrize("status", [200, 201, 202, 204, 299])
async def test_any_2xx_is_delivered(client_tls: ssl.SSLContext, status: int) -> None:
    h = harness(client_tls)
    async with serve(respond(status)) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert result.delivered
    assert (result.status_code, result.error) == (status, None)
    assert result.duration_seconds > 0


@pytest.mark.case("WH-09")
@pytest.mark.parametrize(
    ("status", "error"),
    [
        (400, DeliveryError.HTTP_4XX),
        (408, DeliveryError.HTTP_4XX),
        (429, DeliveryError.HTTP_4XX),
        (500, DeliveryError.HTTP_5XX),
        (503, DeliveryError.HTTP_5XX),
    ],
)
async def test_error_statuses_are_classified(
    client_tls: ssl.SSLContext, status: int, error: DeliveryError
) -> None:
    h = harness(client_tls)
    async with serve(respond(status, body=b"nope")) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (result.status_code, result.error) == (status, error)
    assert len(server.requests) == 1


@pytest.mark.case("WH-09")
@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
async def test_redirect_is_not_followed(client_tls: ssl.SSLContext, status: int) -> None:
    h = harness(client_tls)
    async with serve(respond(status)) as server:
        server.handler = respond(status, f"Location: {url(server, '/elsewhere')}")
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (result.status_code, result.error) == (status, DeliveryError.HTTP_3XX)
    assert [r.request_line for r in server.requests] == ["POST /hook?x=1 HTTP/1.1"]


async def test_final_status_outside_known_classes_is_a_protocol_error(
    client_tls: ssl.SSLContext,
) -> None:
    h = harness(client_tls)
    async with serve(respond(600)) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (result.status_code, result.error) == (600, DeliveryError.PROTOCOL_ERROR)


# --- what goes over the wire ---------------------------------------------------------------


async def test_request_is_exact_and_minimal(client_tls: ssl.SSLContext) -> None:
    h = harness(client_tls)
    async with serve(respond(204)) as server:
        await h.transport.deliver(url(server), BODY, HEADERS)
    (request,) = server.requests
    assert request.request_line == "POST /hook?x=1 HTTP/1.1"
    assert request.body == BODY
    assert request.header("host") == [f"{HOST}:{server.port}"]
    assert request.header("content-length") == [str(len(BODY))]
    assert request.header("content-type") == ["application/json"]
    assert request.header("x-webhook-id") == [HEADERS["X-Webhook-Id"]]
    assert request.header("accept-encoding") == ["identity"]
    assert request.header("connection") == ["close"]
    for absent in ("cookie", "authorization", "proxy-authorization", "x-api-key"):
        assert request.header(absent) == []


async def test_every_delivery_uses_a_fresh_connection(client_tls: ssl.SSLContext) -> None:
    h = harness(client_tls)
    async with serve(respond(200, "Connection: keep-alive")) as server:
        for _ in range(3):
            assert (await h.transport.deliver(url(server), BODY, HEADERS)).delivered
    assert server.connections == 3
    assert len(h.resolver.calls) == 3


# --- SEC-05: TLS against the hostname while connected to the pinned IP ---------------------


@pytest.mark.case("SEC-05")
async def test_tls_uses_hostname_for_sni_host_and_certificate(
    ca: trustme.CA, client_tls: ssl.SSLContext
) -> None:
    h = harness(client_tls)
    async with serve(respond(200), server_tls(ca, HOST)) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert result.delivered
    assert h.resolver.calls == [HOST]
    assert h.backend.connects == [("127.0.0.1", server.port)]
    assert h.backend.server_hostnames == [HOST]
    assert server.sni == [HOST]
    assert server.peers == ["127.0.0.1"]
    assert server.requests[0].header("host") == [f"{HOST}:{server.port}"]


@pytest.mark.case("SEC-05")
@pytest.mark.parametrize(
    "identities",
    [("127.0.0.1",), ("other.test.example",), ("*.example",), ("test.example",)],
    ids=["pinned-ip-only", "other-host", "wrong-wildcard", "parent-domain"],
)
async def test_certificate_must_match_the_hostname_not_the_ip(
    ca: trustme.CA, client_tls: ssl.SSLContext, identities: tuple[str, ...]
) -> None:
    h = harness(client_tls)
    async with serve(respond(200), server_tls(ca, *identities)) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert result.error is DeliveryError.PROTOCOL_ERROR
    assert result.status_code is None
    assert server.requests == []


@pytest.mark.case("SEC-05")
async def test_certificate_from_unknown_ca_is_rejected(client_tls: ssl.SSLContext) -> None:
    h = harness(client_tls)
    async with serve(respond(200), server_tls(trustme.CA(), HOST)) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert result.error is DeliveryError.PROTOCOL_ERROR
    assert server.requests == []


@pytest.mark.case("SEC-05")
async def test_default_context_does_not_trust_a_private_ca(ca: trustme.CA) -> None:
    transport = WebhookTransport(
        POLICY, resolver=Resolver({HOST: ["127.0.0.1"]}), deadline_seconds=3.0
    )
    async with serve(respond(200), server_tls(ca, HOST)) as server:
        result = await transport.deliver(url(server), BODY, HEADERS)
    assert result.error is DeliveryError.PROTOCOL_ERROR
    assert server.requests == []


@pytest.mark.case("SEC-05")
async def test_plain_http_answer_to_tls_is_a_protocol_error(client_tls: ssl.SSLContext) -> None:
    async def plain(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
    ) -> None:
        writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()

    h = harness(client_tls)
    async with serve(plain) as server:
        result = await h.transport.deliver(f"https://{HOST}:{server.port}/hook", BODY, HEADERS)
    assert (result.status_code, result.error) == (None, DeliveryError.PROTOCOL_ERROR)


@pytest.mark.case("SEC-05")
async def test_proxy_environment_is_ignored(
    ca: trustme.CA, client_tls: ssl.SSLContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    h = harness(client_tls)
    async with serve(respond(200)) as proxy:
        proxy_url = f"http://127.0.0.1:{proxy.port}"
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy"):
            monkeypatch.setenv(name, proxy_url)
        monkeypatch.delenv("NO_PROXY", raising=False)
        monkeypatch.delenv("no_proxy", raising=False)
        async with (
            serve(respond(200)) as plain,
            serve(respond(201), server_tls(ca, HOST)) as tls,
        ):
            first = await h.transport.deliver(url(plain), BODY, HEADERS)
            second = await h.transport.deliver(url(tls), BODY, HEADERS)
    assert (first.status_code, second.status_code) == (200, 201)
    assert proxy.connections == 0
    assert h.backend.connects == [("127.0.0.1", plain.port), ("127.0.0.1", tls.port)]


def _der(tag: int, content: bytes) -> bytes:
    size = len(content)
    if size < 0x80:
        return bytes([tag, size]) + content
    raw = size.to_bytes((size.bit_length() + 7) // 8, "big")
    return bytes([tag, 0x80 | len(raw)]) + raw + content


def _der_oid(dotted: str) -> bytes:
    first, second, *rest = (int(arc) for arc in dotted.split("."))
    body = bytearray([40 * first + second])
    for arc in rest:
        septets = [arc & 0x7F]
        remaining = arc >> 7
        while remaining:
            septets.append(0x80 | (remaining & 0x7F))
            remaining >>= 7
        body.extend(reversed(septets))
    return _der(0x06, bytes(body))


def openssl_subject_hash(cert_pem: bytes) -> str:
    """``X509_NAME_hash``: the file name OpenSSL looks up in a ``SSL_CERT_DIR`` directory.

    SHA-1 over the canonical subject: every value as a lower-cased, whitespace-collapsed
    UTF8String, the RDN sets concatenated without the outer SEQUENCE.
    """
    subject = x509.load_pem_x509_certificate(cert_pem).subject
    canonical = b""
    for rdn in subject.rdns:
        avas = []
        for attribute in rdn:
            value = " ".join(str(attribute.value).split()).lower().encode("utf-8")
            avas.append(_der(0x30, _der_oid(attribute.oid.dotted_string) + _der(0x0C, value)))
        canonical += _der(0x31, b"".join(sorted(avas)))
    digest = hashlib.sha1(canonical, usedforsecurity=False).digest()
    return f"{int.from_bytes(digest[:4], 'little'):08x}"


@pytest.mark.case("SEC-05")
@pytest.mark.parametrize("variable", ["SSL_CERT_FILE", "SSL_CERT_DIR"])
async def test_default_context_ignores_ca_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variable: str
) -> None:
    env_ca = trustme.CA()
    pem = env_ca.cert_pem.bytes()
    if variable == "SSL_CERT_FILE":
        target = tmp_path / "ca.pem"
        target.write_bytes(pem)
    else:
        target = tmp_path / "certs"
        target.mkdir()
        (target / f"{openssl_subject_hash(pem)}.0").write_bytes(pem)
    for name in ("SSL_CERT_FILE", "SSL_CERT_DIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(variable, str(target))
    resolver = Resolver({HOST: ["127.0.0.1"]})
    # Control: a context that does read the environment trusts this CA, so the setup is live.
    control = WebhookTransport(
        POLICY, resolver=resolver, deadline_seconds=3.0, ssl_context=ssl.create_default_context()
    )
    transport = WebhookTransport(POLICY, resolver=resolver, deadline_seconds=3.0)
    async with (
        serve(respond(200), server_tls(env_ca, HOST)) as control_server,
        serve(respond(200), server_tls(env_ca, HOST)) as server,
    ):
        trusted = await control.deliver(url(control_server), BODY, HEADERS)
        result = await transport.deliver(url(server), BODY, HEADERS)
    assert (trusted.status_code, trusted.error) == (200, None)
    assert (result.status_code, result.error) == (None, DeliveryError.PROTOCOL_ERROR)
    assert server.requests == []


# --- SEC-04: the connection goes only to validated addresses -------------------------------


@pytest.mark.case("SEC-04")
async def test_falls_back_to_the_next_validated_address(client_tls: ssl.SSLContext) -> None:
    # The server listens on 127.0.0.1 only, so 127.0.0.2 refuses the connection.
    h = harness(client_tls, ["127.0.0.2", "127.0.0.1"])
    async with serve(respond(200)) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert result.delivered
    assert h.backend.connects == [("127.0.0.2", server.port), ("127.0.0.1", server.port)]
    assert len(h.resolver.calls) == 1


@pytest.mark.case("SEC-04")
async def test_first_reachable_address_wins(client_tls: ssl.SSLContext) -> None:
    h = harness(client_tls, ["127.0.0.1", "127.0.0.2"])
    async with serve(respond(200)) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert result.delivered
    assert h.backend.connects == [("127.0.0.1", server.port)]


@pytest.mark.case("SEC-04")
async def test_mixed_answer_opens_no_connection(client_tls: ssl.SSLContext) -> None:
    h = harness(client_tls, ["127.0.0.1", "10.0.0.7"])
    async with serve(respond(200)) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert result.error is DeliveryError.DESTINATION_FORBIDDEN
    assert h.backend.connects == []
    assert server.connections == 0


@pytest.mark.case("SEC-04")
async def test_rebinding_between_attempts_never_reaches_the_new_address(
    client_tls: ssl.SSLContext,
) -> None:
    answers = iter([["127.0.0.1"], ["127.0.0.1", "169.254.169.254"], ["127.0.0.1"]])

    async def rebinding(host: str, port: int) -> list[str]:
        return next(answers)

    backend = CountingBackend()
    transport = WebhookTransport(
        POLICY,
        resolver=rebinding,
        ssl_context=client_tls,
        network_backend=backend,
        deadline_seconds=3.0,
    )
    async with serve(respond(200)) as server:
        results = [await transport.deliver(url(server), BODY, HEADERS) for _ in range(3)]
    assert [r.error for r in results] == [None, DeliveryError.DESTINATION_FORBIDDEN, None]
    assert backend.connects == [("127.0.0.1", server.port)] * 2
    assert server.connections == 2


# --- WH-10: hanging and resetting servers --------------------------------------------------


@pytest.mark.case("WH-10")
async def test_hanging_server_is_cut_at_the_deadline(client_tls: ssl.SSLContext) -> None:
    h = harness(client_tls, deadline=0.5, connect=0.2)
    async with serve(hang) as server:
        started = time.monotonic()
        result = await h.transport.deliver(url(server), BODY, HEADERS)
        elapsed = time.monotonic() - started
    assert (result.status_code, result.error) == (None, DeliveryError.TIMEOUT)
    assert 0.5 <= elapsed < 1.0
    assert 0.5 <= result.duration_seconds < 1.0
    assert server.connections == 1
    assert len(server.requests) == 1


@pytest.mark.case("WH-10")
async def test_hanging_tls_handshake_is_cut_at_the_connect_timeout(
    client_tls: ssl.SSLContext,
) -> None:
    async def silent(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
    ) -> None:
        await asyncio.Event().wait()

    h = harness(client_tls, deadline=2.0, connect=0.3)
    async with serve(silent) as server:
        started = time.monotonic()
        result = await h.transport.deliver(f"https://{HOST}:{server.port}/", BODY, HEADERS)
        elapsed = time.monotonic() - started
    assert result.error is DeliveryError.TIMEOUT
    assert 0.3 <= elapsed < 1.0


@pytest.mark.case("WH-10")
async def test_deadline_during_tls_handshake_closes_the_socket(client_tls: ssl.SSLContext) -> None:
    async def silent(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
    ) -> None:
        await asyncio.Event().wait()

    # Deadline and connect budget expire together; whichever wins, the socket is closed
    # (an unclosed one fails the run through the ResourceWarning filter).
    h = harness(client_tls, deadline=0.3, connect=0.3)
    async with serve(silent) as server:
        result = await h.transport.deliver(f"https://{HOST}:{server.port}/", BODY, HEADERS)
    assert result.error is DeliveryError.TIMEOUT
    assert h.backend.server_hostnames == [HOST]


@pytest.mark.case("WH-10")
async def test_hang_after_success_status_keeps_the_answer(client_tls: ssl.SSLContext) -> None:
    async def partial(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
    ) -> None:
        await server.read_request(reader)
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\npartial")
        await writer.drain()
        await asyncio.Event().wait()

    h = harness(client_tls, deadline=0.4, connect=0.2)
    async with serve(partial) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (result.status_code, result.error) == (200, None)
    assert 0.4 <= result.duration_seconds < 1.0


@pytest.mark.case("WH-10")
async def test_reset_before_response_is_a_network_error(client_tls: ssl.SSLContext) -> None:
    h = harness(client_tls)
    async with serve(reset_after(b"")) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (result.status_code, result.error) == (None, DeliveryError.NETWORK_ERROR)
    assert server.connections == 1


@pytest.mark.case("WH-10")
async def test_reset_inside_status_line_is_a_network_error(client_tls: ssl.SSLContext) -> None:
    h = harness(client_tls)
    async with serve(reset_after(b"HTTP/1.1 20")) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (result.status_code, result.error) == (None, DeliveryError.NETWORK_ERROR)


@pytest.mark.case("WH-10")
@pytest.mark.parametrize(
    ("status", "error"), [(200, None), (503, DeliveryError.HTTP_5XX), (404, DeliveryError.HTTP_4XX)]
)
async def test_reset_mid_body_keeps_the_status(
    client_tls: ssl.SSLContext, status: int, error: DeliveryError | None
) -> None:
    head = f"HTTP/1.1 {status} X\r\nContent-Length: 100000\r\n\r\nsome".encode("ascii")
    h = harness(client_tls)
    async with serve(reset_after(head)) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (result.status_code, result.error) == (status, error)
    assert server.connections == 1


@pytest.mark.case("WH-10")
async def test_close_without_response_is_a_protocol_error(client_tls: ssl.SSLContext) -> None:
    async def close(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
    ) -> None:
        await server.read_request(reader)

    h = harness(client_tls)
    async with serve(close) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (result.status_code, result.error) == (None, DeliveryError.PROTOCOL_ERROR)


@pytest.mark.parametrize(
    "garbage",
    [b"NOT HTTP\r\n\r\n", b"HTTP/1.1 abc OK\r\n\r\n", b"HTTP/1.1 200 OK\r\nbad header\r\n\r\n"],
)
async def test_malformed_response_is_a_protocol_error(
    client_tls: ssl.SSLContext, garbage: bytes
) -> None:
    async def malformed(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
    ) -> None:
        await server.read_request(reader)
        writer.write(garbage)
        await writer.drain()

    h = harness(client_tls)
    async with serve(malformed) as server:
        result = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (result.status_code, result.error) == (None, DeliveryError.PROTOCOL_ERROR)


async def test_connection_refused_is_a_network_error(client_tls: ssl.SSLContext) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    h = harness(client_tls)
    result = await h.transport.deliver(f"http://{HOST}:{port}/hook", BODY, HEADERS)
    assert (result.status_code, result.error) == (None, DeliveryError.NETWORK_ERROR)
    assert h.backend.connects == [("127.0.0.1", port)]


# --- WH-11: large body with cookies --------------------------------------------------------


def endless_body_with_cookies() -> Handler:
    async def handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, server: LocalServer
    ) -> None:
        await server.read_request(reader)
        if server.connections > 1:
            writer.write(b"HTTP/1.1 204 No Content\r\n\r\n")
            await writer.drain()
            return
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Set-Cookie: session=stolen; Path=/\r\n"
            b"Set-Cookie: tracker=1; Domain=hooks.test.example; Path=/; Max-Age=3600\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n"
        )
        chunk = b"x" * 65536
        framed = f"{len(chunk):x}\r\n".encode("ascii") + chunk + b"\r\n"
        # Never ends on its own: a client that buffers the body would hit the deadline.
        while server.bytes_written < 1 << 30:
            writer.write(framed)
            await writer.drain()
            server.bytes_written += len(chunk)

    return handler


@pytest.mark.case("WH-11")
async def test_large_body_is_not_buffered_and_cookies_are_not_kept(
    client_tls: ssl.SSLContext,
) -> None:
    h = harness(client_tls, deadline=3.0)
    async with serve(endless_body_with_cookies()) as server:
        started = time.monotonic()
        first = await h.transport.deliver(url(server), BODY, HEADERS)
        elapsed = time.monotonic() - started
        second = await h.transport.deliver(url(server), BODY, HEADERS)
    assert (first.status_code, first.error) == (200, None)
    assert elapsed < 1.0
    # A prefix of the body is read and discarded: one read chunk past the limit at most.
    assert h.backend.bytes_read < RESPONSE_READ_LIMIT + 2 * 65536
    assert (second.status_code, second.error) == (204, None)
    assert [r.header("cookie") for r in server.requests] == [[], []]


@pytest.mark.case("WH-11")
async def test_cookie_is_not_echoed_after_redirect_or_error(client_tls: ssl.SSLContext) -> None:
    h = harness(client_tls)
    async with serve(respond(302, "Set-Cookie: a=1; Path=/", "Location: /x")) as server:
        await h.transport.deliver(url(server), BODY, HEADERS)
        server.handler = respond(500, "Set-Cookie: b=2")
        await h.transport.deliver(url(server), BODY, HEADERS)
        server.handler = respond(200)
        await h.transport.deliver(url(server), BODY, HEADERS)
    assert [r.header("cookie") for r in server.requests] == [[], [], []]
