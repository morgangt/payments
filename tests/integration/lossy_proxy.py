"""A TCP proxy that loses HTTP responses on their way back to the client (test plan FLT-01).

The request is forwarded to the server byte for byte. The server writes its response only
after T1 has committed, so the first response bytes are the proof that the payment exists;
at that moment the proxy resets the client connection (``SO_LINGER`` 0, a TCP RST),
optionally after relaying a cut prefix of the response. The server side stays open and the
full response is read and kept for the test: the server never notices the loss, exactly
like a response dropped by the network or a load balancer after the commit.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import struct
from dataclasses import dataclass
from types import TracebackType
from typing import Final, Self

HOST: Final = "127.0.0.1"
_HEAD_END: Final = b"\r\n\r\n"
_CHUNK: Final = 65536


@dataclass(frozen=True, slots=True)
class LostResponse:
    """What the server answered and the client never received."""

    head: bytes
    body: bytes

    @property
    def status(self) -> int:
        return int(self.head.split(b" ", 2)[1])

    def header(self, name: str) -> str | None:
        wanted = name.lower().encode("ascii")
        for line in self.head.split(b"\r\n")[1:]:
            key, _, value = line.partition(b":")
            if key.strip().lower() == wanted:
                return value.strip().decode("latin-1")
        return None


def _content_length(head: bytes) -> int:
    response = LostResponse(head, b"")
    value = response.header("content-length")
    assert value is not None, "the proxy reads only responses with Content-Length"
    return int(value)


def _reset(writer: asyncio.StreamWriter) -> None:
    """Close the client connection with a RST: no FIN, buffered data is discarded."""
    sock = writer.get_extra_info("socket")
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    writer.transport.abort()


class LossyProxy:
    """``async with LossyProxy(port, relay=n) as proxy``: every response through it is lost.

    ``relay`` bytes of the response head reach the client before the reset (0: none).
    Lost responses arrive in :attr:`lost`; a failure inside the proxy in :attr:`errors`.
    :meth:`next_lost` waits for whichever comes first.
    """

    def __init__(self, upstream_port: int, *, relay: int = 0) -> None:
        self._upstream_port = upstream_port
        self._relay = relay
        self._server: asyncio.Server | None = None
        self.lost: asyncio.Queue[LostResponse] = asyncio.Queue()
        self.errors: list[BaseException] = []
        self._changed = asyncio.Event()

    @property
    def url(self) -> str:
        assert self._server is not None
        port: int = self._server.sockets[0].getsockname()[1]
        return f"http://{HOST}:{port}"

    async def next_lost(self) -> LostResponse:
        """The next lost response; a failure inside the proxy is raised as soon as it happens.

        A failed proxy never delivers a response: the caller's timeout would only delay the
        real cause, so :attr:`errors` is checked before and after every wait.
        """
        while True:
            if self.errors:
                raise AssertionError(f"the proxy failed: {self.errors!r}") from self.errors[0]
            if not self.lost.empty():
                return self.lost.get_nowait()
            self._changed.clear()
            await self._changed.wait()

    async def __aenter__(self) -> Self:
        self._server = await asyncio.start_server(self._handle, HOST, 0)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        assert self._server is not None
        self._server.close()
        await self._server.wait_closed()

    async def _handle(self, client: asyncio.StreamReader, to_client: asyncio.StreamWriter) -> None:
        try:
            await self._lose_one(client, to_client)
        except Exception as exc:  # recorded for the test: a callback has nobody to raise to
            self.errors.append(exc)
            self._changed.set()
            to_client.transport.abort()

    async def _lose_one(
        self, client: asyncio.StreamReader, to_client: asyncio.StreamWriter
    ) -> None:
        server, to_server = await asyncio.open_connection(HOST, self._upstream_port)
        forward = asyncio.create_task(_pump(client, to_server))
        try:
            head = await server.readuntil(_HEAD_END)
            if self._relay:
                to_client.write(head[: self._relay])
                await to_client.drain()
            _reset(to_client)
            body = await server.readexactly(_content_length(head))
            await self.lost.put(LostResponse(head, body))
            self._changed.set()
        finally:
            forward.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await forward
            to_server.close()
            with contextlib.suppress(OSError):
                await to_server.wait_closed()


async def _pump(source: asyncio.StreamReader, sink: asyncio.StreamWriter) -> None:
    with contextlib.suppress(OSError):
        while data := await source.read(_CHUNK):
            sink.write(data)
            await sink.drain()
