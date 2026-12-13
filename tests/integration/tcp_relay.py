"""A byte-for-byte TCP relay that fails like a broker or a network does, without Docker.

The client connects to :attr:`TcpRelay.port` on loopback instead of the server. :meth:`down`
is an outage as a client sees a stopped broker: open connections end with a reset and new ones
are refused, because nothing listens on the port any more; :meth:`up` listens on the same port
again, so a reconnecting client finds the server back. :meth:`hold` keeps everything the client
sends inside the relay (the connection stays open, nothing reaches the server, so nothing is
confirmed) until :meth:`release` forwards it in order: what a blocked publishing connection
looks like to the client.

The server itself never stops, so these scenarios run inside ``qa`` (spec §8.3); the variants
that stop or alarm the real broker carry the ``docker_host`` marker.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import struct
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from types import TracebackType
from typing import Final, Self

from tests.integration.services import LOOPBACK

_CHUNK: Final = 65536


@dataclass(eq=False)
class _Link:
    client: asyncio.StreamWriter
    upstream: asyncio.StreamWriter
    held: list[bytes] = field(default_factory=list)

    def reset(self) -> None:
        for writer in (self.client, self.upstream):
            sock = writer.get_extra_info("socket")
            if sock is not None:
                with contextlib.suppress(OSError):
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            writer.transport.abort()


class TcpRelay:
    """``async with TcpRelay(host, port) as relay``: clients use ``relay.host``/``relay.port``."""

    host: Final = LOOPBACK

    def __init__(self, target_host: str, target_port: int) -> None:
        self._target = (target_host, target_port)
        self._server: asyncio.Server | None = None
        self._links: set[_Link] = set()
        self._tasks: set[asyncio.Task[None]] = set()
        self._holding = False
        self.port = 0

    async def __aenter__(self) -> Self:
        await self.up()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.down()
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def up(self) -> None:
        """Listen (again, on the same port once it has one)."""
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._accept, self.host, self.port, reuse_address=True
        )
        self.port = self._server.sockets[0].getsockname()[1]

    async def down(self) -> None:
        """Reset every open link and stop listening: new connections are refused."""
        server, self._server = self._server, None
        if server is not None:
            server.close()
        for link in list(self._links):
            link.reset()
        self._links.clear()
        if server is not None:
            await server.wait_closed()

    @contextlib.asynccontextmanager
    async def outage(self) -> AsyncIterator[None]:
        """:meth:`down` for the block, :meth:`up` after it."""
        await self.down()
        try:
            yield
        finally:
            await self.up()

    @contextlib.asynccontextmanager
    async def holding(self) -> AsyncIterator[None]:
        """:meth:`hold` for the block, :meth:`release` after it."""
        self.hold()
        try:
            yield
        finally:
            await self.release()

    def hold(self) -> None:
        """From now on keep what clients send inside the relay."""
        self._holding = True

    async def release(self) -> None:
        """Forward what was held, in order, and relay as usual again."""
        self._holding = False
        links = list(self._links)
        # Every held chunk is written before the first await: nothing newer can overtake it.
        for link in links:
            held, link.held = link.held, []
            for chunk in held:
                link.upstream.write(chunk)
        for link in links:
            with contextlib.suppress(OSError):
                await link.upstream.drain()

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            up_reader, up_writer = await asyncio.open_connection(*self._target)
        except OSError:
            writer.transport.abort()
            return
        link = _Link(writer, up_writer)
        self._links.add(link)
        for coro in (self._to_server(reader, link), self._to_client(up_reader, link)):
            task = asyncio.create_task(coro)
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _to_server(self, reader: asyncio.StreamReader, link: _Link) -> None:
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            while chunk := await reader.read(_CHUNK):
                if self._holding:
                    link.held.append(chunk)
                    continue
                link.upstream.write(chunk)
                await link.upstream.drain()
        self._end(link)

    async def _to_client(self, reader: asyncio.StreamReader, link: _Link) -> None:
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            while chunk := await reader.read(_CHUNK):
                link.client.write(chunk)
                await link.client.drain()
        self._end(link)

    def _end(self, link: _Link) -> None:
        if link in self._links:
            self._links.discard(link)
            for writer in (link.client, link.upstream):
                writer.close()
