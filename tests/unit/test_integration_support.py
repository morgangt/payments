"""Process and proxy helpers of the integration suite, without a database.

``stop_process`` must never leave a hung API process behind, ``wait_live`` must report why a
process did not start, and :class:`LossyProxy` must report its own failure at once instead of
letting FLT-01 wait out its deadline for a response that cannot come.
"""

from __future__ import annotations

import asyncio
import signal
import socket
import sys
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import IO

import httpx
import pytest

from tests.integration.lossy_proxy import LossyProxy
from tests.integration.support import LOOPBACK, free_port, stop_process, wait_live

pytestmark = pytest.mark.unit

# A child that ignores SIGTERM, as a hung shutdown would; it says when the handler is set.
STUBBORN = (
    "import signal, time\n"
    "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
    "print('ready', flush=True)\n"
    "time.sleep(60)\n"
)
ANSWER = b"HTTP/1.1 202 Accepted\r\nContent-Length: 2\r\nX-Probe: yes\r\n\r\n{}"


async def _python(code: str, stdout: int | IO[bytes] | None = None) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(sys.executable, "-c", code, stdout=stdout)


@asynccontextmanager
async def _http_server(answer: bytes) -> AsyncIterator[int]:
    """Answers every request on the connection with ``answer``; yields the port."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        writer.write(answer)
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle, LOOPBACK, 0)
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        await server.wait_closed()


async def test_stop_process_kills_and_reaps_a_process_that_ignores_sigterm() -> None:
    process = await _python(STUBBORN, stdout=asyncio.subprocess.PIPE)
    assert process.stdout is not None
    assert await process.stdout.readline() == b"ready\n"

    with pytest.raises(AssertionError, match=r"still running 0\.2 s after SIGTERM"):
        await stop_process(process, 0.2)

    assert process.returncode == -signal.SIGKILL


async def test_stop_process_lets_a_process_exit_on_sigterm() -> None:
    process = await _python("import time; time.sleep(60)")

    await stop_process(process, 10)

    assert process.returncode == -signal.SIGTERM


async def test_stop_process_accepts_a_process_that_already_exited() -> None:
    process = await _python("pass")
    assert await process.wait() == 0

    await stop_process(process, 1)

    assert process.returncode == 0


def test_free_port_is_free_to_bind() -> None:
    port = free_port()
    with socket.socket() as sock:
        sock.bind((LOOPBACK, port))
    assert 0 < port < 65536


async def test_wait_live_reports_the_log_of_a_process_that_exited(tmp_path: Path) -> None:
    log = tmp_path / "api.log"
    with log.open("wb") as out:
        process = await _python("print('settings rejected'); raise SystemExit(2)", stdout=out)
    assert await process.wait() == 2

    with pytest.raises(AssertionError, match="settings rejected"):
        await wait_live(f"http://{LOOPBACK}:{free_port()}", process, log)


async def test_wait_live_returns_once_the_api_answers() -> None:
    process = await _python("import time; time.sleep(60)")
    try:
        async with _http_server(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n") as port:
            await wait_live(f"http://{LOOPBACK}:{port}", process)
    finally:
        await stop_process(process, 10)


async def test_proxy_keeps_the_answer_the_client_never_gets() -> None:
    async with (
        _http_server(ANSWER) as upstream,
        LossyProxy(upstream) as proxy,
        httpx.AsyncClient(base_url=proxy.url) as client,
    ):
        with pytest.raises((httpx.RemoteProtocolError, httpx.ReadError)):
            await client.post("/api/v1/payments", content=b"{}")
        async with asyncio.timeout(5):
            lost = await proxy.next_lost()

    assert (lost.status, lost.header("x-probe"), lost.body) == (202, "yes", b"{}")
    assert proxy.errors == []


async def test_proxy_failure_is_raised_at_once_not_after_the_deadline() -> None:
    """Nothing listens upstream: the proxy fails, and ``next_lost`` says so immediately."""
    async with (
        LossyProxy(free_port()) as proxy,
        httpx.AsyncClient(base_url=proxy.url) as client,
    ):
        with pytest.raises((httpx.RemoteProtocolError, httpx.ReadError)):
            await client.post("/api/v1/payments", content=b"{}")
        started = time.monotonic()
        with pytest.raises(AssertionError, match="the proxy failed") as caught:
            async with asyncio.timeout(10):
                await proxy.next_lost()

    assert time.monotonic() - started < 1
    assert isinstance(caught.value.__cause__, ConnectionRefusedError)
    assert proxy.lost.empty()
