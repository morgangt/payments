"""``python -m payments.api``: the real process, uvicorn and the database (spec §3.5, §7.3)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import signal
import socket
import sys
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from tests.integration import pg
from tests.integration.support import API_KEY, AUTH, new_key, post

pytestmark = pytest.mark.integration

START_DEADLINE_SECONDS = 20.0


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind((pg.HOST, 0))
        port: int = sock.getsockname()[1]
        return port


async def _wait_live(base_url: str, process: asyncio.subprocess.Process) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + START_DEADLINE_SECONDS
    async with httpx.AsyncClient(base_url=base_url) as c:
        while True:
            assert process.returncode is None, "the API process exited during start"
            with contextlib.suppress(httpx.TransportError):  # not listening yet
                if (await c.get("/health/live", headers=AUTH)).status_code == 200:
                    return
            assert loop.time() < deadline, "the API did not start"
            await asyncio.sleep(0.1)


@pytest.fixture
async def api_process(pg_server: pg.PgServer) -> AsyncIterator[tuple[str, Any]]:
    port = _free_port()
    env = {**pg_server.env(), "API_HOST": pg.HOST, "API_PORT": str(port), "LOG_LEVEL": "INFO"}
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "payments.api",
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        cwd=pg.ROOT,
    )
    try:
        await _wait_live(f"http://{pg.HOST}:{port}", process)
        yield f"http://{pg.HOST}:{port}", process
    finally:
        if process.returncode is None:
            process.send_signal(signal.SIGTERM)
        await asyncio.wait_for(process.wait(), 15)


@pytest.mark.case("API-12")
async def test_process_serves_and_logs_json_only(
    api_process: tuple[str, Any], pg_server: pg.PgServer
) -> None:
    base_url, process = api_process
    async with httpx.AsyncClient(base_url=base_url) as c:
        ready = await c.get("/health/ready", headers=AUTH)
        created = await post(c, key=new_key())
        fetched = await c.get(created.headers["Location"], headers=AUTH)
        denied = await c.get("/health/ready")

    assert ready.status_code == 200
    assert created.status_code == 202
    assert fetched.status_code == 200
    assert denied.status_code == 401
    assert "server" not in created.headers

    process.send_signal(signal.SIGTERM)
    out, err = await asyncio.wait_for(process.communicate(), 15)
    # Uvicorn shuts down gracefully, then re-raises the captured SIGTERM on exit.
    assert process.returncode == -signal.SIGTERM
    # log_config=None: no plain-text uvicorn lines, every line on stdout is a JSON object.
    assert err == b""
    entries = [json.loads(line) for line in out.decode().splitlines()]
    actions = [entry["action"] for entry in entries]
    assert {"api.started", "payment.created", "api.stopped"} <= set(actions)
    assert {entry["service"] for entry in entries} == {"api"}
    for secret in (API_KEY, *pg_server.passwords.values()):
        assert secret not in out.decode()
    assert "1500.00" not in out.decode()
    assert "webhook-mock" not in out.decode()
