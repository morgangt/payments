"""``python -m payments.api``: the real process, uvicorn and the database (spec §3.5, §7.3)."""

from __future__ import annotations

import asyncio
import json
import signal
import sys
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from tests.integration import pg
from tests.integration.support import (
    API_KEY,
    AUTH,
    free_port,
    new_key,
    post,
    stop_process,
    wait_live,
)

pytestmark = pytest.mark.integration

STOP_DEADLINE_SECONDS = 15.0


@pytest.fixture
async def api_process(pg_server: pg.PgServer) -> AsyncIterator[tuple[str, Any]]:
    port = free_port(pg.HOST)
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
        await wait_live(f"http://{pg.HOST}:{port}", process)
        yield f"http://{pg.HOST}:{port}", process
    finally:
        await stop_process(process, STOP_DEADLINE_SECONDS)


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
    out, err = await asyncio.wait_for(process.communicate(), STOP_DEADLINE_SECONDS)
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
