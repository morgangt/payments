"""Network endpoints of a running stack, the same from the ``qa`` container and from the host.

The load sanity scenario (test plan §9.7, OPS-12) runs where §8.3 puts it, in ``qa e2e``
against the running containers, and also host-side in the managed E2E session. Both use this
one implementation, only the addresses and secret sources differ:

* in the ``qa`` container ``E2E_API_URL`` is set (``compose.test.yaml``); the other services are
  reached by their Compose names, the secrets are read from ``/run/secrets``;
* on the host, ``tests.e2e.stack.Stack.target`` fills in the container addresses and reads the
  secrets from the containers that hold them.

Access is read-only wherever the suite only observes: HTTP to the API (with its key) and to the
mock's ``/internal`` routes, SQL as ``payments_test`` with ``SET ROLE payments_worker`` in a
read-only session, queue depths from the RabbitMQ management API as ``payments_test``.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Protocol
from urllib.parse import quote

import asyncpg
import httpx

ENV_API_URL: Final = "E2E_API_URL"
DEFAULT_MOCK_URL: Final = "http://webhook-mock:8080"
DEFAULT_DB_HOST: Final = "postgres"
DEFAULT_DB_PORT: Final = 5432
DEFAULT_AMQP_API_URL: Final = "http://rabbitmq:15672"
DEFAULT_SECRETS_DIR: Final = "/run/secrets"
DB_NAME: Final = "payments"
TEST_USER: Final = "payments_test"  # the test account of compose.test.yaml (DB and broker)
READ_ROLE: Final = "payments_worker"
AMQP_VHOST: Final = "payments"
CONNECT_SECONDS: Final = 5.0
REQUEST_SECONDS: Final = 10.0
_HEX64_RE: Final = re.compile(r"[0-9a-fA-F]{64}")
_MAX_SECRET_BYTES: Final = 1024


class Secret:
    """A secret value that never shows up in a repr, a log line or an assertion message."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        if _HEX64_RE.fullmatch(value) is None:
            raise ValueError("a secret must be 64 hex characters (spec §8.2)")
        self._value = value

    def reveal(self) -> str:
        return self._value

    def __repr__(self) -> str:
        return "Secret('<redacted>')"

    __str__ = __repr__

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Secret) and other._value == self._value

    def __hash__(self) -> int:
        return hash(self._value)


def secret_from_text(text: str) -> Secret:
    """Trailing whitespace is stripped (spec §8.2); the value is checked, never echoed."""
    return Secret(text.rstrip())


def read_secret(path: Path) -> Secret:
    with path.open("rb") as handle:
        raw = handle.read(_MAX_SECRET_BYTES + 1)
    if len(raw) > _MAX_SECRET_BYTES:
        raise ValueError(f"{path} is too large for a secret")
    return secret_from_text(raw.decode("ascii", errors="replace"))


class Endpoints(Protocol):
    """What the scenarios need from a running stack, wherever they run."""

    def api_url(self) -> str: ...

    def mock_url(self) -> str: ...

    def api_key(self) -> Secret: ...

    def sql(self, query: str) -> list[dict[str, Any]]: ...

    def queue_depths(self) -> dict[str, int]: ...


def parse_queues(payload: Any) -> dict[str, int]:
    """``GET /api/queues/<vhost>``: ready plus unacknowledged messages by queue name.

    A queue declared a moment ago may not have statistics yet; it counts as empty.
    """
    if not isinstance(payload, list):
        raise ValueError("the management API did not return a list of queues")
    return {str(queue["name"]): int(queue.get("messages") or 0) for queue in payload}


@dataclass(frozen=True, slots=True)
class Target:
    """Where the stack's services answer, and the credentials of the test account."""

    api: str
    mock: str
    db_host: str
    db_port: int
    amqp_api: str
    key: Secret
    db_password: Secret
    amqp_password: Secret

    @classmethod
    def from_env(cls, env: Mapping[str, str], *, secrets_dir: Path | None = None) -> Target | None:
        """The endpoints of the ``qa`` container, or ``None`` when ``E2E_API_URL`` is unset."""
        api = env.get(ENV_API_URL, "")
        if not api:
            return None
        directory = secrets_dir or Path(env.get("E2E_SECRETS_DIR") or DEFAULT_SECRETS_DIR)
        return cls(
            api=api.rstrip("/"),
            mock=(env.get("E2E_MOCK_URL") or DEFAULT_MOCK_URL).rstrip("/"),
            db_host=env.get("E2E_DB_HOST") or DEFAULT_DB_HOST,
            db_port=int(env.get("E2E_DB_PORT") or DEFAULT_DB_PORT),
            amqp_api=(env.get("E2E_AMQP_API_URL") or DEFAULT_AMQP_API_URL).rstrip("/"),
            key=read_secret(directory / "api_key"),
            db_password=read_secret(directory / "db_test_password"),
            amqp_password=read_secret(directory / "amqp_test_password"),
        )

    # the same names as tests.e2e.stack.Stack, so the client helpers take either

    def api_url(self) -> str:
        return self.api

    def mock_url(self) -> str:
        return self.mock

    def api_key(self) -> Secret:
        return self.key

    # read-only views

    def sql(self, query: str) -> list[dict[str, Any]]:
        """Rows of ``query`` as JSON objects, in a read-only session as the worker role."""
        text = asyncio.run(self._fetch_json(query))
        rows: list[dict[str, Any]] = json.loads(text)
        return rows

    async def _fetch_json(self, query: str) -> str:
        connection = await asyncpg.connect(
            host=self.db_host,
            port=self.db_port,
            user=TEST_USER,
            password=self.db_password.reveal(),
            database=DB_NAME,
            timeout=CONNECT_SECONDS,
            command_timeout=REQUEST_SECONDS,
            server_settings={
                "application_name": "payments-e2e",
                "default_transaction_read_only": "on",
            },
        )
        try:
            await connection.execute(f"SET ROLE {READ_ROLE}")
            text: str = await connection.fetchval(
                f"SELECT coalesce(json_agg(row_to_json(r)), '[]'::json)::text FROM ({query}) r"  # noqa: S608 - queries of this suite
            )
            return text
        finally:
            await connection.close(timeout=CONNECT_SECONDS)

    def scalar(self, query: str) -> Any:
        rows = self.sql(query)
        if len(rows) != 1 or len(rows[0]) != 1:
            raise ValueError(f"expected one value, got {len(rows)} rows")
        return next(iter(rows[0].values()))

    def management(self, path: str, params: Mapping[str, str] | None = None) -> Any:
        """``GET /api/<path>`` of the RabbitMQ management API as the test account (read only)."""
        response = httpx.get(
            f"{self.amqp_api}/api/{path}",
            params=params,
            auth=(TEST_USER, self.amqp_password.reveal()),
            timeout=httpx.Timeout(REQUEST_SECONDS, connect=CONNECT_SECONDS),
            trust_env=False,
            follow_redirects=False,
        )
        response.raise_for_status()
        return response.json()

    def queue_depths(self) -> dict[str, int]:
        """Messages per queue in the application vhost (management statistics, ~5 s old)."""
        path = f"queues/{quote(AMQP_VHOST, safe='')}"
        return parse_queues(self.management(path, {"columns": "name,messages"}))
