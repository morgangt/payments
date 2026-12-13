"""The integration suites reach PostgreSQL and RabbitMQ at the address of their account.

``PAYMENTS_IT_SERVICES`` decides where the services are: a loopback port of a throwaway
container on the host (``docker``), or the test stack's ``postgres`` and ``rabbitmq`` inside the
``qa`` container (``external``). A fixed loopback host next to the server's port works in the
first mode only and fails the second with a refused connection, so the host of a service always
comes from ``server.host`` or a relay's own ``host``. Local listeners of the tests (an API
process, a relay, a closed port) still bind to loopback: they are passed by position or under
other names, which this check leaves alone.
"""

from __future__ import annotations

import ast
from typing import Final

import pytest

from tests.meta.support import dotted, parse, python_files, relative

pytestmark = pytest.mark.unit

SUITES: Final = ("tests/integration", "tests/concurrency", "tests/fault")
# Keyword arguments and mapping keys that name the host of PostgreSQL or RabbitMQ.
HOST_NAMES: Final = frozenset(
    {"host", "db_host", "amqp_host", "DB_HOST", "AMQP_HOST", "PGHOST", "DIAG_DB_HOST"}
)
LOOPBACK_VALUES: Final = frozenset({"127.0.0.1", "localhost", "::1"})
# The suites' own names for the loopback address.
LOOPBACK_NAMES: Final = frozenset(
    {"LOOPBACK", "HOST", "pg.HOST", "services.LOOPBACK", "support.LOOPBACK", "lossy_proxy.HOST"}
)


def _loopback(node: ast.expr) -> bool:
    if isinstance(node, ast.Constant):
        return node.value in LOOPBACK_VALUES
    return dotted(node) in LOOPBACK_NAMES


def fixed_hosts(tree: ast.AST) -> list[tuple[int, str]]:
    """``(line, name)`` of each service host given as a fixed loopback address."""
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            found.extend(
                (keyword.value.lineno, keyword.arg)
                for keyword in node.keywords
                if keyword.arg in HOST_NAMES and _loopback(keyword.value)
            )
        elif isinstance(node, ast.Dict):
            found.extend(
                (key.lineno, key.value)
                for key, value in zip(node.keys, node.values, strict=True)
                if isinstance(key, ast.Constant) and key.value in HOST_NAMES and _loopback(value)
            )
    return sorted(found)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        # The defect this check is for: the server's port with a fixed host.
        (
            'WorkerSettings(db_host="127.0.0.1", db_port=database.server.port)',
            [(1, "db_host")],
        ),
        ('asyncpg.connect(host="localhost", port=server.port)', [(1, "host")]),
        ('env = {"DB_HOST": pg.HOST, "DB_PORT": str(server.port)}', [(1, "DB_HOST")]),
        ("settings.model_copy(update={'amqp_host': LOOPBACK})", [(1, "amqp_host")]),
        # The account's address, a relay's, and local listeners: all fine.
        ("WorkerSettings(db_host=database.server.host, db_port=database.server.port)", []),
        ("pg_settings(database, host=proxy.host, port=proxy.port)", []),
        ("settings.model_copy(update={'amqp_host': relay.host})", []),
        ('env = {"API_HOST": pg.HOST, "MOCK_HOST": "127.0.0.1"}', []),
        ("asyncio.start_server(accept, pg.HOST, 0)", []),
        ("free_port(LOOPBACK)", []),
    ],
)
def test_fixed_host_scanner(source: str, expected: list[tuple[int, str]]) -> None:
    assert fixed_hosts(ast.parse(source)) == expected


def test_suites_take_the_service_host_from_the_account() -> None:
    files = python_files(*SUITES)
    assert files  # the scan reads the real suites
    found = [
        f"{relative(path)}:{line}: {name}"
        for path in files
        for line, name in fixed_hosts(parse(path))
    ]
    assert found == []
