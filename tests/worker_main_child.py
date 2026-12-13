"""``python -m tests.worker_main_child``: the real worker entry point, webhook-mock reachable.

The compose mock URL ``http://webhook-mock:8080/hooks/payments`` is the only local destination
the URL policy lets through (spec §7.2), and only by that name, which the host cannot resolve.
This child runs :func:`payments.worker.main.main` unchanged except for the webhook sender: the
same :class:`~payments.adapters.http_transport.WebhookTransport` with the policy of the
settings, whose resolver answers ``webhook-mock`` with ``127.0.0.1`` and whose network backend
turns port 8080 into ``IT_WEBHOOK_MOCK_PORT``, where the test runs the real mock. The policy
check itself is not touched.
"""

from __future__ import annotations

import os
from collections.abc import Iterable

import httpcore

from payments.adapters.http_transport import WebhookTransport, system_resolver
from payments.domain.constants import MOCK_WEBHOOK_URL
from payments.settings import WorkerSettings
from payments.worker import main as worker_main

MOCK_HOST = "webhook-mock"
MOCK_PORT = 8080
LOOPBACK = "127.0.0.1"


async def resolver(host: str, port: int) -> list[str]:
    if host == MOCK_HOST:
        return [LOOPBACK]
    return await system_resolver(host, port)


class MockPortBackend(httpcore.AnyIOBackend):
    """Port 8080 on loopback is the mock started by the test, on a free port."""

    def __init__(self, port: int) -> None:
        super().__init__()
        self._port = port

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109 - httpcore backend interface
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        if (host, port) == (LOOPBACK, MOCK_PORT):
            port = self._port
        return await super().connect_tcp(host, port, timeout, local_address, socket_options)


def sender(settings: WorkerSettings) -> WebhookTransport:
    assert f"http://{MOCK_HOST}:{MOCK_PORT}/hooks/payments" == MOCK_WEBHOOK_URL
    return WebhookTransport(
        settings.build_url_policy(),
        resolver=resolver,
        network_backend=MockPortBackend(int(os.environ["IT_WEBHOOK_MOCK_PORT"])),
        deadline_seconds=settings.webhook_deadline_seconds,
        connect_timeout_seconds=settings.webhook_connect_seconds,
    )


if __name__ == "__main__":
    raise SystemExit(worker_main.main(sender=sender))
