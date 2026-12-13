"""Throwaway RabbitMQ for integration tests.

One container per test session on a random loopback port, one fresh vhost per test, so
tests that break the topology on purpose do not affect each other. ``rabbitmqctl`` inside
the container gives the view an operator has: arguments, bindings, unacked counts, consumers.
"""

from __future__ import annotations

import json
import os
import secrets
import socket
import subprocess
import time
from dataclasses import dataclass
from typing import Any, Final

from pydantic import SecretStr

RABBITMQ_IMAGE: Final = os.environ.get("IT_RABBITMQ_IMAGE", "rabbitmq:4.2.9-alpine")
_STARTUP_SECONDS: Final = 120


def _docker(*args: str, env: dict[str, str] | None = None, timeout: float = 60) -> str:
    result = subprocess.run(
        ["docker", *args],
        check=True,
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
    )
    return result.stdout


@dataclass(frozen=True, slots=True)
class RabbitServer:
    container: str
    host: str
    port: int
    user: str
    password: SecretStr

    def ctl(self, *args: str) -> str:
        return _docker("exec", self.container, "rabbitmqctl", "-q", *args)

    def ctl_json(self, *args: str) -> list[dict[str, Any]]:
        rows = json.loads(self.ctl(*args, "--formatter", "json") or "[]")
        assert isinstance(rows, list)
        return rows

    def queues(self, vhost: str) -> dict[str, dict[str, Any]]:
        fields = (
            "name type durable auto_delete exclusive arguments "
            "messages_ready messages_unacknowledged consumers"
        )
        rows = self.ctl_json("list_queues", "-p", vhost, *fields.split())
        for row in rows:
            row["arguments"] = {name: value for name, _type, value in row["arguments"]}
        return {row["name"]: row for row in rows}

    def exchanges(self, vhost: str) -> dict[str, dict[str, Any]]:
        rows = self.ctl_json(
            "list_exchanges", "-p", vhost, "name", "type", "durable", "auto_delete", "arguments"
        )
        return {row["name"]: row for row in rows if row["name"] and "amq." not in row["name"]}

    def bindings(self, vhost: str) -> list[tuple[str, str, str]]:
        rows = self.ctl_json(
            "list_bindings", "-p", vhost, "source_name", "destination_name", "routing_key"
        )
        return sorted(
            (row["source_name"], row["destination_name"], row["routing_key"])
            for row in rows
            if row["source_name"]  # the implicit default-exchange bindings are not ours
        )

    def consumers(self, vhost: str) -> list[dict[str, Any]]:
        return self.ctl_json("list_consumers", "-p", vhost, "queue_name", "active")

    def close_connections(self, vhost: str) -> None:
        self.ctl("close_all_connections", "-p", vhost, "integration test")

    def set_memory_alarm(self, *, on: bool) -> None:
        """Broker-wide resource alarm: publishing connections get blocked."""
        if on:
            self.ctl("set_vm_memory_high_watermark", "absolute", "1")
        else:
            self.ctl("set_vm_memory_high_watermark", "0.4")


def _wait_for_port(host: str, port: int, deadline: float) -> None:
    while True:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def _wait_for_node(container: str, deadline: float) -> None:
    # The CLI must not run before the server has created its Erlang cookie: an early
    # ``rabbitmqctl`` would create one of its own and the node would then refuse to boot.
    while "Server startup complete" not in _docker("logs", container):
        if time.monotonic() > deadline:
            raise TimeoutError("RabbitMQ did not start in time")
        time.sleep(0.5)
    _docker("exec", container, "rabbitmqctl", "-q", "await_startup", timeout=60)


def start_server() -> RabbitServer:
    name = f"payments-it-rabbit-{os.getpid()}-{secrets.token_hex(3)}"
    user = "payments_it"
    password = secrets.token_hex(32)
    # The password reaches the container through the environment of the docker CLI, so it
    # is not visible in the process list.
    env = {**os.environ, "RABBITMQ_DEFAULT_PASS": password}
    _docker(
        "run",
        "-d",
        "--rm",
        "--name",
        name,
        "-e",
        f"RABBITMQ_DEFAULT_USER={user}",
        "-e",
        "RABBITMQ_DEFAULT_PASS",
        "-p",
        "127.0.0.1::5672",
        RABBITMQ_IMAGE,
        env=env,
        timeout=300,
    )
    try:
        deadline = time.monotonic() + _STARTUP_SECONDS
        _wait_for_node(name, deadline)
        mapped = _docker("port", name, "5672/tcp").splitlines()[0]
        host, _, port = mapped.rpartition(":")
        _wait_for_port(host, int(port), deadline)
    except BaseException:
        stop_server(name)
        raise
    return RabbitServer(name, host, int(port), user, SecretStr(password))


def stop_server(container: str) -> None:
    subprocess.run(
        ["docker", "stop", "-t", "5", container], check=False, capture_output=True, timeout=60
    )
