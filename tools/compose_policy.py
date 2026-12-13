"""Isolation policy of the Compose stacks (spec §7.3, §8.1; test plan OPS-03).

Checks a Compose model against the rules of the spec: who may publish ports and where, which
networks are internal, who is attached to which network, which secrets each service sees, the
hardening of every container, restart and stop policies, start order and healthchecks.

The model is either the raw YAML of ``compose.yaml`` / ``compose.test.yaml`` (unit tests) or the
resolved JSON of ``docker compose config --format json`` (``tools/stack_check.sh``); both short
and long syntaxes are understood. Pure standard library, so it runs in any image::

    docker compose -f compose.test.yaml config --format json | python tools/compose_policy.py test

prints one line per violation and exits 1 if there is any.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping, Sequence
from typing import Any, Final, Literal

Stack = Literal["local", "test"]

APP_USER: Final = "10001:10001"
API_PORT_TARGET: Final = 8000
LOOPBACK: Final = "127.0.0.1"
STOP_GRACE: Final = "30s"
TMP: Final = "/tmp"  # noqa: S108 - the tmpfs mount point every container needs
BOOTSTRAP_CAPS: Final = frozenset({"CHOWN", "SETUID", "SETGID"})

LONG_RUNNING: Final = frozenset({"postgres", "rabbitmq", "api", "consumer", "webhook-mock"})
ONE_SHOT: Final = frozenset({"migrate", "qa", "smoke"})
HEALTHCHECKED: Final = LONG_RUNNING
PINNED_IMAGES: Final = frozenset({"postgres", "rabbitmq"})

_DB_ROLES: Final = frozenset({"db_migrator_password", "db_api_password", "db_worker_password"})

# Exactly these secrets per service (spec §7.3: the API has no broker password and no signing
# key, the worker no client API key, the mock nothing but the signing key).
SECRETS: Final[Mapping[Stack, Mapping[str, frozenset[str]]]] = {
    "local": {
        "postgres": _DB_ROLES | {"db_admin_password"},
        "rabbitmq": frozenset({"amqp_password"}),
        "migrate": frozenset({"db_migrator_password"}),
        "api": frozenset({"api_key", "db_api_password"}),
        "consumer": frozenset({"webhook_key", "db_worker_password", "amqp_password"}),
        "webhook-mock": frozenset({"webhook_key"}),
        "smoke": frozenset({"api_key"}),
        "qa": frozenset(),
    },
    "test": {
        "postgres": _DB_ROLES | {"db_admin_password", "db_test_password"},
        "rabbitmq": frozenset({"amqp_password", "amqp_test_password"}),
        "migrate": frozenset({"db_migrator_password"}),
        "api": frozenset({"api_key", "db_api_password"}),
        "consumer": frozenset({"webhook_key", "db_worker_password", "amqp_password"}),
        "webhook-mock": frozenset({"webhook_key"}),
        "smoke": frozenset({"api_key"}),
        "qa": frozenset({"api_key", "webhook_key", "db_test_password", "amqp_test_password"}),
    },
}

NETWORKS: Final[Mapping[Stack, Mapping[str, frozenset[str]]]] = {
    "local": {
        "postgres": frozenset({"data"}),
        "rabbitmq": frozenset({"data"}),
        "migrate": frozenset({"data"}),
        "api": frozenset({"data", "ingress"}),
        "consumer": frozenset({"data", "delivery", "egress"}),
        "webhook-mock": frozenset({"delivery"}),
        "smoke": frozenset({"ingress", "delivery"}),
        "qa": frozenset({"data", "delivery"}),
    },
    "test": {
        "postgres": frozenset({"data"}),
        "rabbitmq": frozenset({"data"}),
        "migrate": frozenset({"data"}),
        "api": frozenset({"data", "ingress"}),
        "consumer": frozenset({"data", "delivery"}),
        "webhook-mock": frozenset({"delivery"}),
        "smoke": frozenset({"ingress", "delivery"}),
        "qa": frozenset({"data", "delivery"}),
    },
}

# service -> {dependency: condition}
DEPENDS_ON: Final[Mapping[str, Mapping[str, str]]] = {
    "migrate": {"postgres": "service_healthy"},
    "api": {"migrate": "service_completed_successfully"},
    "consumer": {
        "migrate": "service_completed_successfully",
        "rabbitmq": "service_healthy",
    },
    "smoke": {"api": "service_healthy", "webhook-mock": "service_healthy"},
}


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    return [value]


def _names(value: Any) -> set[str]:
    """Network or secret references: a list of names, a list of mappings or a mapping."""
    if isinstance(value, Mapping):
        return {str(key) for key in value}
    names: set[str] = set()
    for item in _as_list(value):
        names.add(str(item["source"]) if isinstance(item, Mapping) else str(item))
    return names


def _truthy(value: Any) -> bool:
    """A boolean, or an interpolation whose default is true (raw YAML: ``${X:-true}``)."""
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    return text == "true" or (text.startswith("${") and text.endswith(":-true}"))


def published_ports(service: Mapping[str, Any]) -> list[tuple[str, int]]:
    """``(host_ip, target)`` of every published port; an empty host IP means all interfaces."""
    ports: list[tuple[str, int]] = []
    for entry in _as_list(service.get("ports")):
        if isinstance(entry, Mapping):
            ports.append((str(entry.get("host_ip", "")), int(entry["target"])))
            continue
        # Short syntax: [HOST_IP:][HOST_PORT:]CONTAINER_PORT[/PROTO]; the host port may be an
        # interpolation containing a colon itself (${API_PORT:-8000}).
        text = str(entry).split("/", 1)[0]
        head, _, target = text.rpartition(":")
        host_ip = ""
        if head.count(":") >= 1 and not head.startswith("${"):
            host_ip = head.split(":", 1)[0]
        ports.append((host_ip, int(target)))
    return ports


def _hardening(name: str, service: Mapping[str, Any]) -> list[str]:
    problems: list[str] = []
    if service.get("user") != APP_USER:
        problems.append(f"{name}: must run as {APP_USER}, got {service.get('user')!r}")
    if service.get("read_only") is not True:
        problems.append(f"{name}: root filesystem must be read-only")
    if "ALL" not in _as_list(service.get("cap_drop")):
        problems.append(f"{name}: must drop all capabilities")
    if service.get("cap_add"):
        problems.append(f"{name}: must not add capabilities")
    if "no-new-privileges:true" not in _as_list(service.get("security_opt")):
        problems.append(f"{name}: needs no-new-privileges")
    if service.get("privileged"):
        problems.append(f"{name}: must not be privileged")
    problems.extend(
        f"{name}: must not use the host {key.removesuffix('_mode')}"
        for key in ("network_mode", "pid", "ipc", "userns_mode")
        if service.get(key) == "host"
    )
    for volume in _as_list(service.get("volumes")):
        source = str(volume.get("source", "")) if isinstance(volume, Mapping) else str(volume)
        if "docker.sock" in source:
            problems.append(f"{name}: must not mount the Docker socket")
    if not any(str(item).split(":", 1)[0] == TMP for item in _as_list(service.get("tmpfs"))):
        problems.append(f"{name}: needs a tmpfs on /tmp")
    if service.get("mem_limit") in (None, "", 0, "0"):
        problems.append(f"{name}: needs mem_limit")
    if service.get("pids_limit") in (None, "", 0, -1):
        problems.append(f"{name}: needs pids_limit")
    return problems


def _ports(stack: Stack, services: Mapping[str, Mapping[str, Any]]) -> list[str]:
    problems: list[str] = []
    for name, service in services.items():
        ports = published_ports(service)
        if stack == "local" and name == "api":
            if ports != [(LOOPBACK, API_PORT_TARGET)]:
                problems.append(f"api: must publish only {LOOPBACK}:...:8000, got {ports}")
        elif ports:
            problems.append(f"{name}: must not publish ports, got {ports}")
    return problems


def _networks(
    stack: Stack, services: Mapping[str, Mapping[str, Any]], networks: Mapping[str, Any]
) -> list[str]:
    internal = {"data", "delivery"} | ({"ingress"} if stack == "test" else set())
    problems = [
        f"network {net}: must be internal"
        for net in sorted(internal)
        if not _truthy((networks.get(net) or {}).get("internal"))
    ]
    if stack == "test" and "egress" in networks:
        problems.append("network egress: must not exist in the test stack")
    if stack == "local":
        egress = networks.get("egress")
        if egress is None:
            problems.append("network egress: missing")
        elif not _truthy(egress.get("internal")):
            problems.append("network egress: must be internal (closed) by default")
        if (networks.get("ingress") or {}).get("internal"):
            problems.append("network ingress: an internal network cannot publish the API port")
    expected = NETWORKS[stack]
    for name, service in services.items():
        actual = _names(service.get("networks"))
        if name in expected and actual != expected[name]:
            problems.append(
                f"{name}: networks must be {sorted(expected[name])}, got {sorted(actual)}"
            )
        if name not in expected and "egress" in actual:
            problems.append(f"{name}: only the consumer may use egress")
    return problems


def _secrets(stack: Stack, services: Mapping[str, Mapping[str, Any]]) -> list[str]:
    problems: list[str] = []
    for name, service in services.items():
        actual = _names(service.get("secrets"))
        expected = SECRETS[stack].get(name)
        if expected is None:
            problems.append(f"{name}: unexpected service, no secret policy for it")
        elif actual != expected:
            problems.append(f"{name}: secrets must be {sorted(expected)}, got {sorted(actual)}")
    return problems


def _lifecycle(services: Mapping[str, Mapping[str, Any]]) -> list[str]:
    problems: list[str] = []
    for name, service in services.items():
        restart = service.get("restart")
        if name in LONG_RUNNING:
            if restart != "unless-stopped":
                problems.append(f"{name}: restart must be unless-stopped, got {restart!r}")
            if service.get("stop_grace_period") != STOP_GRACE:
                problems.append(f"{name}: stop_grace_period must be {STOP_GRACE}")
        if name in ONE_SHOT and restart != "no":
            problems.append(f'{name}: one-shot service needs restart "no", got {restart!r}')
        if name in HEALTHCHECKED and not (service.get("healthcheck") or {}).get("test"):
            problems.append(f"{name}: needs a healthcheck")
        if name in PINNED_IMAGES and "@sha256:" not in str(service.get("image", "")):
            problems.append(f"{name}: image must be pinned by digest")
        depends = service.get("depends_on") or {}
        if isinstance(depends, list):
            depends = {item: {"condition": "service_started"} for item in depends}
        conditions = {dep: str((spec or {}).get("condition")) for dep, spec in depends.items()}
        expected = DEPENDS_ON.get(name)
        if expected is not None and conditions != dict(expected):
            problems.append(f"{name}: depends_on must be {dict(expected)}, got {conditions}")
    return problems


def check_stack(model: Mapping[str, Any], stack: Stack) -> list[str]:
    """Violations of the isolation policy in a Compose model of ``compose.yaml`` / ``.test``."""
    services: Mapping[str, Mapping[str, Any]] = model.get("services") or {}
    networks: Mapping[str, Any] = model.get("networks") or {}
    problems: list[str] = []
    for name in sorted(services):
        problems += _hardening(name, services[name])
    problems += _ports(stack, services)
    problems += _networks(stack, services, networks)
    problems += _secrets(stack, services)
    problems += _lifecycle(services)
    return problems


def check_bootstrap(model: Mapping[str, Any]) -> list[str]:
    """Violations in ``compose.bootstrap.yaml``: no network, only the three capabilities."""
    problems: list[str] = []
    services: Mapping[str, Mapping[str, Any]] = model.get("services") or {}
    if set(services) != {"bootstrap", "bootstrap-test"}:
        problems.append(f"bootstrap: unexpected services {sorted(services)}")
    for name, service in sorted(services.items()):
        if service.get("network_mode") != "none":
            problems.append(f"{name}: needs network_mode none")
        if service.get("read_only") is not True:
            problems.append(f"{name}: root filesystem must be read-only")
        if "ALL" not in _as_list(service.get("cap_drop")):
            problems.append(f"{name}: must drop all capabilities")
        if not set(_as_list(service.get("cap_add"))) <= BOOTSTRAP_CAPS:
            problems.append(f"{name}: may add only {sorted(BOOTSTRAP_CAPS)}")
        if "no-new-privileges:true" not in _as_list(service.get("security_opt")):
            problems.append(f"{name}: needs no-new-privileges")
        if service.get("secrets") or service.get("ports"):
            problems.append(f"{name}: must have no secrets and no ports")
    return problems


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 1 or args[0] not in {"local", "test", "bootstrap"}:
        print("usage: compose_policy.py local|test|bootstrap < model.json", file=sys.stderr)
        return 2
    model = json.load(sys.stdin)
    if args[0] == "bootstrap":
        problems = check_bootstrap(model)
    else:
        problems = check_stack(model, "local" if args[0] == "local" else "test")
    for problem in problems:
        print(f"policy: {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
