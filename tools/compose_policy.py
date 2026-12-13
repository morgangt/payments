"""Isolation policy of the Compose stacks (spec §7.3, §8.1; test plan OPS-03).

Checks a Compose model against the rules of the spec: who may publish ports and where, which
networks are internal, who is attached to which network, which secrets and mounts each service
gets, the hardening of every container, restart and stop policies, start order and
healthchecks. Mounts are an allowlist: the named volumes and read-only binds of ``tools/`` files
listed below, nothing else (no home directory, SSH keys, Docker socket or system paths).

The model is either the raw YAML of the compose files (unit tests) or the resolved JSON of
``docker compose config --format json`` (``tools/stack_check.sh``); both short and long
syntaxes are understood. Resolved bind sources are absolute: pass the project directory so they
can be compared with the allowlist. Pure standard library, so it runs in any image::

    docker compose -f compose.test.yaml config --format json \\
        | python tools/compose_policy.py test "$PWD"

prints one line per violation and exits 1 if there is any.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

Stack = Literal["local", "test"]

APP_USER: Final = "10001:10001"
API_PORT_TARGET: Final = 8000
LOOPBACK: Final = "127.0.0.1"
STOP_GRACE: Final = "30s"
TMP: Final = "/tmp"  # noqa: S108 - the tmpfs mount point every container needs
NO_NEW_PRIVILEGES: Final = "no-new-privileges:true"
BOOTSTRAP_CAPS: Final = frozenset({"CHOWN", "SETUID", "SETGID"})
BOOTSTRAP_DIRS: Final[Mapping[str, str]] = {
    "bootstrap": ".secrets",
    "bootstrap-test": ".secrets-test",
}
PUBLISHER: Final = "api-proxy"
SECRETS_DIRS: Final[Mapping[str, str]] = {"local": ".secrets", "test": ".secrets-test"}

LONG_RUNNING: Final = frozenset(
    {"postgres", "rabbitmq", "api", "api-proxy", "consumer", "webhook-mock"}
)
ONE_SHOT: Final = frozenset({"migrate", "qa", "smoke"})
HEALTHCHECKED: Final = LONG_RUNNING
PINNED_IMAGES: Final = frozenset({"postgres", "rabbitmq", "api-proxy"})
INTERNAL_NETWORKS: Final = ("data", "delivery", "ingress")

_DB_ROLES: Final = frozenset({"db_migrator_password", "db_api_password", "db_worker_password"})
_COMMON_SECRETS: Final[Mapping[str, frozenset[str]]] = {
    "rabbitmq": frozenset({"amqp_password"}),
    "migrate": frozenset({"db_migrator_password"}),
    "api": frozenset({"api_key", "db_api_password"}),
    "consumer": frozenset({"webhook_key", "db_worker_password", "amqp_password"}),
    "webhook-mock": frozenset({"webhook_key"}),
    "smoke": frozenset({"api_key"}),
}

# Exactly these secrets per service (spec §7.3: the API has no broker password and no signing
# key, the worker no client API key, the mock nothing but the signing key).
SECRETS: Final[Mapping[Stack, Mapping[str, frozenset[str]]]] = {
    "local": {
        **_COMMON_SECRETS,
        "postgres": _DB_ROLES | {"db_admin_password"},
        "api-proxy": frozenset(),
        "qa": frozenset(),
    },
    "test": {
        **_COMMON_SECRETS,
        "postgres": _DB_ROLES | {"db_admin_password", "db_test_password"},
        "rabbitmq": frozenset({"amqp_password", "amqp_test_password"}),
        "qa": frozenset({"api_key", "webhook_key", "db_test_password", "amqp_test_password"}),
    },
}

_COMMON_NETWORKS: Final[Mapping[str, frozenset[str]]] = {
    "postgres": frozenset({"data"}),
    "rabbitmq": frozenset({"data"}),
    "migrate": frozenset({"data"}),
    "api": frozenset({"data", "ingress"}),
    "webhook-mock": frozenset({"delivery"}),
    "smoke": frozenset({"ingress", "delivery"}),
    "qa": frozenset({"data", "delivery"}),
}
NETWORKS: Final[Mapping[Stack, Mapping[str, frozenset[str]]]] = {
    "local": {
        **_COMMON_NETWORKS,
        "consumer": frozenset({"data", "delivery", "egress"}),
        PUBLISHER: frozenset({"ingress", "edge"}),
    },
    "test": {**_COMMON_NETWORKS, "consumer": frozenset({"data", "delivery"})},
}

# Named volumes per service.
VOLUMES: Final[Mapping[str, frozenset[str]]] = {
    "postgres": frozenset({"pgdata"}),
    "rabbitmq": frozenset({"rabbitmq-data"}),
    "webhook-mock": frozenset({"mock-data"}),
}

_POSTGRES_BINDS: Final[Mapping[str, bool]] = {
    "tools/init-db.sh": False,
    "tools/init-db.sql": False,
    "tools/pg_hba.conf": False,
}
_RABBIT_BINDS: Final[Mapping[str, bool]] = {
    "tools/rabbitmq-entrypoint.sh": False,
    "tools/rabbitmq.conf": False,
}
# Bind mounts per service: project-relative source -> may be writable.
BINDS: Final[Mapping[Stack, Mapping[str, Mapping[str, bool]]]] = {
    "local": {
        "postgres": _POSTGRES_BINDS,
        "rabbitmq": {**_RABBIT_BINDS, "tools/rabbitmq-definitions.json": False},
        PUBLISHER: {"tools/nginx-api-proxy.conf": False},
        "qa": {"artifacts": True},
    },
    "test": {
        "postgres": _POSTGRES_BINDS,
        "rabbitmq": {**_RABBIT_BINDS, "tools/rabbitmq-definitions-test.json": False},
        "qa": {"artifacts": True},
    },
}

# service -> {dependency: condition}
DEPENDS_ON: Final[Mapping[str, Mapping[str, str]]] = {
    "migrate": {"postgres": "service_healthy"},
    "api": {"migrate": "service_completed_successfully"},
    PUBLISHER: {"api": "service_healthy"},
    "consumer": {
        "migrate": "service_completed_successfully",
        "rabbitmq": "service_healthy",
    },
    "smoke": {"api": "service_healthy", "webhook-mock": "service_healthy"},
}

# Keys that share a host or kernel resource or widen the container; none may be set at all.
_FORBIDDEN_KEYS: Final = (
    "privileged",
    "devices",
    "device_cgroup_rules",
    "group_add",
    "pid",
    "ipc",
    "uts",
    "cgroup",
    "cgroup_parent",
    "userns_mode",
    "volumes_from",
    "runtime",
    "configs",
    "env_file",
    "sysctls",
    "external_links",
)
# Build options that reach the host or its credentials while building.
_FORBIDDEN_BUILD_KEYS: Final = ("ssh", "network", "secrets", "entitlements")


@dataclass(frozen=True, slots=True)
class Mount:
    kind: str  # bind | volume | tmpfs | anonymous | other
    source: str
    read_only: bool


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


def _set(value: Any) -> bool:
    """A key counts as set unless it is absent, null, false or empty."""
    return value not in (None, False, "", [], {})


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


def mounts(service: Mapping[str, Any]) -> list[Mount]:
    """The ``volumes`` entries of a service, short or long syntax."""
    result: list[Mount] = []
    for entry in _as_list(service.get("volumes")):
        if isinstance(entry, Mapping):
            kind = str(entry.get("type", "volume"))
            source = str(entry.get("source") or "")
            if kind == "volume" and not source:
                kind = "anonymous"
            elif kind not in {"bind", "volume", "tmpfs"}:
                kind = "other"
            result.append(Mount(kind, source, bool(entry.get("read_only"))))
            continue
        parts = str(entry).split(":")
        if len(parts) == 1:
            result.append(Mount("anonymous", "", False))
            continue
        source, mode = parts[0], parts[2] if len(parts) > 2 else ""
        kind = "bind" if source.startswith((".", "/", "~", "$")) or not source else "volume"
        result.append(Mount(kind, source, "ro" in mode.split(",")))
    return result


def _relative(source: str, root: str | None) -> str | None:
    """Project-relative path of a bind source, or ``None`` when it is outside the project."""
    if source.startswith("./"):
        relative = source[2:]
    elif root and source.startswith(root.rstrip("/") + "/"):
        relative = source[len(root.rstrip("/")) + 1 :]
    else:
        return None
    parts = relative.split("/")
    if not relative or ".." in parts or "" in parts:
        return None
    return relative


def _healthcheck_ok(service: Mapping[str, Any]) -> bool:
    healthcheck = service.get("healthcheck") or {}
    if healthcheck.get("disable"):
        return False
    test = _as_list(healthcheck.get("test"))
    return bool(test) and bool(str(test[0]).strip()) and str(test[0]).strip().upper() != "NONE"


def _isolation(name: str, service: Mapping[str, Any]) -> list[str]:
    """Rules for every container, the one-shot bootstrap included."""
    problems = [f"{name}: must not set {key}" for key in _FORBIDDEN_KEYS if _set(service.get(key))]
    options = set(map(str, _as_list(service.get("security_opt"))))
    if NO_NEW_PRIVILEGES not in options:
        problems.append(f"{name}: needs no-new-privileges")
    if options - {NO_NEW_PRIVILEGES}:
        problems.append(f"{name}: security_opt beyond no-new-privileges: {sorted(options)}")
    if service.get("read_only") is not True:
        problems.append(f"{name}: root filesystem must be read-only")
    if "ALL" not in _as_list(service.get("cap_drop")):
        problems.append(f"{name}: must drop all capabilities")
    if service.get("mem_limit") in (None, "", 0, "0"):
        problems.append(f"{name}: needs mem_limit")
    if service.get("pids_limit") in (None, "", 0, -1):
        problems.append(f"{name}: needs pids_limit")
    if any("docker.sock" in mount.source for mount in mounts(service)):
        problems.append(f"{name}: must not mount the Docker socket")
    build = service.get("build")
    if isinstance(build, Mapping):
        problems.extend(
            f"{name}: build must not set {key}"
            for key in _FORBIDDEN_BUILD_KEYS
            if _set(build.get(key))
        )
    return problems


def _resource_name(kind: str, key: str, spec: Mapping[str, Any], project: str | None) -> list[str]:
    """A declared network, volume or secret keeps the project-scoped name Compose gives it.

    In raw YAML ``name`` must be absent; in a resolved model (``project`` known) it must be
    ``<project>_<key>``: anything else points at a resource outside the project.
    """
    name = spec.get("name")
    expected = None if project is None else f"{project}_{key}"
    if name != expected:
        return [f"{kind} {key}: name must be {expected or 'unset'}, got {name!r}"]
    return []


def _declared(model: Mapping[str, Any], kind: str) -> list[tuple[str, Mapping[str, Any]]]:
    return [(str(key), spec or {}) for key, spec in sorted((model.get(kind) or {}).items())]


def _top_level(model: Mapping[str, Any], root: str | None, secrets_dir: str | None) -> list[str]:
    """Top-level networks, volumes, secrets and configs: plain, project-scoped, local."""
    project = str(model.get("name")) if root is not None else None
    problems: list[str] = []
    if _set(model.get("configs")):
        problems.append("configs: not allowed (secrets come only from the secrets directory)")
    for key, spec in _declared(model, "networks"):
        problems += _resource_name("network", key, spec, project)
        if _set(spec.get("external")) or _set(spec.get("driver_opts")):
            problems.append(f"network {key}: external networks and driver_opts are not allowed")
        if spec.get("driver", "bridge") != "bridge":
            problems.append(f"network {key}: driver must be bridge, got {spec.get('driver')!r}")
    for key, spec in _declared(model, "volumes"):
        problems += _resource_name("volume", key, spec, project)
        # A named volume with driver options can be a bind of any host path in disguise.
        if (
            _set(spec.get("driver_opts"))
            or spec.get("driver", "local") != "local"
            or _set(spec.get("external"))
        ):
            problems.append(f"volume {key}: only plain local volumes are allowed")
    for key, spec in _declared(model, "secrets"):
        problems += _resource_name("secret", key, spec, project)
        source = str(spec.get("file") or "")
        if secrets_dir is None or set(spec) - {"file", "name"}:
            problems.append(f"secret {key}: only a file from the secrets directory is allowed")
        elif _relative(source, root) != f"{secrets_dir}/{key}":
            problems.append(f"secret {key}: file must be ./{secrets_dir}/{key}, got {source!r}")
    return problems


def _hardening(name: str, service: Mapping[str, Any]) -> list[str]:
    problems = _isolation(name, service)
    if service.get("user") != APP_USER:
        problems.append(f"{name}: must run as {APP_USER}, got {service.get('user')!r}")
    if service.get("cap_add"):
        problems.append(f"{name}: must not add capabilities")
    if "network_mode" in service:
        problems.append(f"{name}: must not set network_mode")
    if not any(str(item).split(":", 1)[0] == TMP for item in _as_list(service.get("tmpfs"))):
        problems.append(f"{name}: needs a tmpfs on /tmp")
    return problems


def _mounts(
    stack: Stack, name: str, service: Mapping[str, Any], declared: set[str], root: str | None
) -> list[str]:
    problems: list[str] = []
    allowed_binds = BINDS[stack].get(name, {})
    allowed_volumes = VOLUMES.get(name, frozenset())
    for mount in mounts(service):
        if mount.kind == "tmpfs":
            continue
        if mount.kind == "volume":
            if mount.source not in allowed_volumes or mount.source not in declared:
                problems.append(f"{name}: volume {mount.source!r} is not allowed")
            continue
        if mount.kind != "bind":
            problems.append(f"{name}: {mount.kind} mounts are not allowed")
            continue
        relative = _relative(mount.source, root)
        if relative is None or relative not in allowed_binds:
            problems.append(f"{name}: bind mount of {mount.source!r} is not allowed")
        elif not mount.read_only and not allowed_binds[relative]:
            problems.append(f"{name}: bind mount of {relative} must be read-only")
    return problems


def _ports(stack: Stack, services: Mapping[str, Mapping[str, Any]]) -> list[str]:
    problems: list[str] = []
    for name, service in services.items():
        ports = published_ports(service)
        if stack == "local" and name == PUBLISHER:
            if ports != [(LOOPBACK, API_PORT_TARGET)]:
                problems.append(f"{name}: must publish only {LOOPBACK}:...:8000, got {ports}")
        elif ports:
            problems.append(f"{name}: must not publish ports, got {ports}")
    if stack == "local" and PUBLISHER not in services:
        problems.append(f"{PUBLISHER}: missing, nothing publishes the API")
    return problems


def _networks(
    stack: Stack, services: Mapping[str, Mapping[str, Any]], networks: Mapping[str, Any]
) -> list[str]:
    problems = [
        f"network {net}: must be internal"
        for net in INTERNAL_NETWORKS
        if not _truthy((networks.get(net) or {}).get("internal"))
    ]
    if stack == "test":
        problems.extend(
            f"network {net}: must not exist in the test stack"
            for net in ("egress", "edge")
            if net in networks
        )
    else:
        egress = networks.get("egress")
        if egress is None:
            problems.append("network egress: missing")
        elif not _truthy(egress.get("internal")):
            problems.append("network egress: must be internal (closed) by default")
        edge = networks.get("edge")
        if edge is None or _truthy(edge.get("internal")):
            problems.append("network edge: must exist and not be internal (it publishes the API)")
    expected = NETWORKS[stack]
    for name, service in services.items():
        actual = _names(service.get("networks"))
        if name in expected and actual != expected[name]:
            problems.append(
                f"{name}: networks must be {sorted(expected[name])}, got {sorted(actual)}"
            )
        if name not in expected and actual & {"egress", "edge"}:
            problems.append(f"{name}: only the consumer may use egress, only {PUBLISHER} edge")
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
        if name in HEALTHCHECKED and not _healthcheck_ok(service):
            problems.append(f"{name}: needs an enabled healthcheck")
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


def check_stack(model: Mapping[str, Any], stack: Stack, root: str | None = None) -> list[str]:
    """Violations of the isolation policy in a model of ``compose.yaml`` / ``.test.yaml``."""
    services: Mapping[str, Mapping[str, Any]] = model.get("services") or {}
    networks: Mapping[str, Any] = model.get("networks") or {}
    declared: Mapping[str, Any] = model.get("volumes") or {}
    problems = _top_level(model, root, SECRETS_DIRS[stack])
    for name in sorted(services):
        problems += _hardening(name, services[name])
        problems += _mounts(stack, name, services[name], set(declared), root)
    problems += _ports(stack, services)
    problems += _networks(stack, services, networks)
    problems += _secrets(stack, services)
    problems += _lifecycle(services)
    return problems


def check_bootstrap(model: Mapping[str, Any], root: str | None = None) -> list[str]:
    """Violations in ``compose.bootstrap.yaml``: no network, only the three capabilities, the
    secrets directory as the one and only mount, no user override (the entrypoint drops
    privileges itself)."""
    services: Mapping[str, Mapping[str, Any]] = model.get("services") or {}
    problems = _top_level(model, root, None)
    problems.extend(
        f"bootstrap: no top-level {key} allowed"
        for key in ("networks", "volumes", "secrets")
        if _set(model.get(key))
    )
    if set(services) != set(BOOTSTRAP_DIRS):
        problems.append(f"bootstrap: unexpected services {sorted(services)}")
    for name, service in sorted(services.items()):
        problems += _isolation(name, service)
        if service.get("network_mode") != "none":
            problems.append(f"{name}: needs network_mode none")
        if not set(_as_list(service.get("cap_add"))) <= BOOTSTRAP_CAPS:
            problems.append(f"{name}: may add only {sorted(BOOTSTRAP_CAPS)}")
        if "user" in service:
            problems.append(f"{name}: must not override the user")
        if service.get("secrets") or service.get("ports"):
            problems.append(f"{name}: must have no secrets and no ports")
        if _set(service.get("networks")):
            problems.append(f"{name}: must not join networks")
        binds = mounts(service)
        expected = BOOTSTRAP_DIRS.get(name)
        if (
            len(binds) != 1
            or binds[0].kind != "bind"
            or _relative(binds[0].source, root) != expected
        ):
            problems.append(f"{name}: the only mount must be the bind of ./{expected}")
    return problems


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) not in (1, 2) or args[0] not in {"local", "test", "bootstrap"}:
        print(
            "usage: compose_policy.py local|test|bootstrap [PROJECT_DIR] < model.json",
            file=sys.stderr,
        )
        return 2
    root = args[1] if len(args) == 2 else None
    model = json.load(sys.stdin)
    if args[0] == "bootstrap":
        problems = check_bootstrap(model, root)
    else:
        problems = check_stack(model, "local" if args[0] == "local" else "test", root)
    for problem in problems:
        print(f"policy: {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
