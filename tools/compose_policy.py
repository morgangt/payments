"""Isolation policy of the Compose stacks (spec §7.3, §8.1; test plan OPS-03).

Checks a Compose model against the rules of the spec: who may publish ports and where, which
networks are internal, who is attached to which network, which secrets and mounts each service
gets, the hardening of every container, restart and stop policies, start order and
healthchecks. Everything is an allowlist derived from the committed files: top-level keys,
service keys, build options, network and secret specs, mounts (named volumes and read-only
binds of the ``tools/`` files listed below, each at its own target), tmpfs paths, profiles. A
key nobody uses today is a violation, whatever it would do.

Three rule sets: ``local`` (``compose.yaml``), ``test`` (``compose.test.yaml``) and ``dev``
(``compose.yaml`` with the ``compose.dev.yaml`` overlay, spec §8.5). ``dev`` is ``local`` with
exactly the deviations the overlay is for and nothing more: PostgreSQL (5432) and the RabbitMQ
management UI (15672) published on 127.0.0.1 through the non-internal ``dev-host`` network,
which only those two join; read-only binds of ``src/`` (and ``migrations/``, ``tests/``,
``mock/``, ``tools/`` where the overlay mounts them, each over its image copy only); a
writable root filesystem for api, consumer and qa, as §8.5 lists them. Everything else —
secrets, hardening, the API forwarder, egress — is held to the ``local`` rules. Note that
``dev-host``, like ``edge``, has a route out of Docker.

The model is either the raw YAML of the compose files (unit tests) or the resolved JSON of
``docker compose config --format json`` (``tools/stack_check.sh``); both short and long
syntaxes are understood. Resolved sources are absolute and names project-scoped: pass the
project directory so they can be compared with the allowlist. Pure standard library, so it runs
in any image::

    docker compose -f compose.test.yaml --profile '*' config --format json \\
        | python tools/compose_policy.py test "$PWD"
    docker compose -f compose.yaml -f compose.dev.yaml --profile '*' config --format json \\
        | python tools/compose_policy.py dev "$PWD"

prints one line per violation and exits 1 if there is any.
"""

from __future__ import annotations

import json
import posixpath
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

Stack = Literal["local", "test", "dev"]
STACKS: Final[Mapping[str, Stack]] = {"local": "local", "test": "test", "dev": "dev"}

APP_USER: Final = "10001:10001"
API_PORT_TARGET: Final = 8000
LOOPBACK: Final = "127.0.0.1"
STOP_GRACE: Final = "30s"
TMP: Final = "/tmp"  # noqa: S108 - the tmpfs mount point every container needs
NO_NEW_PRIVILEGES: Final = "no-new-privileges:true"
BOOTSTRAP_CAPS: Final = frozenset({"CHOWN", "SETUID", "SETGID"})
# The binds of each bootstrap service, in order: the secrets directory, and for the test stack
# also the run directory of `qa` (handed to uid 10001 like the secrets, spec §8.3).
BOOTSTRAP_TARGET: Final = "/secrets"
# service -> (directory, target) of each bind, in order: the secrets, and for the test stack
# the qa run directory the entrypoint hands to uid 10001.
BOOTSTRAP_DIRS: Final[Mapping[str, tuple[tuple[str, str], ...]]] = {
    "bootstrap": ((".secrets", BOOTSTRAP_TARGET),),
    "bootstrap-test": ((".secrets-test", BOOTSTRAP_TARGET), ("artifacts", "/artifacts")),
}
PUBLISHER: Final = "api-proxy"
SECRETS_DIRS: Final[Mapping[str, str]] = {
    "local": ".secrets",
    "test": ".secrets-test",
    "dev": ".secrets",
}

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
# The read-only diagnostics role exists in the local stack only: PostgreSQL creates it, the
# consumer container is where payments.tools.diag runs.
_LOCAL_SECRETS: Final[Mapping[str, frozenset[str]]] = {
    **_COMMON_SECRETS,
    "postgres": _DB_ROLES | {"db_admin_password", "db_diag_password"},
    "consumer": _COMMON_SECRETS["consumer"] | {"db_diag_password"},
    "api-proxy": frozenset(),
    "qa": frozenset(),
}
SECRETS: Final[Mapping[Stack, Mapping[str, frozenset[str]]]] = {
    "local": _LOCAL_SECRETS,
    "dev": _LOCAL_SECRETS,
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
DEV_HOST: Final = "dev-host"  # compose.dev.yaml: publishes PostgreSQL and the management UI
_LOCAL_NETWORKS: Final[Mapping[str, frozenset[str]]] = {
    **_COMMON_NETWORKS,
    "consumer": frozenset({"data", "delivery", "egress"}),
    PUBLISHER: frozenset({"ingress", "edge"}),
}
NETWORKS: Final[Mapping[Stack, Mapping[str, frozenset[str]]]] = {
    "local": _LOCAL_NETWORKS,
    "test": {**_COMMON_NETWORKS, "consumer": frozenset({"data", "delivery"})},
    "dev": {
        **_LOCAL_NETWORKS,
        "postgres": frozenset({"data", DEV_HOST}),
        "rabbitmq": frozenset({"data", DEV_HOST}),
    },
}
# compose.dev.yaml: what each service may publish on loopback, and which containers may run
# with a writable root filesystem (the image copies of the code are overlaid by binds).
DEV_PORTS: Final[Mapping[str, list[tuple[str, int]]]] = {
    "postgres": [(LOOPBACK, 5432)],
    "rabbitmq": [(LOOPBACK, 15672)],
}
# §8.5 names api, consumer and qa; migrate runs once and keeps its read-only root.
DEV_WRITABLE_ROOT: Final = frozenset({"api", "consumer", "qa"})

# Named volumes per service and where each goes: a data volume elsewhere (over /usr/local/bin,
# say) would replace what the image keeps there.
VOLUMES: Final[Mapping[str, Mapping[str, str]]] = {
    "postgres": {"pgdata": "/var/lib/postgresql/data"},
    "rabbitmq": {"rabbitmq-data": "/var/lib/rabbitmq"},
    "webhook-mock": {"mock-data": "/data"},
}


@dataclass(frozen=True, slots=True)
class Bind:
    """Where an allowed bind source goes in the container, and whether it may be writable."""

    target: str
    writable: bool = False


_POSTGRES_BINDS: Final[Mapping[str, Bind]] = {
    "tools/init-db.sh": Bind("/docker-entrypoint-initdb.d/10-init-db.sh"),
    "tools/init-db.sql": Bind("/etc/postgresql/init-db.sql"),
    "tools/pg_hba.conf": Bind("/etc/postgresql/pg_hba.conf"),
}
_RABBIT_BINDS: Final[Mapping[str, Bind]] = {
    "tools/rabbitmq-entrypoint.sh": Bind("/usr/local/bin/payments-rabbitmq-entrypoint"),
    "tools/rabbitmq.conf": Bind("/etc/rabbitmq/conf.d/90-payments.conf"),
}
_RABBIT_DEFINITIONS: Final = "/etc/rabbitmq/payments/definitions.json"
_ARTIFACTS: Final[Mapping[str, Bind]] = {"artifacts": Bind("/app/artifacts", writable=True)}
# Bind mounts per service: project-relative source -> its target and whether it may be writable.
_LOCAL_BINDS: Final[Mapping[str, Mapping[str, Bind]]] = {
    "postgres": _POSTGRES_BINDS,
    "rabbitmq": {**_RABBIT_BINDS, "tools/rabbitmq-definitions.json": Bind(_RABBIT_DEFINITIONS)},
    PUBLISHER: {"tools/nginx-api-proxy.conf": Bind("/etc/payments/nginx.conf")},
    "qa": _ARTIFACTS,
}
_APP_SRC: Final = Bind("/app/src")
BINDS: Final[Mapping[Stack, Mapping[str, Mapping[str, Bind]]]] = {
    "local": _LOCAL_BINDS,
    # The overlay mounts the code read-only over the image copies, and nowhere else.
    "dev": {
        **_LOCAL_BINDS,
        "migrate": {"src": _APP_SRC, "migrations": Bind("/app/migrations")},
        "api": {"src": _APP_SRC},
        "consumer": {"src": _APP_SRC},
        "qa": {
            **_ARTIFACTS,
            "src": _APP_SRC,
            "tests": Bind("/app/tests"),
            "mock": Bind("/app/mock"),
            "tools": Bind("/app/tools"),
        },
    },
    "test": {
        "postgres": _POSTGRES_BINDS,
        "rabbitmq": {
            **_RABBIT_BINDS,
            "tools/rabbitmq-definitions-test.json": Bind(_RABBIT_DEFINITIONS),
        },
        "qa": _ARTIFACTS,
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

# Everything is an allowlist: a key the committed files do not use is a violation, whatever
# it does (privileged, devices, pid/ipc/uts/cgroup, gpus, use_api_socket, post_start hooks,
# extends, configs, env_file, sysctls, links, extra_hosts, dns, deploy, provider, ...).
SERVICE_KEYS: Final = frozenset(
    {
        "image",
        "build",
        "pull_policy",
        "user",
        "init",
        "read_only",
        "cap_drop",
        "security_opt",
        "tmpfs",
        "networks",
        "secrets",
        "volumes",
        "ports",
        "environment",
        "command",
        "entrypoint",
        "healthcheck",
        "depends_on",
        "restart",
        "stop_grace_period",
        "mem_limit",
        "pids_limit",
        "profiles",
    }
)
SERVICE_EXTRA_KEYS: Final[Mapping[str, frozenset[str]]] = {
    "postgres": frozenset({"shm_size"}),
    "rabbitmq": frozenset({"hostname", "ulimits"}),
}
BOOTSTRAP_KEYS: Final = frozenset(
    {
        "build",
        "network_mode",
        "read_only",
        "cap_drop",
        "cap_add",
        "security_opt",
        "mem_limit",
        "pids_limit",
        "restart",
        "environment",
        "volumes",
        "command",
        "entrypoint",
    }
)
TOP_LEVEL_KEYS: Final = frozenset({"name", "services", "networks", "volumes", "secrets"})
BOOTSTRAP_TOP_LEVEL_KEYS: Final = frozenset({"name", "services"})
BUILD_KEYS: Final = frozenset({"context", "dockerfile", "target"})
# Which service builds which Dockerfile target; every other service uses a pinned image.
BUILD_TARGETS: Final[Mapping[str, str]] = {
    "migrate": "runtime",
    "webhook-mock": "mock",
    "smoke": "qa",
    "qa": "qa",
    "bootstrap": "bootstrap",
    "bootstrap-test": "bootstrap",
}
HEALTHCHECK_KEYS: Final = frozenset(
    {"test", "interval", "timeout", "start_period", "start_interval", "retries"}
)
PROFILES: Final = frozenset({"demo", "qa"})
# Containers running this project's Python: an init process as PID 1 forwards SIGTERM and
# reaps children (spec §8.4), Python itself is never PID 1.
OUR_CODE: Final = frozenset({"migrate", "api", "consumer", "webhook-mock", "smoke", "qa"})
# tmpfs mount points besides /tmp, each with noexec and nosuid.
TMPFS: Final[Mapping[str, frozenset[str]]] = {
    "postgres": frozenset({TMP, "/var/run/postgresql"}),
    "rabbitmq": frozenset({TMP, "/run/rabbitmq-init"}),
}
# Networks of each stack and what `internal` may be: data, delivery and ingress a literal true,
# egress true or the EGRESS_INTERNAL interpolation defaulting to true, edge never internal.
NETWORK_SET: Final[Mapping[Stack, frozenset[str]]] = {
    "local": frozenset({"data", "delivery", "ingress", "egress", "edge"}),
    "dev": frozenset({"data", "delivery", "ingress", "egress", "edge", DEV_HOST}),
    "test": frozenset({"data", "delivery", "ingress"}),
}
EGRESS_INTERNAL: Final = "${EGRESS_INTERNAL:-true}"


@dataclass(frozen=True, slots=True)
class Mount:
    kind: str  # bind | volume | tmpfs | anonymous | other
    source: str
    read_only: bool
    target: str = ""  # normalised; "" when the entry names none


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
            target = _target(entry.get("target"))
            # Only a real boolean: in raw YAML ``read_only: "false"`` is a truthy string.
            result.append(Mount(kind, source, entry.get("read_only") is True, target))
            continue
        parts = str(entry).split(":")
        if len(parts) == 1:
            result.append(Mount("anonymous", "", False, _target(parts[0])))
            continue
        source, mode = parts[0], parts[2] if len(parts) > 2 else ""
        kind = "bind" if source.startswith((".", "/", "~", "$")) or not source else "volume"
        result.append(Mount(kind, source, "ro" in mode.split(","), _target(parts[1])))
    return result


def _target(value: Any) -> str:
    """The mount point as the container sees it: ``/app/src/`` and ``/app//src`` are
    ``/app/src``; a missing one stays empty."""
    return posixpath.normpath(str(value)) if value else ""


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


def _unknown(where: str, spec: Mapping[str, Any], allowed: frozenset[str]) -> list[str]:
    """Keys outside the allowlist; a key resolved to null counts as absent."""
    return [
        f"{where}: must not set {key}"
        for key in sorted(map(str, spec))
        if key not in allowed and spec[key] is not None
    ]


def _isolation(
    name: str, service: Mapping[str, Any], allowed: frozenset[str], *, writable_root: bool = False
) -> list[str]:
    """Rules for every container, the one-shot bootstrap included."""
    problems = _unknown(name, service, allowed)
    options = set(map(str, _as_list(service.get("security_opt"))))
    if NO_NEW_PRIVILEGES not in options:
        problems.append(f"{name}: needs no-new-privileges")
    if options - {NO_NEW_PRIVILEGES}:
        problems.append(f"{name}: security_opt beyond no-new-privileges: {sorted(options)}")
    if service.get("read_only") is not True and not writable_root:
        problems.append(f"{name}: root filesystem must be read-only")
    if "ALL" not in _as_list(service.get("cap_drop")):
        problems.append(f"{name}: must drop all capabilities")
    if service.get("mem_limit") in (None, "", 0, "0"):
        problems.append(f"{name}: needs mem_limit")
    if service.get("pids_limit") in (None, "", 0, -1):
        problems.append(f"{name}: needs pids_limit")
    if any("docker.sock" in mount.source for mount in mounts(service)):
        problems.append(f"{name}: must not mount the Docker socket")
    problems += _build(name, service)
    problems += _mount_options(name, service)
    return problems


def _build(name: str, service: Mapping[str, Any]) -> list[str]:
    """``build`` only for the services that build, from the project directory, own target."""
    build = service.get("build")
    if build is None:
        return []
    target = BUILD_TARGETS.get(name)
    if target is None:
        return [f"{name}: must not build, it runs a pinned image"]
    if not isinstance(build, Mapping):
        return [f"{name}: build must be a mapping with context . and target {target}"]
    problems = _unknown(f"{name}: build", build, BUILD_KEYS)
    context = str(build.get("context"))
    # Resolved models carry the absolute project directory; it is compared by _context.
    if context != "." and not context.startswith("/"):
        problems.append(f"{name}: build context must be the project directory, got {context!r}")
    if build.get("dockerfile", "Dockerfile") != "Dockerfile":
        problems.append(f"{name}: build must use ./Dockerfile")
    if build.get("target") != target:
        problems.append(f"{name}: build target must be {target}, got {build.get('target')!r}")
    return problems


def _context(name: str, service: Mapping[str, Any], root: str | None) -> list[str]:
    build = service.get("build")
    if not isinstance(build, Mapping):
        return []
    context = str(build.get("context"))
    if context == "." or (root is not None and context == root.rstrip("/")):
        return []
    return [f"{name}: build context must be the project directory, got {context!r}"]


def _mount_options(name: str, service: Mapping[str, Any]) -> list[str]:
    """Long-syntax mounts: no propagation, SELinux relabelling or volume sub-options."""
    problems: list[str] = []
    for entry in _as_list(service.get("volumes")):
        if isinstance(entry, Mapping):
            problems += _unknown(
                f"{name}: volume entry",
                entry,
                frozenset({"type", "source", "target", "read_only", "bind", "volume"}),
            )
            problems += _unknown(
                f"{name}: bind options", entry.get("bind") or {}, frozenset({"create_host_path"})
            )
            problems += _unknown(f"{name}: volume options", entry.get("volume") or {}, frozenset())
            continue
        parts = str(entry).split(":")
        options = set(parts[2].split(",")) if len(parts) > 2 else set()
        if options - {"ro", "rw"}:
            problems.append(f"{name}: volume options beyond ro/rw: {sorted(options)}")
    return problems


def _shape(name: str, service: Mapping[str, Any]) -> list[str]:
    """Sub-keys of the stack services: tmpfs, network attachments, secret references,
    healthcheck, depends_on, profiles, init, ulimits."""
    problems: list[str] = []
    allowed_tmpfs = TMPFS.get(name, frozenset({TMP}))
    for item in _as_list(service.get("tmpfs")):
        path, _, raw = str(item).partition(":")
        options = set(raw.split(",")) if raw else set()
        if path not in allowed_tmpfs:
            problems.append(f"{name}: tmpfs on {path} is not allowed")
        if not {"noexec", "nosuid"} <= options or options & {"exec", "suid"}:
            problems.append(f"{name}: tmpfs {path} needs noexec,nosuid")
    networks = service.get("networks")
    if isinstance(networks, Mapping):
        problems.extend(
            f"{name}: network {net} must be attached without options"
            for net, spec in sorted(networks.items())
            if spec not in (None, {})
        )
    for ref in _as_list(service.get("secrets")):
        if not isinstance(ref, Mapping):
            continue
        source = str(ref.get("source"))
        problems += _unknown(f"{name}: secret {source}", ref, frozenset({"source", "target"}))
        if ref.get("target") not in (None, source, f"/run/secrets/{source}"):
            problems.append(f"{name}: secret {source} must stay at /run/secrets/{source}")
    healthcheck = service.get("healthcheck")
    if isinstance(healthcheck, Mapping):
        problems += _unknown(f"{name}: healthcheck", healthcheck, HEALTHCHECK_KEYS)
    depends = service.get("depends_on")
    if isinstance(depends, Mapping):
        for dependency, spec in sorted(depends.items()):
            problems += _unknown(
                f"{name}: depends_on {dependency}", spec or {}, frozenset({"condition", "required"})
            )
    profiles = set(map(str, _as_list(service.get("profiles"))))
    if profiles - PROFILES:
        problems.append(
            f"{name}: profiles must be within {sorted(PROFILES)}, got {sorted(profiles)}"
        )
    if name in OUR_CODE and service.get("init") is not True:
        problems.append(f"{name}: needs init: true (Python must not be PID 1)")
    problems += _unknown(f"{name}: ulimits", service.get("ulimits") or {}, frozenset({"nofile"}))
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


def _top_level(
    model: Mapping[str, Any],
    root: str | None,
    secrets_dir: str | None,
    allowed: frozenset[str] = TOP_LEVEL_KEYS,
) -> list[str]:
    """Top-level keys (no include, configs, models, ...); networks, volumes and secrets plain,
    project-scoped and local."""
    project = str(model.get("name")) if root is not None else None
    problems = [
        f"top level: must not set {key}"
        for key in sorted(map(str, model))
        if key not in allowed and not key.startswith("x-")
    ]
    for key, spec in _declared(model, "networks"):
        problems += _resource_name("network", key, spec, project)
        problems += _unknown(f"network {key}", spec, frozenset({"internal", "name", "ipam"}))
        if spec.get("ipam") not in (None, {}):
            problems.append(f"network {key}: must not set ipam")
    for key, spec in _declared(model, "volumes"):
        problems += _resource_name("volume", key, spec, project)
        problems += _unknown(f"volume {key}", spec, frozenset({"name"}))
    for key, spec in _declared(model, "secrets"):
        problems += _resource_name("secret", key, spec, project)
        source = str(spec.get("file") or "")
        if secrets_dir is None or set(spec) - {"file", "name"}:
            problems.append(f"secret {key}: only a file from the secrets directory is allowed")
        elif _relative(source, root) != f"{secrets_dir}/{key}":
            problems.append(f"secret {key}: file must be ./{secrets_dir}/{key}, got {source!r}")
    return problems


def _hardening(stack: Stack, name: str, service: Mapping[str, Any]) -> list[str]:
    problems = _isolation(
        name,
        service,
        SERVICE_KEYS | SERVICE_EXTRA_KEYS.get(name, frozenset()),
        writable_root=stack == "dev" and name in DEV_WRITABLE_ROOT,
    )
    if service.get("user") != APP_USER:
        problems.append(f"{name}: must run as {APP_USER}, got {service.get('user')!r}")
    if not any(str(item).split(":", 1)[0] == TMP for item in _as_list(service.get("tmpfs"))):
        problems.append(f"{name}: needs a tmpfs on /tmp")
    return problems


def _mounts(
    stack: Stack, name: str, service: Mapping[str, Any], declared: set[str], root: str | None
) -> list[str]:
    problems: list[str] = []
    allowed_binds = BINDS[stack].get(name, {})
    allowed_volumes = VOLUMES.get(name, {})
    for mount in mounts(service):
        if mount.kind == "volume":
            if mount.source not in allowed_volumes or mount.source not in declared:
                problems.append(f"{name}: volume {mount.source!r} is not allowed")
            elif mount.target != allowed_volumes[mount.source]:
                problems.append(
                    f"{name}: volume {mount.source} must go to {allowed_volumes[mount.source]}, "
                    f"got {mount.target!r}"
                )
            continue
        if mount.kind != "bind":
            problems.append(f"{name}: {mount.kind} mounts are not allowed")
            continue
        relative = _relative(mount.source, root)
        allowed = None if relative is None else allowed_binds.get(relative)
        if allowed is None:
            problems.append(f"{name}: bind mount of {mount.source!r} is not allowed")
        elif mount.target != allowed.target:
            # Over /run/secrets, the entrypoint or another file it would hide what is there.
            problems.append(
                f"{name}: bind mount of {relative} must go to {allowed.target}, "
                f"got {mount.target!r}"
            )
        elif not mount.read_only and not allowed.writable:
            problems.append(f"{name}: bind mount of {relative} must be read-only")
    return problems


def _ports(stack: Stack, services: Mapping[str, Mapping[str, Any]]) -> list[str]:
    problems: list[str] = []
    for name, service in services.items():
        ports = published_ports(service)
        if stack != "test" and name == PUBLISHER:
            if ports != [(LOOPBACK, API_PORT_TARGET)]:
                problems.append(f"{name}: must publish only {LOOPBACK}:...:8000, got {ports}")
        elif stack == "dev" and name in DEV_PORTS:
            if ports != DEV_PORTS[name]:
                problems.append(f"{name}: must publish only {DEV_PORTS[name]}, got {ports}")
        elif ports:
            problems.append(f"{name}: must not publish ports, got {ports}")
    if stack != "test" and PUBLISHER not in services:
        problems.append(f"{PUBLISHER}: missing, nothing publishes the API")
    return problems


def _networks(
    stack: Stack, services: Mapping[str, Mapping[str, Any]], networks: Mapping[str, Any]
) -> list[str]:
    problems = [
        f"network {net}: must be internal (literal true)"
        for net in INTERNAL_NETWORKS
        if (networks.get(net) or {}).get("internal") is not True
    ]
    problems.extend(
        f"network {net}: not part of the {stack} stack"
        for net in sorted(set(networks) - NETWORK_SET[stack])
    )
    if stack == "dev":
        dev_host = networks.get(DEV_HOST)
        if dev_host is None or (dev_host or {}).get("internal") not in (None, False):
            problems.append(f"network {DEV_HOST}: must exist and not be internal (it publishes)")
    if stack != "test":
        egress = networks.get("egress")
        if egress is None:
            problems.append("network egress: missing")
        elif (egress or {}).get("internal") not in (True, EGRESS_INTERNAL):
            problems.append(f"network egress: internal must be true or {EGRESS_INTERNAL}")
        edge = networks.get("edge")
        if edge is None or (edge or {}).get("internal") not in (None, False):
            problems.append("network edge: must exist and not be internal (it publishes the API)")
    expected = NETWORKS[stack]
    for name, service in services.items():
        actual = _names(service.get("networks"))
        if name in expected and actual != expected[name]:
            problems.append(
                f"{name}: networks must be {sorted(expected[name])}, got {sorted(actual)}"
            )
        if name not in expected and actual & {"egress", "edge", DEV_HOST}:
            problems.append(
                f"{name}: only the consumer may use egress, only {PUBLISHER} edge,"
                f" only postgres and rabbitmq {DEV_HOST}"
            )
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
    """Violations of the isolation policy in a model of ``compose.yaml`` / ``.test.yaml``
    (``compose.yaml`` with ``compose.dev.yaml`` for ``dev``)."""
    services: Mapping[str, Mapping[str, Any]] = model.get("services") or {}
    networks: Mapping[str, Any] = model.get("networks") or {}
    declared: Mapping[str, Any] = model.get("volumes") or {}
    problems = _top_level(model, root, SECRETS_DIRS[stack])
    for name in sorted(services):
        problems += _hardening(stack, name, services[name])
        problems += _shape(name, services[name])
        problems += _context(name, services[name], root)
        problems += _mounts(stack, name, services[name], set(declared), root)
    problems += _ports(stack, services)
    problems += _networks(stack, services, networks)
    problems += _secrets(stack, services)
    problems += _lifecycle(services)
    return problems


def check_bootstrap(model: Mapping[str, Any], root: str | None = None) -> list[str]:
    """Violations in ``compose.bootstrap.yaml``: no network, only the three capabilities, the
    secrets directory (and the run directory of the test stack) as the only mounts, no user
    override (the entrypoint drops
    privileges itself)."""
    services: Mapping[str, Mapping[str, Any]] = model.get("services") or {}
    problems = _top_level(model, root, None, BOOTSTRAP_TOP_LEVEL_KEYS)
    if set(services) != set(BOOTSTRAP_DIRS):
        problems.append(f"bootstrap: unexpected services {sorted(services)}")
    for name, service in sorted(services.items()):
        problems += _isolation(name, service, BOOTSTRAP_KEYS)
        problems += _context(name, service, root)
        if service.get("network_mode") != "none":
            problems.append(f"{name}: needs network_mode none")
        if not set(_as_list(service.get("cap_add"))) <= BOOTSTRAP_CAPS:
            problems.append(f"{name}: may add only {sorted(BOOTSTRAP_CAPS)}")
        binds = mounts(service)
        expected = BOOTSTRAP_DIRS.get(name, ())
        if any(bind.kind != "bind" for bind in binds) or tuple(
            (_relative(bind.source, root), bind.target) for bind in binds
        ) != tuple(expected):
            listed = ", ".join(f"./{source} at {target}" for source, target in expected)
            if len(expected) == 1:
                problems.append(f"{name}: the only mount must be the bind of {listed}")
            else:
                problems.append(f"{name}: the mounts must be exactly the binds of {listed}")
    return problems


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) not in (1, 2) or args[0] not in {*STACKS, "bootstrap"}:
        print(
            "usage: compose_policy.py local|test|dev|bootstrap [PROJECT_DIR] < model.json",
            file=sys.stderr,
        )
        return 2
    root = args[1] if len(args) == 2 else None
    model = json.load(sys.stdin)
    if args[0] == "bootstrap":
        problems = check_bootstrap(model, root)
    else:
        problems = check_stack(model, STACKS[args[0]], root)
    for problem in problems:
        print(f"policy: {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
