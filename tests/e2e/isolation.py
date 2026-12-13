"""Reading isolation facts from ``docker inspect`` of a running stack (OPS-03, spec §7.3, §8.1).

Pure functions over the inspected JSON, so the rules are unit-tested without Docker; the
scenarios in ``test_isolation.py`` and ``test_egress.py`` apply them to real containers.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final

APP_USER: Final = "10001:10001"
APP_UID: Final = 10001
NO_NEW_PRIVILEGES: Final = "no-new-privileges:true"
SECRETS_MOUNT: Final = "/run/secrets/"
DOCKER_SOCKET: Final = "docker.sock"
LOOPBACK: Final = "127.0.0.1"


def hardening_problems(container: Mapping[str, Any]) -> list[str]:
    """What breaks the common hardening of every container (``x-hardening`` of the stacks)."""
    config, host = container["Config"], container["HostConfig"]
    checks = {
        f"user is {config.get('User')!r}, not {APP_USER}": config.get("User") == APP_USER,
        "root filesystem is writable": host.get("ReadonlyRootfs") is True,
        f"cap_drop is {host.get('CapDrop')}": host.get("CapDrop") == ["ALL"],
        f"cap_add is {host.get('CapAdd')}": not host.get("CapAdd"),
        "no-new-privileges is missing": NO_NEW_PRIVILEGES in (host.get("SecurityOpt") or []),
        "privileged": host.get("Privileged") is False,
        f"network mode {host.get('NetworkMode')!r}": host.get("NetworkMode") != "host",
        f"pid mode {host.get('PidMode')!r}": host.get("PidMode") in ("", None),
        f"ipc mode {host.get('IpcMode')!r}": host.get("IpcMode") != "host",
        "the Docker socket is mounted": not any(
            DOCKER_SOCKET in str(mount.get(key, ""))
            for mount in container.get("Mounts") or []
            for key in ("Source", "Destination")
        ),
        f"devices {host.get('Devices')}": not host.get("Devices"),
    }
    return [problem for problem, ok in checks.items() if not ok]


def published_ports(container: Mapping[str, Any]) -> list[tuple[str, str, str]]:
    """``(container port, host IP, host port)`` of every binding, declared or active."""
    bindings: dict[str, Any] = {}
    for source in (
        container["HostConfig"].get("PortBindings"),
        container.get("NetworkSettings", {}).get("Ports"),
    ):
        for port, hosts in (source or {}).items():
            if hosts:
                bindings.setdefault(port, []).extend(hosts)
    return sorted(
        {
            (port, h.get("HostIp", ""), h.get("HostPort", ""))
            for port, hs in bindings.items()
            for h in hs
        }
    )


def networks_of(container: Mapping[str, Any], project: str) -> set[str]:
    """The Compose networks of the container, without the ``<project>_`` prefix."""
    prefix = f"{project}_"
    names = container.get("NetworkSettings", {}).get("Networks") or {}
    return {name.removeprefix(prefix) if name.startswith(prefix) else name for name in names}


def secret_mounts(container: Mapping[str, Any]) -> set[str]:
    """Names of the secrets mounted under ``/run/secrets``."""
    return {
        str(mount["Destination"]).removeprefix(SECRETS_MOUNT)
        for mount in container.get("Mounts") or []
        if str(mount.get("Destination", "")).startswith(SECRETS_MOUNT)
    }


def parse_stat(output: str) -> dict[str, tuple[str, int]]:
    """``stat -c '%n %a %u'`` lines as ``{path: (octal mode, owner uid)}``."""
    parsed: dict[str, tuple[str, int]] = {}
    for line in output.splitlines():
        if line.strip():
            path, mode, uid = line.split()
            parsed[path] = (mode, int(uid))
    return parsed


def parse_uids(output: str) -> set[int]:
    """``docker top <container> -o pid,uid`` (Docker needs the PID column): the UIDs."""
    rows = [line.split() for line in output.splitlines() if line.strip()]
    if not rows or rows[0] != ["PID", "UID"] or any(len(row) != 2 for row in rows):
        raise ValueError(f"unexpected docker top output: {output[:200]!r}")
    return {int(uid) for _, uid in rows[1:]}


def services_on(model: Mapping[str, Any], network: str) -> set[str]:
    """Services of a resolved Compose model attached to ``network`` (list or mapping syntax)."""
    return {
        name for name, service in model.get("services", {}).items()
        if network in (service.get("networks") or {})
    }  # fmt: skip


def internal(network: Mapping[str, Any]) -> bool:
    """``Internal`` of an inspected network or ``internal`` of a resolved Compose model."""
    value = network.get("Internal", network.get("internal", False))
    return value is True or str(value).lower() == "true"
