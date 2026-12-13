"""The isolation rules OPS-03 applies to ``docker inspect`` output (tests/e2e/isolation.py)."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from tests.e2e import isolation

pytestmark = pytest.mark.unit

PROJECT = "e2e-0123abcd"


def _container() -> dict[str, Any]:
    """An inspected container that follows every rule."""
    return {
        "Config": {"User": "10001:10001", "Labels": {}},
        "HostConfig": {
            "ReadonlyRootfs": True,
            "CapDrop": ["ALL"],
            "CapAdd": None,
            "SecurityOpt": ["no-new-privileges:true"],
            "Privileged": False,
            "NetworkMode": f"{PROJECT}_data",
            "PidMode": "",
            "IpcMode": "private",
            "Devices": [],
            "PortBindings": {},
        },
        "Mounts": [
            {
                "Type": "bind",
                "Source": "/x/.secrets-test/api_key",
                "Destination": "/run/secrets/api_key",
            },
            {"Type": "volume", "Source": "/var/lib/docker/volumes/v/_data", "Destination": "/data"},
        ],
        "NetworkSettings": {
            "Ports": {},
            "Networks": {f"{PROJECT}_data": {}, f"{PROJECT}_ingress": {}},
        },
    }


def test_a_hardened_container_has_no_problems() -> None:
    assert isolation.hardening_problems(_container()) == []


@pytest.mark.parametrize(
    ("path", "value", "problem"),
    [
        (("Config", "User"), "0:0", "user is '0:0'"),
        (("Config", "User"), "", "user is ''"),
        (("HostConfig", "ReadonlyRootfs"), False, "root filesystem is writable"),
        (("HostConfig", "CapDrop"), ["NET_RAW"], "cap_drop is ['NET_RAW']"),
        (("HostConfig", "CapAdd"), ["NET_ADMIN"], "cap_add is ['NET_ADMIN']"),
        (("HostConfig", "SecurityOpt"), None, "no-new-privileges is missing"),
        (("HostConfig", "Privileged"), True, "privileged"),
        (("HostConfig", "NetworkMode"), "host", "network mode 'host'"),
        (("HostConfig", "PidMode"), "host", "pid mode 'host'"),
        (("HostConfig", "IpcMode"), "host", "ipc mode 'host'"),
        (("HostConfig", "Devices"), [{"PathOnHost": "/dev/kmsg"}], "devices"),
    ],
)
def test_each_hardening_rule_is_reported(
    path: tuple[str, str], value: object, problem: str
) -> None:
    container = copy.deepcopy(_container())
    container[path[0]][path[1]] = value
    problems = isolation.hardening_problems(container)
    assert len(problems) == 1
    assert problems[0].startswith(problem)


@pytest.mark.parametrize("key", ["Source", "Destination"])
def test_a_mounted_docker_socket_is_reported(key: str) -> None:
    container = _container()
    mount = {"Type": "bind", "Source": "/srv/x", "Destination": "/srv/x"}
    mount[key] = "/var/run/docker.sock"
    container["Mounts"].append(mount)
    assert isolation.hardening_problems(container) == ["the Docker socket is mounted"]


def test_published_ports_merge_declared_and_active_bindings() -> None:
    container = _container()
    assert isolation.published_ports(container) == []
    loopback = [{"HostIp": "127.0.0.1", "HostPort": "18000"}]
    container["HostConfig"]["PortBindings"] = {"8000/tcp": loopback}
    container["NetworkSettings"]["Ports"] = {
        "8000/tcp": [*loopback, {"HostIp": "::1", "HostPort": "18000"}],
        "9000/tcp": None,  # exposed, not published
    }
    assert isolation.published_ports(container) == [
        ("8000/tcp", "127.0.0.1", "18000"),
        ("8000/tcp", "::1", "18000"),
    ]
    del container["NetworkSettings"]
    assert isolation.published_ports(container) == [("8000/tcp", "127.0.0.1", "18000")]


def test_networks_lose_the_project_prefix_only() -> None:
    container = _container()
    container["NetworkSettings"]["Networks"]["bridge"] = {}
    assert isolation.networks_of(container, PROJECT) == {"data", "ingress", "bridge"}
    assert isolation.networks_of({"NetworkSettings": {"Networks": None}}, PROJECT) == set()


def test_secret_mounts_are_the_files_under_run_secrets() -> None:
    assert isolation.secret_mounts(_container()) == {"api_key"}
    assert isolation.secret_mounts({"Mounts": None}) == set()


def test_parse_stat_and_uids() -> None:
    output = "/run/secrets/api_key 600 10001\n\n/run/secrets/webhook_key 640 0\n"
    assert isolation.parse_stat(output) == {
        "/run/secrets/api_key": ("600", 10001),
        "/run/secrets/webhook_key": ("640", 0),
    }
    assert isolation.parse_uids("PID UID\n4211 10001\n4250 10001\n4300 0\n") == {10001, 0}
    with pytest.raises(ValueError, match="unexpected docker top output"):
        isolation.parse_uids("PID USER\n1 root\n")
    with pytest.raises(ValueError, match="unexpected docker top output"):
        isolation.parse_uids("PID UID\n4211\n")
    with pytest.raises(ValueError, match="unexpected docker top output"):
        isolation.parse_uids("")


def test_compose_models_and_network_flags() -> None:
    model = {
        "services": {
            "consumer": {"networks": {"data": None, "egress": None}},
            "api": {"networks": ["data", "ingress"]},
            "qa": {},
        }
    }
    assert isolation.services_on(model, "egress") == {"consumer"}
    assert isolation.services_on(model, "data") == {"consumer", "api"}
    assert isolation.services_on({}, "egress") == set()
    assert isolation.internal({"Internal": True})
    assert not isolation.internal({"Internal": False})
    assert isolation.internal({"internal": "true"})  # an interpolated ${EGRESS_INTERNAL}
    assert not isolation.internal({"internal": "false"})
    assert not isolation.internal({})
