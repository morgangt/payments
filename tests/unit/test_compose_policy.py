"""Static isolation policy of the Compose files (spec §7.3, §8.1; OPS-03).

The live counterpart — real containers, roles and broker accounts — is tools/stack_check.sh.
"""

from __future__ import annotations

import copy
import io
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from tools import compose_policy
from tools.compose_policy import TMP, Mount, check_bootstrap, check_stack, mounts, published_ports

pytestmark = [pytest.mark.unit, pytest.mark.case("OPS-03")]

ROOT = Path(__file__).resolve().parents[2]


def _load(name: str) -> dict[str, Any]:
    data = yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


@pytest.fixture(scope="module")
def local() -> dict[str, Any]:
    return _load("compose.yaml")


@pytest.fixture(scope="module")
def test_stack() -> dict[str, Any]:
    return _load("compose.test.yaml")


@pytest.fixture(scope="module")
def bootstrap_model() -> dict[str, Any]:
    return _load("compose.bootstrap.yaml")


def _overlay(base: Any, extra: Any) -> Any:
    """Compose's merge of an override file, as far as the committed files need it: mappings
    merge key by key, sequences are joined without duplicates, scalars are replaced."""
    if isinstance(base, dict) and isinstance(extra, dict):
        merged = dict(base)
        for key, value in extra.items():
            merged[key] = _overlay(base[key], value) if key in base else value
        return merged
    if isinstance(base, list) and isinstance(extra, list):
        return [*base, *(item for item in extra if item not in base)]
    return extra


@pytest.fixture(scope="module")
def dev(local: dict[str, Any]) -> dict[str, Any]:
    merged = _overlay(local, _load("compose.dev.yaml"))
    assert isinstance(merged, dict)
    return merged


def test_local_stack_follows_the_policy(local: dict[str, Any]) -> None:
    assert check_stack(local, "local") == []


def test_test_stack_follows_the_policy(test_stack: dict[str, Any]) -> None:
    assert check_stack(test_stack, "test") == []


def test_bootstrap_follows_the_policy(bootstrap_model: dict[str, Any]) -> None:
    assert check_bootstrap(bootstrap_model) == []


def test_dev_overlay_follows_its_own_rules_only(dev: dict[str, Any], local: dict[str, Any]) -> None:
    assert check_stack(dev, "dev") == []
    # The overlay is what the dev rules allow, the plain stack is not: they are not the same.
    assert check_stack(dev, "local") != []
    assert check_stack(local, "dev") != []


def test_both_stacks_define_the_same_services_but_the_forwarder(
    local: dict[str, Any], test_stack: dict[str, Any]
) -> None:
    assert set(local["services"]) == set(test_stack["services"]) | {"api-proxy"}


def test_only_the_forwarder_publishes_and_only_on_loopback(local: dict[str, Any]) -> None:
    published = {
        name: published_ports(service)
        for name, service in local["services"].items()
        if published_ports(service)
    }
    assert published == {"api-proxy": [("127.0.0.1", 8000)]}


def test_api_reaches_the_host_only_through_the_forwarder(local: dict[str, Any]) -> None:
    networks = local["networks"]
    assert networks["ingress"]["internal"] is True
    assert "internal" not in (networks["edge"] or {})
    on_edge = {n for n, s in local["services"].items() if "edge" in s.get("networks", [])}
    assert on_edge == {"api-proxy"}
    proxy = local["services"]["api-proxy"]
    assert "secrets" not in proxy
    assert proxy["entrypoint"][:3] == ["nginx", "-e", "stderr"]
    conf = (ROOT / "tools/nginx-api-proxy.conf").read_text(encoding="utf-8")
    assert "proxy_pass $api;" in conf
    assert "set $api api:8000;" in conf


def test_test_stack_has_no_egress_and_no_published_port(test_stack: dict[str, Any]) -> None:
    assert "egress" not in test_stack["networks"]
    assert "edge" not in test_stack["networks"]
    assert all(not published_ports(s) for s in test_stack["services"].values())


def test_dev_overlay_publishes_on_loopback_only() -> None:
    overlay = _load("compose.dev.yaml")
    ports = {
        name: published_ports(service)
        for name, service in overlay["services"].items()
        if published_ports(service)
    }
    assert ports == {"postgres": [("127.0.0.1", 5432)], "rabbitmq": [("127.0.0.1", 15672)]}
    assert all(
        service.get("read_only") in (None, False) for service in overlay["services"].values()
    )


def test_secret_files_come_from_the_right_directory(
    local: dict[str, Any], test_stack: dict[str, Any]
) -> None:
    assert {s["file"].rsplit("/", 1)[0] for s in local["secrets"].values()} == {"./.secrets"}
    assert {s["file"].rsplit("/", 1)[0] for s in test_stack["secrets"].values()} == {
        "./.secrets-test"
    }
    for name, spec in {**local["secrets"], **test_stack["secrets"]}.items():
        assert spec["file"].endswith("/" + name)


def test_application_never_uses_default_accounts(
    local: dict[str, Any], test_stack: dict[str, Any]
) -> None:
    for model in (local, test_stack):
        env = model["services"]["postgres"]["environment"]
        assert env["POSTGRES_USER"] not in {"postgres", "migrator", "payments_api"}
        assert env["POSTGRES_PASSWORD_FILE"] == "/run/secrets/db_admin_password"
        assert "POSTGRES_PASSWORD" not in env
        assert "POSTGRES_HOST_AUTH_METHOD" not in env
        rabbit_env = model["services"]["rabbitmq"].get("environment", {})
        assert not {k for k in rabbit_env if k.startswith("RABBITMQ_DEFAULT_")}


def test_no_secret_value_in_any_environment(
    local: dict[str, Any], test_stack: dict[str, Any]
) -> None:
    for model in (local, test_stack):
        for service in model["services"].values():
            for key in service.get("environment", {}):
                assert not key.endswith(("PASSWORD", "_KEY", "_PASS", "TOKEN")), key


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        (
            "pgdata:/var/lib/postgresql/data",
            Mount("volume", "pgdata", False, "/var/lib/postgresql/data"),
        ),
        ("./tools/a.conf:/etc/a.conf:ro", Mount("bind", "./tools/a.conf", True, "/etc/a.conf")),
        (
            "./artifacts:/app/artifacts:rw,z",
            Mount("bind", "./artifacts", False, "/app/artifacts"),
        ),
        ("~/.ssh:/root/.ssh:ro", Mount("bind", "~/.ssh", True, "/root/.ssh")),
        ("${HOME}:/h", Mount("bind", "${HOME}", False, "/h")),
        ("/:/host", Mount("bind", "/", False, "/host")),
        ("./src:/run/secrets/:ro", Mount("bind", "./src", True, "/run/secrets")),
        ("./src:/app//x/../src:ro", Mount("bind", "./src", True, "/app/src")),
        ("/data", Mount("anonymous", "", False, "/data")),
        ({"type": "volume", "target": "/x"}, Mount("anonymous", "", False, "/x")),
        ({"type": "volume", "source": "v", "target": "/x"}, Mount("volume", "v", False, "/x")),
        (
            {"type": "bind", "source": "/srv/p/tools/x", "target": "/x", "read_only": True},
            Mount("bind", "/srv/p/tools/x", True, "/x"),
        ),
        ({"type": "bind", "source": "./src"}, Mount("bind", "./src", False, "")),
        (
            {"type": "bind", "source": "./src", "target": "/app/src", "read_only": "false"},
            Mount("bind", "./src", False, "/app/src"),  # a string is not read-only
        ),
        (
            {"type": "bind", "source": "./src", "target": "/app/src", "read_only": "true"},
            Mount("bind", "./src", False, "/app/src"),
        ),
        ({"type": "tmpfs", "target": "/x"}, Mount("tmpfs", "", False, "/x")),
        ({"type": "npipe", "source": "x", "target": "/x"}, Mount("other", "x", False, "/x")),
        (
            {"type": "image", "source": "busybox", "target": "/x"},
            Mount("other", "busybox", False, "/x"),
        ),
    ],
)
def test_mounts_reads_short_and_long_syntax(entry: str | dict[str, Any], expected: Mount) -> None:
    assert mounts({"volumes": [entry]}) == [expected]


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        ("127.0.0.1:${API_PORT:-8000}:8000", ("127.0.0.1", 8000)),
        ("127.0.0.1:8000:8000", ("127.0.0.1", 8000)),
        ("8000:8000", ("", 8000)),
        ("${API_PORT:-8000}:8000", ("", 8000)),
        ("8000", ("", 8000)),
        ("0.0.0.0:8000:8000/tcp", ("0.0.0.0", 8000)),
        ({"host_ip": "127.0.0.1", "target": 8000, "published": "8000"}, ("127.0.0.1", 8000)),
        ({"target": 5432, "published": "5432"}, ("", 5432)),
    ],
)
def test_published_ports_reads_short_and_long_syntax(
    entry: str | dict[str, Any], expected: tuple[str, int]
) -> None:
    assert published_ports({"ports": [entry]}) == [expected]


def test_published_ports_of_a_service_without_ports() -> None:
    assert published_ports({}) == []


Mutation = Callable[[dict[str, Any]], None]


def _svc(model: dict[str, Any], name: str) -> dict[str, Any]:
    service = model["services"][name]
    assert isinstance(service, dict)
    return service


def _set(name: str, key: str, value: Any) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        _svc(model, name)[key] = value

    return mutate


def _drop(name: str, key: str) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        _svc(model, name).pop(key, None)

    return mutate


def _add_secret(name: str, secret: str) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        _svc(model, name).setdefault("secrets", []).append(secret)

    return mutate


def _network(network: str, /, **changes: Any) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        model["networks"].setdefault(network, {}).update(changes)

    return mutate


def _add_volume(name: str, volume: Any) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        _svc(model, name).setdefault("volumes", []).append(volume)

    return mutate


def _healthcheck(name: str, **changes: Any) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        _svc(model, name)["healthcheck"] = {**_svc(model, name)["healthcheck"], **changes}

    return mutate


def _new_service(model: dict[str, Any]) -> None:
    model["services"]["debug"] = copy.deepcopy(_svc(model, "migrate"))


def _drop_service(name: str) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        del model["services"][name]

    return mutate


def _drop_network(name: str) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        del model["networks"][name]

    return mutate


def _top(kind: str, key: str, spec: Any) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        model.setdefault(kind, {})[key] = spec

    return mutate


def _sub(name: str, key: str, **changes: Any) -> Mutation:
    """Merge ``changes`` into the mapping ``services.<name>.<key>``."""

    def mutate(model: dict[str, Any]) -> None:
        _svc(model, name)[key] = {**(_svc(model, name).get(key) or {}), **changes}

    return mutate


def _secret_ref(name: str, ref: dict[str, Any]) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        refs = _svc(model, name)["secrets"]
        _svc(model, name)["secrets"] = [ref if r == ref["source"] else r for r in refs]

    return mutate


def _writable_tools_bind(model: dict[str, Any]) -> None:
    volumes = _svc(model, "postgres")["volumes"]
    _svc(model, "postgres")["volumes"] = [str(v).removesuffix(":ro") for v in volumes]


# One mutation per rule of the policy (OPS-03): each must be reported.


LOCAL_VIOLATIONS: dict[str, tuple[Mutation, str]] = {
    "database volume over the binaries": (
        lambda model: _svc(model, "postgres").update(
            volumes=[
                "pgdata:/usr/local/bin" if str(v).startswith("pgdata:") else v
                for v in _svc(model, "postgres")["volumes"]
            ]
        ),
        "postgres: volume pgdata must go to /var/lib/postgresql/data, got '/usr/local/bin'",
    ),
    "mock volume over the code (long syntax)": (
        _set(
            "webhook-mock", "volumes", [{"type": "volume", "source": "mock-data", "target": "/app"}]
        ),
        "webhook-mock: volume mock-data must go to /data, got '/app'",
    ),
    "string read_only on a writable bind": (
        lambda model: _svc(model, "api-proxy").update(
            volumes=[
                {
                    "type": "bind",
                    "source": "./tools/nginx-api-proxy.conf",
                    "target": "/etc/payments/nginx.conf",
                    "read_only": "yes",
                }
            ]
        ),
        "api-proxy: bind mount of tools/nginx-api-proxy.conf must be read-only",
    ),
    "postgres port": (_set("postgres", "ports", ["127.0.0.1:5432:5432"]), "postgres: must not"),
    "proxy on all interfaces": (
        _set("api-proxy", "ports", ["8000:8000"]),
        "api-proxy: must publish only",
    ),
    "proxy on 0.0.0.0": (
        _set("api-proxy", "ports", ["0.0.0.0:8000:8000"]),
        "api-proxy: must publish only",
    ),
    "second proxy port": (
        _set("api-proxy", "ports", ["127.0.0.1:8000:8000", "127.0.0.1:9000:9000"]),
        "api-proxy: must publish only",
    ),
    "api publishes itself": (
        _set("api", "ports", ["127.0.0.1:8000:8000"]),
        "api: must not publish ports",
    ),
    "no forwarder": (_drop_service("api-proxy"), "api-proxy: missing"),
    "proxy gets api key": (_add_secret("api-proxy", "api_key"), "api-proxy: secrets"),
    "proxy on data": (_set("api-proxy", "networks", ["ingress", "edge", "data"]), "api-proxy: n"),
    "proxy floating image": (_set("api-proxy", "image", "nginx:alpine"), "api-proxy: image"),
    "proxy as nginx user": (_set("api-proxy", "user", "101:101"), "api-proxy: must run as"),
    "proxy before api": (
        _set("api-proxy", "depends_on", {"api": {"condition": "service_started"}}),
        "api-proxy: depends_on",
    ),
    "api on edge": (_set("api", "networks", ["data", "ingress", "edge"]), "api: networks"),
    "smoke on edge": (_set("smoke", "networks", ["ingress", "delivery", "edge"]), "smoke: net"),
    "edge internal": (_network("edge", internal=True), "network edge: must exist"),
    "edge missing": (_drop_network("edge"), "network edge: must exist"),
    "ingress open": (_network("ingress", internal=False), "network ingress: must be internal"),
    "mock port": (_set("webhook-mock", "ports", ["127.0.0.1:8080:8080"]), "webhook-mock"),
    "ingress is an outside network": (
        _network("ingress", external=True, name="bridge"),
        "network ingress: must not set external",
    ),
    "ingress renamed": (
        _network("ingress", name="open-net"),
        "network ingress: name must be unset",
    ),
    "network driver_opts": (
        _network("data", driver_opts={"com.docker.network.bridge.enable_icc": "true"}),
        "network data: must not set driver_opts",
    ),
    "network driver": (_network("edge", driver="macvlan"), "network edge: must not set driver"),
    "top-level configs": (
        _top("configs", "sock", {"file": "/var/run/docker.sock"}),
        "top level: must not set configs",
    ),
    "service configs": (_set("api", "configs", ["sock"]), "api: must not set configs"),
    "secret from home": (
        _top("secrets", "api_key", {"file": "~/.ssh/id_ed25519"}),
        "secret api_key: file must be ./.secrets/api_key",
    ),
    "secret from the test directory": (
        _top("secrets", "api_key", {"file": "./.secrets-test/api_key"}),
        "secret api_key: file must be ./.secrets/api_key",
    ),
    "secret from another file": (
        _top("secrets", "api_key", {"file": "./.secrets/webhook_key"}),
        "secret api_key: file must be",
    ),
    "secret from the environment": (
        _top("secrets", "api_key", {"environment": "API_KEY"}),
        "secret api_key: only a file",
    ),
    "external secret": (_top("secrets", "api_key", {"external": True}), "secret api_key: only"),
    "secret renamed": (
        _top("secrets", "api_key", {"file": "./.secrets/api_key", "name": "shared_api_key"}),
        "secret api_key: name must be unset",
    ),
    "volume renamed": (_top("volumes", "pgdata", {"name": "other_pgdata"}), "volume pgdata: name"),
    "env_file": (_set("api", "env_file", ["~/.aws/credentials"]), "api: must not set env_file"),
    "sysctls": (_set("api", "sysctls", {"net.ipv4.ip_forward": 1}), "api: must not set sysctls"),
    "external_links": (_set("api", "external_links", ["db"]), "api: must not set external_links"),
    "build ssh": (
        _set("migrate", "build", {"context": ".", "target": "runtime", "ssh": ["default"]}),
        "migrate: build: must not set ssh",
    ),
    "build network": (
        _set("qa", "build", {"context": ".", "target": "qa", "network": "host"}),
        "qa: build: must not set network",
    ),
    "root user": (_set("api", "user", "0:0"), "api: must run as"),
    "no user": (_drop("consumer", "user"), "consumer: must run as"),
    "writable root": (_set("migrate", "read_only", False), "migrate: root filesystem"),
    "capabilities kept": (_drop("api", "cap_drop"), "api: must drop all"),
    "capability added": (_set("api", "cap_add", ["NET_ADMIN"]), "api: must not set cap_add"),
    "new privileges": (_set("api", "security_opt", []), "api: needs no-new-privileges"),
    "privileged": (_set("consumer", "privileged", True), "consumer: must not set privileged"),
    "host network": (_set("api", "network_mode", "host"), "api: must not set network_mode"),
    "container network": (
        _set("api", "network_mode", "service:postgres"),
        "api: must not set network_mode",
    ),
    "host pid": (_set("api", "pid", "host"), "api: must not set pid"),
    "shared pid": (_set("api", "pid", "container:payments-postgres-1"), "api: must not set pid"),
    "host ipc": (_set("consumer", "ipc", "host"), "consumer: must not set ipc"),
    "host uts": (_set("api", "uts", "host"), "api: must not set uts"),
    "host cgroup": (_set("api", "cgroup", "host"), "api: must not set cgroup"),
    "host userns": (_set("api", "userns_mode", "host"), "api: must not set userns_mode"),
    "devices": (_set("api", "devices", ["/dev/kmsg:/dev/kmsg"]), "api: must not set devices"),
    "device rules": (_set("api", "device_cgroup_rules", ["c 1:3 mr"]), "device_cgroup_rules"),
    "root group": (_set("consumer", "group_add", ["0"]), "consumer: must not set group_add"),
    "volumes_from": (_set("api", "volumes_from", ["postgres"]), "api: must not set volumes_from"),
    "other runtime": (_set("api", "runtime", "runc-debug"), "api: must not set runtime"),
    "seccomp off": (
        _set("api", "security_opt", ["no-new-privileges:true", "seccomp:unconfined"]),
        "api: security_opt beyond",
    ),
    "apparmor off": (
        _set("postgres", "security_opt", ["no-new-privileges:true", "apparmor=unconfined"]),
        "postgres: security_opt beyond",
    ),
    "selinux off": (
        _set("qa", "security_opt", ["no-new-privileges:true", "label:disable"]),
        "qa: security_opt beyond",
    ),
    "ssh keys": (_add_volume("qa", "~/.ssh:/home/app/.ssh:ro"), "qa: bind mount of '~/.ssh'"),
    "home directory": (_add_volume("api", "${HOME}:/h:ro"), "api: bind mount of '${HOME}'"),
    "host root": (_add_volume("consumer", "/:/host:ro"), "consumer: bind mount of '/'"),
    "host root long": (
        _add_volume("consumer", {"type": "bind", "source": "/", "target": "/h", "read_only": True}),
        "consumer: bind mount of '/'",
    ),
    "var run": (_add_volume("api", "/var/run:/var/run"), "api: bind mount of '/var/run'"),
    "parent directory": (_add_volume("qa", "./..:/up:ro"), "qa: bind mount of './..'"),
    "secrets directory": (_add_volume("api", "./.secrets:/s:ro"), "bind mount of './.secrets'"),
    "source tree": (_add_volume("api", "./src:/app/src:ro"), "api: bind mount of './src'"),
    "tools of another service": (
        _add_volume("api", "./tools/pg_hba.conf:/x:ro"),
        "api: bind mount of './tools/pg_hba.conf'",
    ),
    "writable tools bind": (_writable_tools_bind, "postgres: bind mount of tools/init-db.sh must"),
    "hba file over the init script": (
        _set("postgres", "volumes", ["./tools/pg_hba.conf:/docker-entrypoint-initdb.d/x.sh:ro"]),
        "postgres: bind mount of tools/pg_hba.conf must go to /etc/postgresql/pg_hba.conf",
    ),
    "artifacts over the secrets": (
        _set("qa", "volumes", ["./artifacts:/run/secrets"]),
        "qa: bind mount of artifacts must go to /app/artifacts, got '/run/secrets'",
    ),
    "foreign volume": (_add_volume("api", "pgdata:/pg"), "api: volume 'pgdata' is not allowed"),
    "volume over a host path": (
        lambda model: model["volumes"].update(
            pgdata={"driver_opts": {"type": "none", "o": "bind", "device": "/"}}
        ),
        "volume pgdata: must not set",
    ),
    "external volume": (
        lambda model: model["volumes"].update(pgdata={"external": True}),
        "volume pgdata: must not set",
    ),
    "undeclared volume": (
        _set("webhook-mock", "volumes", ["other-data:/data"]),
        "webhook-mock: volume 'other-data'",
    ),
    "anonymous volume": (_add_volume("api", "/cache"), "api: anonymous mounts are not allowed"),
    "image mount": (
        _add_volume("api", {"type": "image", "source": "busybox", "target": "/bb"}),
        "api: other mounts are not allowed",
    ),
    "docker socket": (
        _set("qa", "volumes", ["/var/run/docker.sock:/var/run/docker.sock"]),
        "qa: must not mount the Docker socket",
    ),
    "docker socket long": (
        _set("qa", "volumes", [{"type": "bind", "source": "/run/docker.sock", "target": "/s"}]),
        "qa: must not mount the Docker socket",
    ),
    "no tmpfs": (_drop("api", "tmpfs"), "api: needs a tmpfs on /tmp"),
    "no memory limit": (_drop("api", "mem_limit"), "api: needs mem_limit"),
    "no pids limit": (_set("api", "pids_limit", -1), "api: needs pids_limit"),
    "mock on data": (_set("webhook-mock", "networks", ["delivery", "data"]), "webhook-mock: net"),
    "api on delivery": (_set("api", "networks", ["data", "ingress", "delivery"]), "api: networks"),
    "api with egress": (_set("api", "networks", ["data", "ingress", "egress"]), "api: networks"),
    "postgres on ingress": (_set("postgres", "networks", ["data", "ingress"]), "postgres: net"),
    "data not internal": (_network("data", internal=False), "network data: must be internal"),
    "delivery open": (_network("delivery", internal="${X:-false}"), "network delivery"),
    "egress open": (_network("egress", internal=False), "network egress: internal must be true or"),
    "api gets broker password": (_add_secret("api", "amqp_password"), "api: secrets"),
    "api gets signing key": (_add_secret("api", "webhook_key"), "api: secrets"),
    "worker gets api key": (_add_secret("consumer", "api_key"), "consumer: secrets"),
    "mock gets db password": (_add_secret("webhook-mock", "db_api_password"), "webhook-mock"),
    "migrate gets admin": (_add_secret("migrate", "db_admin_password"), "migrate: secrets"),
    "worker misses key": (_set("consumer", "secrets", ["db_worker_password"]), "consumer: sec"),
    "unknown service": (_new_service, "debug: unexpected service"),
    "migrate restarts": (_set("migrate", "restart", "unless-stopped"), "migrate: one-shot"),
    "api restart": (_set("api", "restart", "always"), "api: restart must be unless-stopped"),
    "no grace": (_drop("consumer", "stop_grace_period"), "consumer: stop_grace_period"),
    "no healthcheck": (_drop("rabbitmq", "healthcheck"), "rabbitmq: needs an enabled health"),
    "healthcheck disabled": (_healthcheck("api", disable=True), "api: needs an enabled health"),
    "healthcheck NONE": (_healthcheck("consumer", test=["NONE"]), "consumer: needs an enabled"),
    "healthcheck none string": (_healthcheck("postgres", test="none"), "postgres: needs an en"),
    "healthcheck empty": (_healthcheck("api-proxy", test=[]), "api-proxy: needs an enabled"),
    "floating image": (_set("postgres", "image", "postgres:17"), "postgres: image must be"),
    "api needs broker": (
        _set(
            "api",
            "depends_on",
            {
                "migrate": {"condition": "service_completed_successfully"},
                "rabbitmq": {"condition": "service_healthy"},
            },
        ),
        "api: depends_on",
    ),
    "api starts early": (
        _set("api", "depends_on", {"migrate": {"condition": "service_started"}}),
        "api: depends_on",
    ),
    "short depends_on": (_set("consumer", "depends_on", ["migrate", "rabbitmq"]), "consumer: dep"),
    # Allowlists: any key the committed files do not use is reported, whatever it does.
    "use_api_socket": (_set("api", "use_api_socket", True), "api: must not set use_api_socket"),
    "post_start hook": (
        _set("api", "post_start", [{"command": "sh -c id", "user": "root", "privileged": True}]),
        "api: must not set post_start",
    ),
    "pre_stop hook": (_set("consumer", "pre_stop", [{"command": "id"}]), "must not set pre_stop"),
    "gpus": (_set("qa", "gpus", "all"), "qa: must not set gpus"),
    "provider": (_set("api", "provider", {"type": "model"}), "api: must not set provider"),
    "deploy devices": (
        _set(
            "api",
            "deploy",
            {"resources": {"reservations": {"devices": [{"capabilities": ["gpu"]}]}}},
        ),
        "api: must not set deploy",
    ),
    "extends": (_set("api", "extends", {"file": "other.yaml", "service": "x"}), "must not set ext"),
    "links": (_set("api", "links", ["postgres"]), "api: must not set links"),
    "extra_hosts": (_set("api", "extra_hosts", ["host.docker.internal:host-gateway"]), "extra_h"),
    "dns": (_set("api", "dns", ["1.1.1.1"]), "api: must not set dns"),
    "dns_search": (_set("api", "dns_search", ["corp"]), "api: must not set dns_search"),
    "mac_address": (_set("api", "mac_address", "02:42:ac:11:00:02"), "must not set mac_address"),
    "hostname on api": (_set("api", "hostname", "db"), "api: must not set hostname"),
    "domainname": (_set("rabbitmq", "domainname", "corp"), "rabbitmq: must not set domainname"),
    "ulimits on api": (_set("api", "ulimits", {"nofile": 1}), "api: must not set ulimits"),
    "other ulimit": (_sub("rabbitmq", "ulimits", memlock=-1), "rabbitmq: ulimits: must not set"),
    "shm_size on api": (_set("api", "shm_size", "1g"), "api: must not set shm_size"),
    "oom_score_adj": (_set("api", "oom_score_adj", -1000), "api: must not set oom_score_adj"),
    "oom_kill_disable": (_set("api", "oom_kill_disable", True), "must not set oom_kill_disable"),
    "healthcheck option": (_sub("api", "healthcheck", foo=1), "api: healthcheck: must not set"),
    "depends_on option": (
        _set(
            "api",
            "depends_on",
            {"migrate": {"condition": "service_completed_successfully", "restart": True}},
        ),
        "api: depends_on migrate: must not set restart",
    ),
    "build additional_contexts": (
        _sub("migrate", "build", additional_contexts={"home": "/home"}),
        "migrate: build: must not set additional_contexts",
    ),
    "build context /": (_sub("migrate", "build", context="/"), "migrate: build context must be"),
    "build context parent": (_sub("qa", "build", context=".."), "qa: build context must be"),
    "build dockerfile_inline": (
        _sub("qa", "build", dockerfile_inline="FROM scratch"),
        "qa: build: must not set dockerfile_inline",
    ),
    "build privileged": (_sub("qa", "build", privileged=True), "qa: build: must not set priv"),
    "build extra_hosts": (_sub("qa", "build", extra_hosts=["x:1.2.3.4"]), "qa: build: must not"),
    "build args": (_sub("migrate", "build", args={"PYTHON_IMAGE": "evil"}), "build: must not"),
    "build entitlements": (_sub("qa", "build", entitlements=["network.host"]), "build: must not"),
    "other dockerfile": (_sub("qa", "build", dockerfile="Dockerfile.dev"), "qa: build must use"),
    "other target": (_sub("smoke", "build", target="runtime"), "smoke: build target must be qa"),
    "proxy builds": (
        _set("api-proxy", "build", {"context": ".", "target": "runtime"}),
        "api-proxy: must not build",
    ),
    "network alias": (
        _set("api", "networks", {"data": {"aliases": ["postgres"]}, "ingress": None}),
        "api: network data must be attached without options",
    ),
    "fixed address": (
        _set("api-proxy", "networks", {"ingress": {}, "edge": {"ipv4_address": "172.30.0.2"}}),
        "api-proxy: network edge must be attached without options",
    ),
    "network ipam": (_network("data", ipam={"config": [{"subnet": "10.0.0.0/8"}]}), "ipam"),
    "network ipv6": (_network("data", enable_ipv6=True), "network data: must not set enable_ipv6"),
    "attachable": (_network("ingress", attachable=True), "network ingress: must not set attach"),
    "network labels": (_network("edge", labels={"a": "b"}), "network edge: must not set labels"),
    "internal by default only": (
        _network("data", internal="${DATA_INTERNAL:-true}"),
        "network data: must be internal (literal true)",
    ),
    "egress other variable": (
        _network("egress", internal="${OPEN:-true}"),
        "network egress: internal must be true or",
    ),
    "edge maybe internal": (_network("edge", internal="${X:-false}"), "network edge: must exist"),
    "extra network": (_network("debug"), "network debug: not part of the local stack"),
    "include": (
        lambda model: model.update(include=["other.yaml"]),
        "top level: must not set include",
    ),
    "models": (lambda model: model.update(models={"m": {}}), "top level: must not set models"),
    "unknown profile": (_set("qa", "profiles", ["debug"]), "qa: profiles must be within"),
    "api without init": (_drop("api", "init"), "api: needs init: true"),
    "consumer init off": (_set("consumer", "init", False), "consumer: needs init: true"),
    "migrate without init": (_drop("migrate", "init"), "migrate: needs init: true"),
    "extra tmpfs": (
        lambda model: _svc(model, "api")["tmpfs"].append("/app:rw,noexec,nosuid"),
        "api: tmpfs on /app is not allowed",
    ),
    "executable tmpfs": (
        _set("api", "tmpfs", [f"{TMP}:rw,exec,nosuid,size=64m"]),
        "api: tmpfs /tmp needs noexec,nosuid",
    ),
    "tmpfs without nosuid": (
        _set("consumer", "tmpfs", [f"{TMP}:rw,noexec,size=64m"]),
        "consumer: tmpfs /tmp needs noexec,nosuid",
    ),
    "tmpfs as a volume": (
        _add_volume("api", {"type": "tmpfs", "target": "/srv"}),
        "api: tmpfs mounts are not allowed",
    ),
    "secret mode": (
        _secret_ref("api", {"source": "api_key", "mode": 0o444}),
        "api: secret api_key: must not set mode",
    ),
    "secret owner": (
        _secret_ref("consumer", {"source": "webhook_key", "uid": "0", "gid": "0"}),
        "consumer: secret webhook_key: must not set gid",
    ),
    "secret moved": (
        _secret_ref("api", {"source": "api_key", "target": "/app/src/payments/key"}),
        "api: secret api_key must stay at /run/secrets/api_key",
    ),
    "bind propagation": (
        _add_volume(
            "qa",
            {
                "type": "bind",
                "source": "./artifacts",
                "target": "/x",
                "bind": {"propagation": "rshared"},
            },
        ),
        "qa: bind options: must not set propagation",
    ),
    "volume nocopy": (
        _set(
            "webhook-mock",
            "volumes",
            [
                {
                    "type": "volume",
                    "source": "mock-data",
                    "target": "/data",
                    "volume": {"subpath": "x"},
                }
            ],
        ),
        "webhook-mock: volume options: must not set subpath",
    ),
    "relabel option": (
        _set("qa", "volumes", ["./artifacts:/app/artifacts:rw,z"]),
        "qa: volume options beyond ro/rw",
    ),
    "api with the diagnostics password": (
        _set("api", "secrets", ["api_key", "db_api_password", "db_diag_password"]),
        "api: secrets",
    ),
    "postgres without the diagnostics role": (
        _set(
            "postgres",
            "secrets",
            ["db_admin_password", "db_migrator_password", "db_api_password", "db_worker_password"],
        ),
        "postgres: secrets",
    ),
}


@pytest.mark.parametrize("case", sorted(LOCAL_VIOLATIONS))
def test_local_policy_catches(case: str, local: dict[str, Any]) -> None:
    mutate, expected = LOCAL_VIOLATIONS[case]
    model = copy.deepcopy(local)
    mutate(model)
    problems = check_stack(model, "local")
    assert any(expected in problem for problem in problems), problems


TEST_VIOLATIONS: dict[str, tuple[Mutation, str]] = {
    "egress present": (
        _network("egress", internal=True),
        "network egress: not part of the test stack",
    ),
    "edge present": (_network("edge"), "network edge: not part of the test stack"),
    "local secrets": (
        _top("secrets", "db_test_password", {"file": "./.secrets/db_test_password"}),
        "secret db_test_password: file must be ./.secrets-test/db_test_password",
    ),
    "forwarder": (
        lambda model: model["services"].update(api_proxy=copy.deepcopy(_svc(model, "api"))),
        "api_proxy: unexpected service",
    ),
    "test definitions swapped": (
        lambda model: _svc(model, "rabbitmq").update(
            volumes=[
                str(v).replace("definitions-test.json", "definitions.json")
                for v in _svc(model, "rabbitmq")["volumes"]
            ]
        ),
        "rabbitmq: bind mount of './tools/rabbitmq-definitions.json'",
    ),
    "ingress open": (_network("ingress", internal=False), "network ingress: must be internal"),
    "api port": (_set("api", "ports", ["127.0.0.1:8000:8000"]), "api: must not publish"),
    "consumer on egress": (
        _set("consumer", "networks", ["data", "delivery", "egress"]),
        "consumer: networks",
    ),
    "qa without test role": (_set("qa", "secrets", ["api_key"]), "qa: secrets"),
    "diagnostics role in the test stack": (
        _set(
            "consumer",
            "secrets",
            ["webhook_key", "db_worker_password", "db_diag_password", "amqp_password"],
        ),
        "consumer: secrets",
    ),
    "postgres without test role": (
        _set(
            "postgres",
            "secrets",
            ["db_admin_password", "db_migrator_password", "db_api_password", "db_worker_password"],
        ),
        "postgres: secrets",
    ),
}


DEV_VIOLATIONS: dict[str, tuple[Mutation, str]] = {
    "postgres on every interface": (
        _set("postgres", "ports", ["5432:5432"]),
        "postgres: must publish only [('127.0.0.1', 5432)]",
    ),
    "amqp published": (
        _set("rabbitmq", "ports", ["127.0.0.1:5672:5672"]),
        "rabbitmq: must publish only [('127.0.0.1', 15672)]",
    ),
    "api published": (_set("api", "ports", ["127.0.0.1:8000:8000"]), "api: must not publish"),
    "api on dev-host": (_set("api", "networks", ["data", "ingress", "dev-host"]), "api: networks"),
    "dev-host internal": (
        _network("dev-host", internal=True),
        "network dev-host: must exist and not be internal",
    ),
    "writable src": (
        _set("api", "volumes", ["./src:/app/src"]),
        "api: bind mount of src must be read-only",
    ),
    "src over the secrets": (
        _set("api", "volumes", ["./src:/run/secrets:ro"]),
        "api: bind mount of src must go to /app/src, got '/run/secrets'",
    ),
    "tests over the code": (
        _set("qa", "volumes", ["./artifacts:/app/artifacts", "./tests:/app/src:ro"]),
        "qa: bind mount of tests must go to /app/tests, got '/app/src'",
    ),
    "migrations over the entrypoint": (
        _set("migrate", "volumes", ["./migrations:/usr/local/bin:ro"]),
        "migrate: bind mount of migrations must go to /app/migrations",
    ),
    "writable migrate root": (
        _set("migrate", "read_only", False),
        "migrate: root filesystem must be read-only",
    ),
    "consumer gets the tests": (
        _set("consumer", "volumes", ["./src:/app/src:ro", "./tests:/app/tests:ro"]),
        "consumer: bind mount of './tests' is not allowed",
    ),
    "writable mock root": (
        _set("webhook-mock", "read_only", False),
        "webhook-mock: root filesystem must be read-only",
    ),
    "writable postgres root": (
        _set("postgres", "read_only", False),
        "postgres: root filesystem must be read-only",
    ),
    "consumer without the diagnostics password": (
        _set("consumer", "secrets", ["webhook_key", "db_worker_password", "amqp_password"]),
        "consumer: secrets",
    ),
    "privileged api": (_set("api", "privileged", True), "api: must not set privileged"),
}


@pytest.mark.parametrize("case", sorted(DEV_VIOLATIONS))
def test_dev_policy_catches(case: str, dev: dict[str, Any]) -> None:
    mutate, expected = DEV_VIOLATIONS[case]
    model = copy.deepcopy(dev)
    mutate(model)
    problems = check_stack(model, "dev")
    assert any(expected in problem for problem in problems), problems


@pytest.mark.parametrize("case", sorted(TEST_VIOLATIONS))
def test_test_policy_catches(case: str, test_stack: dict[str, Any]) -> None:
    mutate, expected = TEST_VIOLATIONS[case]
    model = copy.deepcopy(test_stack)
    mutate(model)
    problems = check_stack(model, "test")
    assert any(expected in problem for problem in problems), problems


def test_local_stack_needs_an_egress_network(local: dict[str, Any]) -> None:
    model = copy.deepcopy(local)
    del model["networks"]["egress"]
    assert "network egress: missing" in check_stack(model, "local")


def test_empty_model_reports_missing_networks() -> None:
    problems = check_stack({}, "test")
    assert "network data: must be internal (literal true)" in problems
    assert "network ingress: must be internal (literal true)" in problems
    assert "api-proxy: missing, nothing publishes the API" in check_stack({}, "local")


def _extra_bootstrap_service(model: dict[str, Any]) -> None:
    model["services"]["shell"] = copy.deepcopy(_svc(model, "bootstrap"))


BOOTSTRAP_VIOLATIONS: dict[str, tuple[Mutation, str]] = {
    "network": (_set("bootstrap", "network_mode", "bridge"), "bootstrap: needs network_mode"),
    "writable": (_set("bootstrap-test", "read_only", False), "bootstrap-test: root filesystem"),
    "caps kept": (_drop("bootstrap", "cap_drop"), "bootstrap: must drop all"),
    "extra cap": (_set("bootstrap", "cap_add", ["CHOWN", "DAC_OVERRIDE"]), "may add only"),
    "new privileges": (_set("bootstrap", "security_opt", []), "needs no-new-privileges"),
    "secret": (_set("bootstrap", "secrets", ["api_key"]), "bootstrap: must not set secrets"),
    "port": (_set("bootstrap-test", "ports", ["8000"]), "bootstrap-test: must not set ports"),
    "extra service": (_extra_bootstrap_service, "unexpected services"),
    "secrets elsewhere": (
        _set("bootstrap", "volumes", [{"type": "bind", "source": "./.secrets", "target": "/srv"}]),
        "bootstrap: the only mount must be the bind of ./.secrets at /secrets",
    ),
    "privileged": (_set("bootstrap", "privileged", True), "bootstrap: must not set privileged"),
    "host pid": (_set("bootstrap", "pid", "host"), "bootstrap: must not set pid"),
    "devices": (_set("bootstrap-test", "devices", ["/dev/mem"]), "must not set devices"),
    "root group": (_set("bootstrap", "group_add", ["0"]), "bootstrap: must not set group_add"),
    "seccomp off": (
        _set("bootstrap", "security_opt", ["no-new-privileges:true", "seccomp=unconfined"]),
        "bootstrap: security_opt beyond",
    ),
    "user override": (_set("bootstrap", "user", "0:0"), "bootstrap: must not set user"),
    "no memory limit": (_drop("bootstrap", "mem_limit"), "bootstrap: needs mem_limit"),
    "no pids limit": (_drop("bootstrap-test", "pids_limit"), "bootstrap-test: needs pids_limit"),
    "docker socket": (
        _add_volume("bootstrap", "/var/run/docker.sock:/var/run/docker.sock"),
        "bootstrap: must not mount the Docker socket",
    ),
    "extra volume": (
        _add_volume("bootstrap", "./tools:/tools:ro"),
        "bootstrap: the only mount must be the bind of ./.secrets",
    ),
    "home instead of secrets": (
        _set("bootstrap", "volumes", ["~/:/secrets"]),
        "bootstrap: the only mount must be the bind of ./.secrets",
    ),
    "named volume": (
        _set("bootstrap-test", "volumes", ["secrets:/secrets", "./artifacts:/artifacts"]),
        "bootstrap-test: the mounts must be exactly the binds of ./.secrets-test at /secrets, "
        "./artifacts at /artifacts",
    ),
    "directories swapped": (
        _set("bootstrap-test", "volumes", ["./.secrets:/secrets", "./artifacts:/artifacts"]),
        "bootstrap-test: the mounts must be exactly the binds of ./.secrets-test at /secrets, "
        "./artifacts at /artifacts",
    ),
    "no run directory": (
        _set("bootstrap-test", "volumes", ["./.secrets-test:/secrets"]),
        "bootstrap-test: the mounts must be exactly the binds of ./.secrets-test at /secrets, "
        "./artifacts at /artifacts",
    ),
    "run directory first": (
        _set("bootstrap-test", "volumes", ["./artifacts:/artifacts", "./.secrets-test:/secrets"]),
        "bootstrap-test: the mounts must be exactly",
    ),
    "run directory elsewhere": (
        _set("bootstrap-test", "volumes", ["./.secrets-test:/secrets", "./out:/artifacts"]),
        "bootstrap-test: the mounts must be exactly",
    ),
    "extra mount of the test stack": (
        _add_volume("bootstrap-test", "./tools:/tools:ro"),
        "bootstrap-test: the mounts must be exactly",
    ),
    "no mount": (_drop("bootstrap", "volumes"), "bootstrap: the only mount must be"),
    "joins a network": (
        _set("bootstrap", "networks", ["default"]),
        "bootstrap: must not set networks",
    ),
    "service configs": (_set("bootstrap-test", "configs", ["k"]), "must not set configs"),
    "top-level configs": (
        _top("configs", "k", {"file": "/etc/shadow"}),
        "top level: must not set configs",
    ),
    "top-level network": (_top("networks", "open", {}), "top level: must not set networks"),
    "top-level secrets": (
        _top("secrets", "k", {"file": "./.secrets/api_key"}),
        "top level: must not set secrets",
    ),
    "env_file": (_set("bootstrap", "env_file", [".env"]), "bootstrap: must not set env_file"),
    "use_api_socket": (_set("bootstrap", "use_api_socket", True), "must not set use_api_socket"),
    "post_start": (_set("bootstrap", "post_start", [{"command": "id"}]), "must not set post_start"),
    "build context /": (_sub("bootstrap", "build", context="/"), "bootstrap: build context"),
    "build additional_contexts": (
        _sub("bootstrap-test", "build", additional_contexts={"h": "/home"}),
        "bootstrap-test: build: must not set additional_contexts",
    ),
    "other target": (_sub("bootstrap", "build", target="qa"), "build target must be bootstrap"),
    "include": (lambda model: model.update(include=["x.yaml"]), "top level: must not set include"),
}


@pytest.mark.parametrize("case", sorted(BOOTSTRAP_VIOLATIONS))
def test_bootstrap_policy_catches(case: str, bootstrap_model: dict[str, Any]) -> None:
    mutate, expected = BOOTSTRAP_VIOLATIONS[case]
    model = copy.deepcopy(bootstrap_model)
    mutate(model)
    problems = check_bootstrap(model)
    assert any(expected in problem for problem in problems), problems


@pytest.mark.parametrize(
    ("kind", "file", "code"),
    [
        ("local", "compose.yaml", 0),
        ("test", "compose.test.yaml", 0),
        ("test", "compose.yaml", 1),
        ("dev", "compose.yaml", 1),
    ],
)
def test_main_reads_a_model_from_stdin(
    kind: str,
    file: str,
    code: int,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(_load(file))))
    assert compose_policy.main([kind]) == code
    out = capsys.readouterr().out
    assert (out == "") == (code == 0)
    assert all(line.startswith("policy: ") for line in out.splitlines())


def test_main_checks_the_bootstrap_file(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(_load("compose.bootstrap.yaml"))))
    assert compose_policy.main(["bootstrap"]) == 0


def _resolve(model: dict[str, Any], root: str, project: str) -> dict[str, Any]:
    """What `docker compose config` makes of the raw file: absolute bind and secret sources,
    project-scoped names of networks, volumes and secrets."""
    resolved = copy.deepcopy(model)
    resolved["name"] = project
    for service in resolved["services"].values():
        service["volumes"] = [
            f"{root}/{v[2:]}" if isinstance(v, str) and v.startswith("./") else v
            for v in service.get("volumes", [])
        ]
    for kind in ("networks", "volumes", "secrets"):
        for key in resolved.get(kind) or {}:
            spec = resolved[kind][key] or {}
            spec["name"] = f"{project}_{key}"
            if "file" in spec:
                spec["file"] = f"{root}/{spec['file'][2:]}"
            resolved[kind][key] = spec
    return resolved


def test_resolved_model_is_checked_against_the_project(local: dict[str, Any]) -> None:
    root = "/srv/payments"
    model = _resolve(local, root, "stackcheck")
    assert check_stack(model, "local", root) == []
    assert any("bind mount of '/srv/payments/tools" in p for p in check_stack(model, "local"))
    assert any("not allowed" in p for p in check_stack(model, "local", "/srv/other"))
    sneaky = copy.deepcopy(model)
    _svc(sneaky, "api")["volumes"] = [f"{root}/tools/../.secrets:/s:ro"]
    assert any("api: bind mount" in p for p in check_stack(sneaky, "local", root))


@pytest.mark.parametrize(
    ("kind", "key", "change", "expected"),
    [
        ("networks", "ingress", {"name": "bridge"}, "network ingress: name must be stackcheck_"),
        ("networks", "edge", {"name": "payments_edge"}, "network edge: name must be stackcheck_"),
        ("volumes", "pgdata", {"name": "payments_pgdata"}, "volume pgdata: name must be"),
        ("secrets", "api_key", {"file": "/home/u/.ssh/id_rsa"}, "secret api_key: file must be"),
        ("secrets", "api_key", {"file": "/srv/payments/.secrets/../x"}, "secret api_key: file"),
    ],
)
def test_resolved_model_keeps_resources_inside_the_project(
    kind: str, key: str, change: dict[str, Any], expected: str, local: dict[str, Any]
) -> None:
    model = _resolve(local, "/srv/payments", "stackcheck")
    model[kind][key].update(change)
    problems = check_stack(model, "local", "/srv/payments")
    assert any(expected in problem for problem in problems), problems


def test_main_takes_the_project_directory(monkeypatch: pytest.MonkeyPatch) -> None:
    model = _load("compose.bootstrap.yaml")
    for service in model["services"].values():
        for volume in service["volumes"]:
            volume["source"] = "/srv/payments/" + volume["source"].removeprefix("./")
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(model)))
    assert compose_policy.main(["bootstrap", "/srv/payments"]) == 0
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(model)))
    assert compose_policy.main(["bootstrap"]) == 1


@pytest.mark.parametrize("argv", [[], ["prod"], ["local", "/srv", "extra"]])
def test_main_rejects_bad_usage(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    assert compose_policy.main(argv) == 2
    assert "usage" in capsys.readouterr().err
