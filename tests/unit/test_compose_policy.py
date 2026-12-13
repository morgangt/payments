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
from tools.compose_policy import Mount, check_bootstrap, check_stack, mounts, published_ports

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


def test_local_stack_follows_the_policy(local: dict[str, Any]) -> None:
    assert check_stack(local, "local") == []


def test_test_stack_follows_the_policy(test_stack: dict[str, Any]) -> None:
    assert check_stack(test_stack, "test") == []


def test_bootstrap_follows_the_policy(bootstrap_model: dict[str, Any]) -> None:
    assert check_bootstrap(bootstrap_model) == []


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
        ("pgdata:/var/lib/postgresql/data", Mount("volume", "pgdata", False)),
        ("./tools/a.conf:/etc/a.conf:ro", Mount("bind", "./tools/a.conf", True)),
        ("./artifacts:/app/artifacts:rw,z", Mount("bind", "./artifacts", False)),
        ("~/.ssh:/root/.ssh:ro", Mount("bind", "~/.ssh", True)),
        ("${HOME}:/h", Mount("bind", "${HOME}", False)),
        ("/:/host", Mount("bind", "/", False)),
        ("/data", Mount("anonymous", "", False)),
        ({"type": "volume", "target": "/x"}, Mount("anonymous", "", False)),
        ({"type": "volume", "source": "v", "target": "/x"}, Mount("volume", "v", False)),
        (
            {"type": "bind", "source": "/srv/p/tools/x", "target": "/x", "read_only": True},
            Mount("bind", "/srv/p/tools/x", True),
        ),
        ({"type": "tmpfs", "target": "/x"}, Mount("tmpfs", "", False)),
        ({"type": "npipe", "source": "x", "target": "/x"}, Mount("other", "x", False)),
        ({"type": "image", "source": "busybox", "target": "/x"}, Mount("other", "busybox", False)),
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


def _network(name: str, **changes: Any) -> Mutation:
    def mutate(model: dict[str, Any]) -> None:
        model["networks"].setdefault(name, {}).update(changes)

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


def _writable_tools_bind(model: dict[str, Any]) -> None:
    volumes = _svc(model, "postgres")["volumes"]
    _svc(model, "postgres")["volumes"] = [str(v).removesuffix(":ro") for v in volumes]


# One mutation per rule of the policy (OPS-03): each must be reported.


LOCAL_VIOLATIONS: dict[str, tuple[Mutation, str]] = {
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
    "root user": (_set("api", "user", "0:0"), "api: must run as"),
    "no user": (_drop("consumer", "user"), "consumer: must run as"),
    "writable root": (_set("migrate", "read_only", False), "migrate: root filesystem"),
    "capabilities kept": (_drop("api", "cap_drop"), "api: must drop all"),
    "capability added": (_set("api", "cap_add", ["NET_ADMIN"]), "api: must not add"),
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
    "foreign volume": (_add_volume("api", "pgdata:/pg"), "api: volume 'pgdata' is not allowed"),
    "volume over a host path": (
        lambda model: model["volumes"].update(
            pgdata={"driver_opts": {"type": "none", "o": "bind", "device": "/"}}
        ),
        "volume pgdata: only plain local volumes",
    ),
    "external volume": (
        lambda model: model["volumes"].update(pgdata={"external": True}),
        "volume pgdata: only plain local volumes",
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
    "egress open": (_network("egress", internal=False), "network egress: must be internal"),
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
}


@pytest.mark.parametrize("case", sorted(LOCAL_VIOLATIONS))
def test_local_policy_catches(case: str, local: dict[str, Any]) -> None:
    mutate, expected = LOCAL_VIOLATIONS[case]
    model = copy.deepcopy(local)
    mutate(model)
    problems = check_stack(model, "local")
    assert any(expected in problem for problem in problems), problems


TEST_VIOLATIONS: dict[str, tuple[Mutation, str]] = {
    "egress present": (_network("egress", internal=True), "egress: must not exist"),
    "edge present": (_network("edge"), "network edge: must not exist"),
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
    "postgres without test role": (
        _set(
            "postgres",
            "secrets",
            ["db_admin_password", "db_migrator_password", "db_api_password", "db_worker_password"],
        ),
        "postgres: secrets",
    ),
}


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
    assert "network data: must be internal" in problems
    assert "network ingress: must be internal" in problems
    assert "api-proxy: missing, nothing publishes the API" in check_stack({}, "local")


def _extra_bootstrap_service(model: dict[str, Any]) -> None:
    model["services"]["shell"] = copy.deepcopy(_svc(model, "bootstrap"))


BOOTSTRAP_VIOLATIONS: dict[str, tuple[Mutation, str]] = {
    "network": (_set("bootstrap", "network_mode", "bridge"), "bootstrap: needs network_mode"),
    "writable": (_set("bootstrap-test", "read_only", False), "bootstrap-test: root filesystem"),
    "caps kept": (_drop("bootstrap", "cap_drop"), "bootstrap: must drop all"),
    "extra cap": (_set("bootstrap", "cap_add", ["CHOWN", "DAC_OVERRIDE"]), "may add only"),
    "new privileges": (_set("bootstrap", "security_opt", []), "needs no-new-privileges"),
    "secret": (_set("bootstrap", "secrets", ["api_key"]), "must have no secrets"),
    "port": (_set("bootstrap-test", "ports", ["8000"]), "must have no secrets and no ports"),
    "extra service": (_extra_bootstrap_service, "unexpected services"),
    "privileged": (_set("bootstrap", "privileged", True), "bootstrap: must not set privileged"),
    "host pid": (_set("bootstrap", "pid", "host"), "bootstrap: must not set pid"),
    "devices": (_set("bootstrap-test", "devices", ["/dev/mem"]), "must not set devices"),
    "root group": (_set("bootstrap", "group_add", ["0"]), "bootstrap: must not set group_add"),
    "seccomp off": (
        _set("bootstrap", "security_opt", ["no-new-privileges:true", "seccomp=unconfined"]),
        "bootstrap: security_opt beyond",
    ),
    "user override": (_set("bootstrap", "user", "0:0"), "bootstrap: must not override the user"),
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
        _set("bootstrap-test", "volumes", ["secrets:/secrets"]),
        "bootstrap-test: the only mount must be the bind of ./.secrets-test",
    ),
    "directories swapped": (
        _set("bootstrap-test", "volumes", ["./.secrets:/secrets"]),
        "bootstrap-test: the only mount must be the bind of ./.secrets-test",
    ),
    "no mount": (_drop("bootstrap", "volumes"), "bootstrap: the only mount must be"),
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
    [("local", "compose.yaml", 0), ("test", "compose.test.yaml", 0), ("test", "compose.yaml", 1)],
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


def test_resolved_binds_are_checked_against_the_project_directory(local: dict[str, Any]) -> None:
    root = "/srv/payments"
    model = copy.deepcopy(local)
    for service in model["services"].values():
        service["volumes"] = [
            f"{root}/{v[2:]}" if isinstance(v, str) and v.startswith("./") else v
            for v in service.get("volumes", [])
        ]
    assert check_stack(model, "local", root) == []
    assert any("bind mount of '/srv/payments/tools" in p for p in check_stack(model, "local"))
    assert any("not allowed" in p for p in check_stack(model, "local", "/srv/other"))
    sneaky = copy.deepcopy(model)
    _svc(sneaky, "api")["volumes"] = [f"{root}/tools/../.secrets:/s:ro"]
    assert any("api: bind mount" in p for p in check_stack(sneaky, "local", root))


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
