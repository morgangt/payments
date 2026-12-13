"""The pure parts of the E2E harness (tests/e2e): parsing, guards, percentiles, the summary.

The scenarios themselves need Docker and run with ``-m e2e``; these checks keep the code they
rely on honest without it.
"""

from __future__ import annotations

import ast
import contextlib
import json
import math
import socket
import subprocess
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import yaml
from hypothesis import given
from hypothesis import strategies as st

from payments.domain.constants import PaymentStatus, WebhookStatus
from payments.tools.run_report import check_e2e_summary, safe_name
from tests.e2e import client as api
from tests.e2e import conftest as e2e_conftest
from tests.e2e import stack as e2e
from tests.e2e.summary import (
    FILE_NAME,
    SEC10_PARTS,
    Summary,
    burst_section,
    latency_stats,
    percentile,
    sec10_part,
    summary_path,
    unsettled_section,
)
from tests.e2e.target import Secret, Target, parse_queues, read_secret, secret_from_text

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]


# --- project names: the guard in front of every `down -v` ----------------------------------------


def test_new_project_names_are_unique_e2e_names() -> None:
    names = {e2e.new_project_name() for _ in range(50)}
    assert len(names) == 50
    assert all(e2e.check_project_name(name) == name for name in names)
    assert e2e.new_project_name("0123abcd") == "e2e-0123abcd"


@pytest.mark.parametrize("suffix", ["", "-demo", "-tmp", "-bootstrap"])
def test_derived_project_names_are_accepted(suffix: str) -> None:
    assert e2e.check_project_name(f"e2e-0123abcd{suffix}") == f"e2e-0123abcd{suffix}"


@pytest.mark.parametrize(
    "name",
    [
        "payments",
        "payments-qa",
        "payments-stackcheck",
        "e2e",
        "e2e-",
        "e2e-0123abc",
        "e2e-0123abcde",
        "e2e-0123ABCD",
        "e2e-0123abcd-",
        "e2e-0123abcd-Demo",
        "e2e-0123abcd-x1",
        "e2e-0123abcd-" + "a" * 17,
        "E2E-0123abcd",
        "x-e2e-0123abcd",
        "e2e-0123abcd; docker rm -f x",
        "e2e-0123abcd\n",
    ],
)
def test_anything_else_is_refused(name: str) -> None:
    with pytest.raises(ValueError, match="not an E2E project name"):
        e2e.check_project_name(name)
    with pytest.raises(ValueError, match="not an E2E project name"):
        e2e.Compose(name)


def test_new_project_name_refuses_a_bad_token() -> None:
    with pytest.raises(ValueError, match="not an E2E project name"):
        e2e.new_project_name("payments")


def test_compose_argv_names_the_project_and_files_in_order() -> None:
    compose = e2e.Compose("e2e-0123abcd")
    assert compose.argv("ps", "-a") == [
        "compose",
        "-p",
        "e2e-0123abcd",
        "-f",
        "compose.test.yaml",
        "ps",
        "-a",
    ]
    local = e2e.Compose("e2e-0123abcd-demo", files=(e2e.LOCAL_FILE,), profiles=("demo", "*"))
    assert local.argv("down") == [
        "compose",
        "-p",
        "e2e-0123abcd-demo",
        "-f",
        "compose.yaml",
        "--profile",
        "demo",
        "--profile",
        "*",
        "down",
    ]
    assert e2e.bootstrap_compose("e2e-0123abcd").argv() == [
        "compose",
        "-p",
        "e2e-0123abcd-bootstrap",
        "-f",
        "compose.bootstrap.yaml",
    ]


# --- running docker -------------------------------------------------------------------------------


def _fake_run(
    monkeypatch: pytest.MonkeyPatch, result: Callable[..., subprocess.CompletedProcess[str]]
) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    def run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append({"command": command, **kwargs})
        return result(command, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)
    return calls


def test_run_docker_runs_from_the_root_with_extra_env(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _fake_run(monkeypatch, lambda c, **_: subprocess.CompletedProcess(c, 0, "out", ""))

    result = e2e.run_docker(["ps"], env=e2e.images("e2e-0123abcd"), stdin="SELECT 1;")

    assert result.stdout == "out"
    (call,) = calls
    assert call["command"] == ["docker", "ps"]
    assert call["cwd"] == e2e.ROOT
    assert call["env"]["IMAGE_TAG"] == "e2e-0123abcd"
    assert call["input"] == "SELECT 1;"
    assert call["check"] is False


def test_a_failed_command_names_it_without_scripts(monkeypatch: pytest.MonkeyPatch) -> None:
    errors = "\n".join(f"line {n}" for n in range(40))
    _fake_run(monkeypatch, lambda c, **_: subprocess.CompletedProcess(c, 3, "", errors))
    script = "PGPASSWORD=$(cat /run/secrets/x)\nexec psql"

    with pytest.raises(e2e.CommandFailed) as caught:
        e2e.run_docker(["compose", "exec", "-T", "postgres", "sh", "-c", script])

    message = str(caught.value)
    assert message.startswith("docker compose exec -T postgres sh -c <script>: exit code 3")
    assert "PGPASSWORD" not in message
    assert "line 39" in message
    assert "line 24" not in message  # only the tail


def test_a_failed_command_is_returned_when_not_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    _fake_run(monkeypatch, lambda c, **_: subprocess.CompletedProcess(c, 1, "", "no"))
    assert e2e.run_docker(["image", "rm", "x"], check=False).returncode == 1


def test_a_hanging_command_fails_with_its_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    def hang(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    _fake_run(monkeypatch, hang)
    with pytest.raises(e2e.CommandFailed, match=r"docker compose down: no result within 7 s"):
        e2e.run_docker(["compose", "down"], timeout=7)


# --- parsing docker output ------------------------------------------------------------------------

_PS_ROWS = [
    {"Service": "api", "State": "running", "Health": "healthy", "ExitCode": 0},
    {"Service": "migrate", "State": "exited", "Health": "", "ExitCode": 0},
    {"Service": "consumer", "State": "restarting", "ExitCode": 1},
]
_PS_STATES = [
    e2e.ServiceState("api", "running", "healthy", 0),
    e2e.ServiceState("migrate", "exited", "", 0),
    e2e.ServiceState("consumer", "restarting", "", 1),
]


def test_parse_ps_reads_one_object_per_line() -> None:
    assert e2e.parse_ps("\n".join(json.dumps(row) for row in _PS_ROWS) + "\n") == _PS_STATES


def test_parse_ps_reads_a_json_array() -> None:
    assert e2e.parse_ps(json.dumps(_PS_ROWS)) == _PS_STATES


@pytest.mark.parametrize("output", ["", "\n", "  "])
def test_parse_ps_of_an_empty_project(output: str) -> None:
    assert e2e.parse_ps(output) == []


def test_network_address() -> None:
    networks = {
        "e2e-0123abcd_data": {"IPAddress": "172.20.0.3"},
        "e2e-0123abcd_ingress": {"IPAddress": "172.21.0.2"},
    }
    assert e2e.network_address(networks, "e2e-0123abcd_ingress") == "172.21.0.2"


@pytest.mark.parametrize(
    "networks",
    [{}, {"e2e-0123abcd_ingress": {"IPAddress": ""}}, {"e2e-0123abcd_ingress": None}],
)
def test_network_address_requires_an_attached_container(networks: dict[str, Any]) -> None:
    with pytest.raises(e2e.StackError, match="not attached to e2e-0123abcd_ingress"):
        e2e.network_address(networks, "e2e-0123abcd_ingress")


def test_parse_queues_of_the_management_api() -> None:
    payload = [
        {"name": "payments.new", "messages": 3},
        {"name": "payments.dlq", "messages": 0},
        {"name": "payments.fresh"},  # no statistics yet
        {"name": "payments.null", "messages": None},
    ]
    assert parse_queues(payload) == {
        "payments.new": 3,
        "payments.dlq": 0,
        "payments.fresh": 0,
        "payments.null": 0,
    }
    assert parse_queues([]) == {}


def test_parse_queues_refuses_anything_but_a_list() -> None:
    with pytest.raises(ValueError, match="list of queues"):
        parse_queues({"error": "not_authorised"})


def test_parse_process() -> None:
    output = "abc123 2 2026-12-13T10:00:00.123Z 4242\n"
    assert e2e.parse_process(output) == e2e.ProcessInfo(
        "abc123", 2, "2026-12-13T10:00:00.123Z", 4242
    )


# --- secrets and the network target ---------------------------------------------------------------

KEY = "0123456789abcdef" * 4
OTHER = "fedcba9876543210" * 4


def test_secret_never_shows_its_value() -> None:
    secret = Secret(KEY)
    for text in (repr(secret), str(secret), f"{secret}", repr([secret]), repr({"k": secret})):
        assert KEY not in text
        assert "redacted" in text
    assert secret.reveal() == KEY
    assert secret == Secret(KEY)
    assert secret != Secret(OTHER)
    assert secret != KEY
    assert len({secret, Secret(KEY)}) == 1


@pytest.mark.parametrize("value", ["", KEY[:-1], KEY + "0", KEY[:-1] + "g", KEY[:-1] + " "])
def test_secret_must_be_64_hex_characters(value: str) -> None:
    with pytest.raises(ValueError, match="64 hex") as caught:
        Secret(value)
    assert value not in str(caught.value) or not value


def test_secret_accepts_upper_case_hex() -> None:
    assert Secret(KEY.upper()).reveal() == KEY.upper()


def test_secret_from_text_strips_trailing_whitespace_only() -> None:
    assert secret_from_text(KEY + "\n").reveal() == KEY
    with pytest.raises(ValueError, match="64 hex"):
        secret_from_text(" " + KEY)


def _secrets_dir(tmp_path: Path) -> Path:
    for name, value in (("api_key", KEY), ("db_test_password", OTHER), ("amqp_test_password", KEY)):
        (tmp_path / name).write_text(value + "\n", encoding="ascii")
    return tmp_path


def test_target_from_env_is_off_without_the_api_url(tmp_path: Path) -> None:
    assert Target.from_env({}, secrets_dir=tmp_path) is None
    assert Target.from_env({"E2E_API_URL": ""}, secrets_dir=tmp_path) is None


def test_target_from_env_defaults_to_the_compose_service_names(tmp_path: Path) -> None:
    env = {"E2E_API_URL": "http://api:8000/"}
    target = Target.from_env(env, secrets_dir=_secrets_dir(tmp_path))
    assert target == Target(
        api="http://api:8000",
        mock="http://webhook-mock:8080",
        db_host="postgres",
        db_port=5432,
        amqp_api="http://rabbitmq:15672",
        key=Secret(KEY),
        db_password=Secret(OTHER),
        amqp_password=Secret(KEY),
    )
    assert (target.api_url(), target.mock_url(), target.api_key()) == (
        "http://api:8000",
        "http://webhook-mock:8080",
        Secret(KEY),
    )
    assert KEY not in repr(target)
    assert OTHER not in repr(target)


def test_target_from_env_takes_every_override(tmp_path: Path) -> None:
    env = {
        "E2E_API_URL": "http://10.0.0.2:8000",
        "E2E_MOCK_URL": "http://10.0.0.3:8080/",
        "E2E_DB_HOST": "10.0.0.4",
        "E2E_DB_PORT": "6432",
        "E2E_AMQP_API_URL": "http://10.0.0.5:15672",
        "E2E_SECRETS_DIR": str(_secrets_dir(tmp_path)),
    }
    target = Target.from_env(env)
    assert target is not None
    assert (target.mock, target.db_host, target.db_port, target.amqp_api) == (
        "http://10.0.0.3:8080",
        "10.0.0.4",
        6432,
        "http://10.0.0.5:15672",
    )


def test_target_from_env_needs_readable_secrets(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        Target.from_env({"E2E_API_URL": "http://api:8000"}, secrets_dir=tmp_path)
    (tmp_path / "api_key").write_text("x" * 2000, encoding="ascii")
    with pytest.raises(ValueError, match="too large"):
        read_secret(tmp_path / "api_key")


def test_parse_bootstrap_takes_the_summary_line() -> None:
    output = (
        "bootstrap: /secrets (profile test)\n  kept     api_key\n"
        "bootstrap: 2 created, 7 kept, all distinct\n"
    )
    assert e2e.parse_bootstrap(output) == e2e.BootstrapResult(created=2, kept=7)


@pytest.mark.parametrize(
    "output", ["", "bootstrap: error: keys are not distinct", "bootstrap: 0 created, 9 kept"]
)
def test_parse_bootstrap_without_a_summary_fails(output: str) -> None:
    with pytest.raises(e2e.StackError, match="no bootstrap summary"):
        e2e.parse_bootstrap(output)


@pytest.mark.parametrize(
    "linked", [(".secrets-test",), ("artifacts",), (".secrets-test", "artifacts")]
)
def test_bootstrap_test_refuses_a_symlinked_mount_before_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, linked: tuple[str, ...]
) -> None:
    """The README's host-side guard: Docker would mount the link's target, unseen inside."""
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    for name in (".secrets-test", "artifacts"):
        if name in linked:
            (tmp_path / name).symlink_to(elsewhere, target_is_directory=True)
        else:
            (tmp_path / name).mkdir()
    monkeypatch.setattr(e2e, "ROOT", tmp_path)
    calls = _fake_run(monkeypatch, lambda c, **_: pytest.fail("bootstrap-test ran"))

    with pytest.raises(e2e.StackError, match="a symbolic link, bootstrap-test not run") as caught:
        e2e.bootstrap_test_secrets("e2e-0123abcd")

    assert str(caught.value).startswith(" and ".join(linked))
    assert calls == []


def test_bootstrap_test_runs_with_real_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in (".secrets-test", "artifacts"):
        (tmp_path / name).mkdir()
    (tmp_path / "unrelated").symlink_to(tmp_path / "artifacts")  # not mounted: no matter
    monkeypatch.setattr(e2e, "ROOT", tmp_path)
    summary = "bootstrap: 0 created, 9 kept, all distinct\n"
    calls = _fake_run(monkeypatch, lambda c, **_: subprocess.CompletedProcess(c, 0, summary, ""))

    assert e2e.bootstrap_test_secrets("e2e-0123abcd") == e2e.BootstrapResult(created=0, kept=9)
    (call,) = calls
    assert "bootstrap-test" in call["command"]


def test_project_resources_filter_by_the_compose_label(monkeypatch: pytest.MonkeyPatch) -> None:
    listing = {"ps": "e2e-0123abcd-api-1\n", "volume": "", "network": "e2e-0123abcd_data\n"}
    calls = _fake_run(
        monkeypatch, lambda c, **_: subprocess.CompletedProcess(c, 0, listing[c[1]], "")
    )

    resources = e2e.project_resources("e2e-0123abcd")

    assert resources == e2e.Resources(
        containers=("e2e-0123abcd-api-1",), networks=("e2e-0123abcd_data",)
    )
    label = "label=com.docker.compose.project=e2e-0123abcd"
    assert [call["command"][1:] for call in calls] == [
        ["ps", "-a", "--filter", label, "--format", "{{.Names}}"],
        ["volume", "ls", "--filter", label, "--format", "{{.Name}}"],
        ["network", "ls", "--filter", label, "--format", "{{.Name}}"],
    ]


def test_volume_created(monkeypatch: pytest.MonkeyPatch) -> None:
    output = "e2e-0123abcd_pgdata\t2026-12-13T10:00:00Z\n"
    calls = _fake_run(monkeypatch, lambda c, **_: subprocess.CompletedProcess(c, 0, output, ""))
    assert e2e.volume_created(["e2e-0123abcd_pgdata"]) == {
        "e2e-0123abcd_pgdata": "2026-12-13T10:00:00Z"
    }
    assert e2e.volume_created([]) == {}
    assert len(calls) == 1  # nothing to inspect, no command


def _compose_listing(left: str) -> Callable[..., subprocess.CompletedProcess[str]]:
    """``down`` succeeds; ``ps``/``volume ls``/``network ls`` list ``left`` for every project."""

    def result(command: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        listed = left if command[1] in ("ps", "volume", "network") else ""
        return subprocess.CompletedProcess(command, 0, listed, "")

    return result


def test_remove_projects_downs_each_project_with_its_volumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _fake_run(monkeypatch, _compose_listing(""))
    e2e.remove_projects(e2e.Compose("e2e-0123abcd-tmp"), e2e.Compose("e2e-0123abcd-demo"))
    downs = [call["command"] for call in calls if "down" in call["command"]]
    assert [command[3] for command in downs] == ["e2e-0123abcd-tmp", "e2e-0123abcd-demo"]
    assert all("-v" in command and "--remove-orphans" in command for command in downs)


def test_remove_projects_fails_on_leftovers_after_trying_every_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _fake_run(monkeypatch, _compose_listing("left-1\n"))
    with pytest.raises(e2e.StackError, match=r"e2e-0123abcd-tmp: .*\n.*e2e-0123abcd-demo"):
        e2e.remove_projects(e2e.Compose("e2e-0123abcd-tmp"), e2e.Compose("e2e-0123abcd-demo"))
    assert sum("down" in call["command"] for call in calls) == 2


def test_containers_by_service_keys_inspected_containers_by_their_label() -> None:
    def container(service: str) -> dict[str, Any]:
        return {"Id": service, "Config": {"Labels": {"com.docker.compose.service": service}}}

    found = e2e.containers_by_service([container("api"), container("consumer")])
    assert found == {"api": container("api"), "consumer": container("consumer")}
    with pytest.raises(e2e.StackError, match="api has more than one container"):
        e2e.containers_by_service([container("api"), container("api")])


def test_throwaway_secrets_are_fresh_hex_in_a_private_directory(tmp_path: Path) -> None:
    directory = e2e.throwaway_secrets(tmp_path / "secrets")
    assert directory.stat().st_mode & 0o777 == 0o700
    values = {path.name: path.read_text(encoding="ascii") for path in directory.iterdir()}
    assert set(values) == set(e2e.LOCAL_SECRETS)
    assert all(secret_from_text(value) for value in values.values())
    assert len(set(values.values())) == len(values)
    assert {path.stat().st_mode & 0o777 for path in directory.iterdir()} == {0o644}


def test_nameservers_are_ip_addresses_only() -> None:
    assert e2e.nameservers("  ") == []
    assert e2e.nameservers("192.0.2.53, 2001:db8::53") == ["192.0.2.53", "2001:db8::53"]
    with pytest.raises(ValueError, match="does not appear to be an IPv4 or IPv6 address"):
        e2e.nameservers("dns.example; rm -rf /")


def test_write_overlay_writes_services_as_json(tmp_path: Path) -> None:
    services = {"consumer": {"dns": ["192.0.2.53"], "extra_hosts": ["a.e2e.test:127.0.0.1"]}}
    path = e2e.write_overlay(tmp_path / "compose.e2e-x.yaml", services)
    assert json.loads(path.read_text(encoding="utf-8")) == {"services": services}


@pytest.mark.parametrize(
    ("env", "enabled"),
    [
        ({}, False),
        ({"E2E_INTERNET": "0"}, False),
        ({"E2E_INTERNET": "yes"}, False),
        ({"E2E_INTERNET": "1"}, True),
    ],
)
def test_internet_scenarios_only_with_e2e_internet_1(env: dict[str, str], enabled: bool) -> None:
    assert e2e.internet_enabled(env) is enabled


def test_resources_empty() -> None:
    assert e2e.Resources().empty
    assert not e2e.Resources(volumes=("e2e-0123abcd_pgdata",)).empty
    assert not e2e.Resources(networks=("e2e-0123abcd_data",)).empty
    assert not e2e.Resources(containers=("e2e-0123abcd-api-1",)).empty


# --- selection: host, qa container, internet ------------------------------------------------------


@dataclass(frozen=True)
class _Item:
    name: str
    module: str
    fixturenames: tuple[str, ...]
    markers: tuple[str, ...] = ("e2e",)

    @property
    def path(self) -> Path:
        return Path("tests/e2e") / self.module

    def get_closest_marker(self, name: str) -> str | None:
        return name if name in self.markers else None


@dataclass
class _Hook:
    deselected: list[_Item] = field(default_factory=list)

    def pytest_deselected(self, *, items: list[_Item]) -> None:
        self.deselected.extend(items)


@dataclass
class _Config:
    hook: _Hook = field(default_factory=_Hook)


COLD_START = _Item("cold_start", "test_cold_start.py", ("session",))
LOAD = _Item("load", "test_load_sanity.py", ("target",))
HERMETIC = _Item("hermetic", "test_egress.py", ("local", "session", "project", "summary"))
ONLINE = _Item(
    "online", "test_egress.py", ("local", "session", "project", "summary"), ("e2e", "e2e_internet")
)


def _select(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> tuple[list[str], list[str]]:
    """Names of the selected and of the deselected items (each deselection reported once)."""
    monkeypatch.delenv(e2e.INTERNET_ENV, raising=False)
    monkeypatch.delenv("E2E_API_URL", raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    items = [HERMETIC, ONLINE, LOAD, COLD_START]
    config = _Config()
    e2e_conftest.pytest_collection_modifyitems(
        cast(pytest.Config, config), cast(list[pytest.Item], items)
    )
    return [item.name for item in items], sorted(item.name for item in config.hook.deselected)


QA = {"E2E_API_URL": "http://api:8000"}
INTERNET = {e2e.INTERNET_ENV: "1"}


@pytest.mark.parametrize(
    ("env", "selected", "deselected"),
    [
        ({}, ["cold_start", "hermetic", "load"], ["online"]),
        (INTERNET, ["cold_start", "hermetic", "online", "load"], []),
        (QA, ["load"], ["cold_start", "hermetic", "online"]),
        (QA | INTERNET, ["load"], ["cold_start", "hermetic", "online"]),
    ],
)
def test_each_deselected_scenario_is_reported_once(
    monkeypatch: pytest.MonkeyPatch, env: dict[str, str], selected: list[str], deselected: list[str]
) -> None:
    assert _select(monkeypatch, env) == (selected, deselected)


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, ["e2e: e2e_internet scenarios deselected (set E2E_INTERNET=1)"]),
        (INTERNET, []),
        (
            QA,
            [
                "e2e: against the running stack (E2E_API_URL); Docker-driving scenarios deselected",
                "e2e: e2e_internet scenarios deselected",  # host-only there: no hint
            ],
        ),
    ],
)
def test_the_header_names_e2e_internet_only_where_it_selects_something(
    monkeypatch: pytest.MonkeyPatch, env: dict[str, str], expected: list[str]
) -> None:
    monkeypatch.delenv(e2e.INTERNET_ENV, raising=False)
    monkeypatch.delenv("E2E_API_URL", raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    assert e2e_conftest.pytest_report_header(cast(pytest.Config, _Config())) == expected


# --- waiting --------------------------------------------------------------------------------------


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def test_wait_for_returns_the_first_result() -> None:
    clock = _Clock()
    answers = iter([None, None, "ready"])
    result = e2e.wait_for(
        lambda: next(answers), timeout=10, interval=2, what="x", clock=clock, sleep=clock.sleep
    )
    assert result == "ready"
    assert clock.sleeps == [2, 2]


def test_wait_for_a_falsy_result_is_still_a_result() -> None:
    clock = _Clock()
    assert e2e.wait_for(lambda: 0, timeout=1, what="x", clock=clock, sleep=clock.sleep) == 0


def test_wait_for_fails_at_the_deadline_with_the_detail() -> None:
    clock = _Clock()
    with pytest.raises(AssertionError, match=r"no ready API within 5 s: 3 pending"):
        e2e.wait_for(
            lambda: None,
            timeout=5,
            interval=2,
            what="ready API",
            detail=lambda: "3 pending",
            clock=clock,
            sleep=clock.sleep,
        )
    assert clock.sleeps == [2, 2, 1]  # never sleeps past the deadline


@pytest.mark.parametrize(
    "error",
    [
        httpx.ConnectError("refused"),
        httpx.ReadTimeout("slow"),
        e2e.CommandFailed("docker compose exec: exit code 1"),
        ConnectionRefusedError(),
        ConnectionResetError(),
        TimeoutError(),
        socket.gaierror(-2, "Name or service not known"),
    ],
)
def test_wait_for_treats_transient_errors_as_not_yet(error: Exception) -> None:
    clock = _Clock()
    attempts: list[int] = []

    def probe() -> str | None:
        attempts.append(1)
        if len(attempts) < 3:
            raise error
        return "up"

    result = e2e.wait_for(probe, timeout=10, what="x", clock=clock, sleep=clock.sleep)
    assert result == "up"


def _raiser(error: Exception) -> Callable[[], str | None]:
    def probe() -> str | None:
        raise error

    return probe


def test_wait_for_names_the_last_transient_error_at_the_deadline() -> None:
    clock = _Clock()
    with pytest.raises(AssertionError, match=r"no ready API within 3 s: last error ConnectError"):
        e2e.wait_for(
            _raiser(httpx.ConnectError("refused")),
            timeout=3,
            what="ready API",
            clock=clock,
            sleep=clock.sleep,
        )


def test_wait_for_survives_a_failing_detail() -> None:
    clock = _Clock()

    def detail() -> str:
        raise httpx.ConnectError("refused")

    with pytest.raises(AssertionError, match=r"no x within 1 s: no detail \(ConnectError\)"):
        e2e.wait_for(
            lambda: None, timeout=1, what="x", detail=detail, clock=clock, sleep=clock.sleep
        )


@pytest.mark.parametrize(
    "error",
    [KeyError("status"), ZeroDivisionError(), AssertionError("x"), PermissionError(), OSError()],
)
def test_wait_for_fails_at_once_on_other_errors(error: Exception) -> None:
    clock = _Clock()
    with pytest.raises(type(error)):
        e2e.wait_for(_raiser(error), timeout=10, what="x", clock=clock, sleep=clock.sleep)
    assert clock.sleeps == []


# --- the compose files the harness relies on ------------------------------------------------------


def _load(name: str) -> dict[str, Any]:
    data = yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def test_the_images_built_for_a_run_are_tagged_by_image_tag() -> None:
    """A run sets IMAGE_TAG to its project name, so its images are its own (no shared tag)."""
    base = _load(e2e.TEST_FILE)
    built = {name for name, service in base["services"].items() if "build" in service}
    runtime = {
        name for name, s in base["services"].items() if "payments-runtime" in s.get("image", "")
    }
    assert set(e2e.BUILT) <= built
    for name in built | runtime:
        if "image" in base["services"][name]:
            repository, tag = base["services"][name]["image"].split(":", 1)
            assert tag == "${IMAGE_TAG:-local}", name
            assert repository.startswith("payments-"), name
    assert e2e.images("e2e-0123abcd") == {"IMAGE_TAG": "e2e-0123abcd"}
    assert e2e.runtime_image("e2e-0123abcd") == "payments-runtime:e2e-0123abcd"


def test_demo_overlay_only_moves_the_local_secrets() -> None:
    overlay = _load("tests/e2e/compose.e2e-demo.yaml")
    local = _load(e2e.LOCAL_FILE)
    assert set(overlay) == {"secrets"}
    # Every secret of compose.yaml gets a throwaway file: a new one there fails here first.
    assert set(overlay["secrets"]) == set(local["secrets"]) == set(e2e.LOCAL_SECRETS)
    used = {name for service in local["services"].values() for name in service.get("secrets", [])}
    assert used == set(e2e.LOCAL_SECRETS)
    for name, secret in overlay["secrets"].items():
        assert secret == {"file": f"${{E2E_SECRETS_DIR:?set by tests/e2e}}/{name}"}


def test_qa_service_points_the_suite_at_the_api() -> None:
    qa = _load(e2e.TEST_FILE)["services"]["qa"]
    assert qa["environment"]["E2E_API_URL"] == "http://api:8000"
    # by service name over `data`, plus the mock over `delivery`, with the test accounts
    assert set(qa["networks"]) == {"data", "delivery"}
    assert {"api_key", "db_test_password", "amqp_test_password"} <= set(qa["secrets"])


def test_services_named_by_the_harness_exist() -> None:
    services = set(_load(e2e.TEST_FILE)["services"])
    assert {*e2e.API_SERVICES, e2e.WORKER, *e2e.BUILT, "migrate"} <= services
    assert set(e2e.INFRA) | {"api"} == set(e2e.API_SERVICES)


# --- percentiles and the summary ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("q", "expected"), [(1, 1.0), (10, 1.0), (11, 2.0), (50, 5.0), (95, 10.0), (100, 10.0)]
)
def test_percentile_is_nearest_rank(q: float, expected: float) -> None:
    values = [float(n) for n in range(10, 0, -1)]  # order does not matter
    assert percentile(values, q) == expected


def test_percentile_of_fifty_values() -> None:
    values = [float(n) for n in range(1, 51)]
    assert (percentile(values, 50), percentile(values, 95)) == (25.0, 48.0)


@pytest.mark.parametrize("q", [0, -1, 100.5, math.nan])
def test_percentile_refuses_a_bad_q(q: float) -> None:
    with pytest.raises(ValueError, match="q must be in"):
        percentile([1.0], q)


def test_percentile_needs_values() -> None:
    with pytest.raises(ValueError, match="no values"):
        percentile([], 50)


@given(
    st.lists(st.floats(min_value=0, max_value=1e6, allow_nan=False), min_size=1, max_size=200),
    st.floats(min_value=0.001, max_value=100),
)
def test_percentile_properties(values: list[float], q: float) -> None:
    result = percentile(values, q)
    n = len(values)
    assert result in values
    assert sum(v <= result for v in values) >= q / 100 * n * (1 - 1e-9)
    assert sum(v < result for v in values) < q / 100 * n
    assert min(values) <= result <= max(values)


@given(st.lists(st.floats(min_value=0, max_value=1e4, allow_nan=False), min_size=1, max_size=100))
def test_percentiles_are_ordered(values: list[float]) -> None:
    stats = latency_stats(values)
    assert stats["count"] == len(values)
    assert stats["p50_seconds"] <= stats["p95_seconds"] <= stats["max_seconds"]


def test_latency_stats_round_to_milliseconds() -> None:
    assert latency_stats([1.23456, 2.0, 9.87654]) == {
        "count": 3,
        "p50_seconds": 2.0,
        "p95_seconds": 9.877,
        "max_seconds": 9.877,
    }


def test_summary_path_follows_the_artifacts_dir(tmp_path: Path) -> None:
    assert summary_path({"ARTIFACTS_DIR": str(tmp_path)}) == tmp_path / FILE_NAME
    assert summary_path({"ARTIFACTS_DIR": ""}) == Path("artifacts") / FILE_NAME
    assert summary_path({}) == Path("artifacts") / FILE_NAME


def test_summary_writes_the_recorded_sections(tmp_path: Path) -> None:
    path = tmp_path / "run" / FILE_NAME
    summary = Summary(path, project="e2e-0123abcd")
    summary.record("load_sanity", {"case": "OPS-12", "p50_seconds": 4.2})
    summary.record("load_sanity", {"case": "OPS-12", "p50_seconds": 4.5})  # last one wins

    assert summary.write() == path
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data["project"] == "e2e-0123abcd"
    assert data["scenarios"] == {"load_sanity": {"case": "OPS-12", "p50_seconds": 4.5}}
    assert {"started_at", "finished_at", "host"} <= set(data)
    assert [p.name for p in path.parent.iterdir()] == [FILE_NAME]  # no partial file left


def _summary_problems(data: Any) -> list[str]:
    """What qa's own check (payments.tools.run_report) finds wrong in an E2E summary."""
    return check_e2e_summary(data)[1]


def _burst_rows() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows = [
        _row("failed" if n % 10 == 0 else "succeeded", "delivered") | {"latency": 1.0 + n / 10}
        for n in range(50)
    ]
    outbox = [
        {"kind": kind, "handled": True}
        for _ in rows
        for kind in ("payment.process", "webhook.send")
    ]
    return rows, outbox


def _written(summary: Summary) -> Any:
    return json.loads(summary.write().read_text(encoding="utf-8"))


def test_a_passing_run_writes_a_summary_qa_accepts(tmp_path: Path) -> None:
    summary = Summary(tmp_path / FILE_NAME, project="e2e-0123abcd")
    summary.data["mode"] = "host"
    rows, outbox = _burst_rows()
    summary.record("cold_start", {"case": "OPS-01", "seconds": 41.3})
    summary.record("database_outage", {"case": "OPS-06", "ready_after_restart_seconds": 6.2})
    section = burst_section(
        rows=rows,
        outbox=outbox,
        dlq_messages=0,
        burst_seconds=0.81234,
        span_seconds=37.46,
        deadline_seconds=300.0,
    )
    summary.record("load_sanity", {"case": "OPS-12", "payments": 50, **section})

    data = _written(summary)
    assert _summary_problems(data) == []
    load = data["scenarios"]["load_sanity"]
    assert load["outcomes"] == {"failed": 5, "succeeded": 45}
    assert (load["delivered"], load["dead_letter_rows"], load["unhandled_work_rows"]) == (50, 0, 0)
    assert (load["burst_seconds"], load["settle_span_seconds"]) == (0.81, 37.5)
    assert load["created_to_delivered"]["p95_seconds"] == 5.7


def test_a_failed_burst_writes_a_summary_qa_accepts(tmp_path: Path) -> None:
    summary = Summary(tmp_path / FILE_NAME, project="")  # qa mode: no compose project
    summary.data["mode"] = "qa"
    rows = [
        _row("succeeded", "delivered"),
        _row("pending", "not_ready"),
        _row("failed", "retry"),
        _row("pending", "not_ready"),
    ]
    summary.record("load_sanity", {"case": "OPS-12", "payments": 50, **unsettled_section(rows)})

    data = _written(summary)
    assert _summary_problems(data) == []
    assert data["scenarios"]["load_sanity"]["states"] == {
        "failed/retry": 1,
        "pending/not_ready": 2,
        "succeeded/delivered": 1,
    }


def _run_sec10_part(summary: Summary, part: str, *, fails: bool) -> None:
    with contextlib.suppress(AssertionError), sec10_part(summary, part):
        assert not fails


@pytest.mark.parametrize(
    ("ran", "expected"),
    [
        ({"hermetic": False}, {"hermetic": "passed", "internet": None}),
        ({"hermetic": True}, {"hermetic": "failed", "internet": None}),
        ({"internet": False}, {"hermetic": None, "internet": "passed"}),  # -k on that part only
        ({"internet": True}, {"hermetic": None, "internet": "failed"}),
        ({"hermetic": False, "internet": True}, {"hermetic": "passed", "internet": "failed"}),
        ({"hermetic": True, "internet": False}, {"hermetic": "failed", "internet": "passed"}),
    ],
)
def test_the_sec10_section_holds_the_outcome_of_each_part_that_ran(
    tmp_path: Path, ran: dict[str, bool], expected: dict[str, str | None]
) -> None:
    summary = Summary(tmp_path / FILE_NAME, project="e2e-0123abcd")
    summary.data["mode"] = "host"
    for part, fails in ran.items():
        _run_sec10_part(summary, part, fails=fails)

    data = _written(summary)
    assert _summary_problems(data) == []
    assert data["scenarios"] == {"sec10": {"case": "SEC-10", **expected}}


def test_a_sec10_part_that_is_interrupted_is_failed(tmp_path: Path) -> None:
    summary = Summary(tmp_path / FILE_NAME, project="")
    with pytest.raises(KeyboardInterrupt), sec10_part(summary, "internet"):
        raise KeyboardInterrupt
    assert summary.data["scenarios"]["sec10"]["internet"] == "failed"


def test_an_unknown_sec10_part_is_refused(tmp_path: Path) -> None:
    summary = Summary(tmp_path / FILE_NAME, project="")
    with pytest.raises(ValueError, match="unknown SEC-10 part"), sec10_part(summary, "public"):
        pass
    assert summary.data["scenarios"] == {}


def _sec10_tests() -> dict[str, ast.FunctionDef]:
    tree = ast.parse((ROOT / "tests/e2e/test_egress.py").read_text(encoding="utf-8"))
    return {
        node.name: node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and any("SEC-10" in ast.unparse(decorator) for decorator in node.decorator_list)
    }


def test_each_sec10_test_records_its_own_part_around_its_whole_body() -> None:
    parts: dict[str, str] = {}
    for name, node in _sec10_tests().items():
        assert "summary" in [arg.arg for arg in node.args.args], name
        assert len(node.body) == 1, name
        (statement,) = node.body
        assert isinstance(statement, ast.With), name
        (item,) = statement.items
        call = item.context_expr
        assert isinstance(call, ast.Call), name
        assert ast.unparse(call.func) == "sec10_part", name
        assert ast.unparse(call.args[0]) == "summary", name
        part = call.args[1]
        assert isinstance(part, ast.Constant), name
        assert isinstance(part.value, str), name
        parts[name] = part.value
    assert sorted(parts.values()) == sorted(SEC10_PARTS), parts


def test_a_burst_without_deliveries_has_no_latency_section() -> None:
    section = burst_section(
        rows=[_row("failed", "dead_letter") | {"latency": None}],
        outbox=[],
        dlq_messages=None,
        burst_seconds=1.0,
        span_seconds=2.0,
        deadline_seconds=3.0,
    )
    assert (section["created_to_delivered"], section["dlq_messages"]) == (None, None)
    assert _summary_problems({"scenarios": {"load_sanity": section}}) == []


def test_the_old_free_text_states_would_be_rejected() -> None:
    old = {"settled": False, "states": "pending/not_ready: 1, succeeded/delivered: 3"}
    assert _summary_problems({"scenarios": {"load_sanity": old}}) != []


def test_every_state_key_is_a_name_qa_accepts() -> None:
    rows = [_row(status, webhook) for status in PaymentStatus for webhook in WebhookStatus]
    assert all(safe_name(name) for name in api.state_counts(rows))


# --- payment views --------------------------------------------------------------------------------


def test_uuid_list_quotes_parsed_uuids_only() -> None:
    first, second = uuid.uuid4(), uuid.uuid4()
    assert api.uuid_list([str(first), str(second).upper()]) == f"'{first}'::uuid, '{second}'::uuid"


@pytest.mark.parametrize("value", ["x", "1' OR '1'='1", "'; DROP TABLE payments; --"])
def test_uuid_list_rejects_anything_else(value: str) -> None:
    with pytest.raises(ValueError, match="badly formed"):
        api.uuid_list([value])


def test_uuid_list_needs_ids() -> None:
    with pytest.raises(ValueError, match="no payment IDs"):
        api.uuid_list([])


def _row(status: str, webhook: str) -> dict[str, Any]:
    return {"status": status, "webhook_status": webhook}


def test_settled_needs_every_payment_final_and_its_delivery_settled() -> None:
    done = [_row("succeeded", "delivered"), _row("failed", "dead_letter")]
    assert api.settled(done, 2)
    assert not api.settled(done, 3)  # a payment is missing
    assert not api.settled([*done[:1], _row("pending", "not_ready")], 2)
    assert not api.settled([*done[:1], _row("succeeded", "retry")], 2)


def test_stuck_rows_are_unhandled_work_rows() -> None:
    rows = [
        {"kind": "payment.process", "handled": True},
        {"kind": "webhook.send", "handled": False},
        {"kind": "webhook.dead", "handled": False},  # dead rows are never handled
    ]
    assert api.stuck_rows(rows) == [rows[1]]


def test_describe_counts_states_without_identifiers() -> None:
    rows = [
        {"id": "a", **_row("succeeded", "delivered")},
        {"id": "b", **_row("succeeded", "delivered")},
        {"id": "c", **_row("pending", "not_ready")},
    ]
    assert api.state_counts(rows) == {"pending/not_ready": 1, "succeeded/delivered": 2}
    assert api.describe(rows) == "pending/not_ready: 1, succeeded/delivered: 2"
    assert api.state_counts([]) == {}
    assert api.describe([]) == "no rows"


def test_request_body_targets_the_mock() -> None:
    data = api.body("12.50", label="load")
    assert data["webhook_url"] == "http://webhook-mock:8080/hooks/payments"
    assert (data["amount"], data["currency"]) == ("12.50", "RUB")
    assert api.new_key("x").startswith("e2e-x-")
    assert api.new_key("x") != api.new_key("x")


def test_host_target_names_a_stopped_service_by_an_unresolvable_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    addresses = {"api": "10.0.1.2", "webhook-mock": "10.0.2.2", "postgres": "10.0.3.2"}

    def address(self: e2e.Stack, service: str, network: str) -> str:
        if service not in addresses:
            raise e2e.StackError(f"{service} has no running container")
        return addresses[service]

    monkeypatch.setattr(e2e.Stack, "address", address)
    monkeypatch.setattr(e2e.Stack, "secret", lambda self, service, name: Secret(KEY))

    target = e2e.Stack(e2e.Compose("e2e-0123abcd")).target()

    assert (target.api, target.mock, target.db_host, target.db_port, target.amqp_api) == (
        "http://10.0.1.2:8000",
        "http://10.0.2.2:8080",
        "10.0.3.2",
        5432,
        "http://unavailable.invalid:15672",
    )
