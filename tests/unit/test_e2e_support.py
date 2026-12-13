"""The pure parts of the E2E harness (tests/e2e): parsing, guards, percentiles, the summary.

The scenarios themselves need Docker and run with ``-m e2e``; these checks keep the code they
rely on honest without it.
"""

from __future__ import annotations

import json
import math
import subprocess
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from hypothesis import given
from hypothesis import strategies as st

from tests.e2e import client as api
from tests.e2e import stack as e2e
from tests.e2e.summary import FILE_NAME, Summary, latency_stats, percentile, summary_path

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
        "-f",
        "tests/e2e/compose.e2e.yaml",
        "ps",
        "-a",
    ]
    local = e2e.Compose("e2e-0123abcd-demo", files=(e2e.LOCAL_FILE,))
    assert local.argv("down") == [
        "compose",
        "-p",
        "e2e-0123abcd-demo",
        "-f",
        "compose.yaml",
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

    result = e2e.run_docker(["ps"], env={"E2E_IMAGE_TAG": "e2e-0123abcd"}, stdin="SELECT 1;")

    assert result.stdout == "out"
    (call,) = calls
    assert call["command"] == ["docker", "ps"]
    assert call["cwd"] == e2e.ROOT
    assert call["env"]["E2E_IMAGE_TAG"] == "e2e-0123abcd"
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


def test_parse_queue_depths() -> None:
    output = "payments.new\t3\npayments.dlq\t0\n\n"
    assert e2e.parse_queue_depths(output) == {"payments.new": 3, "payments.dlq": 0}
    assert e2e.parse_queue_depths("") == {}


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


def test_resources_empty() -> None:
    assert e2e.Resources().empty
    assert not e2e.Resources(volumes=("e2e-0123abcd_pgdata",)).empty
    assert not e2e.Resources(networks=("e2e-0123abcd_data",)).empty
    assert not e2e.Resources(containers=("e2e-0123abcd-api-1",)).empty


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


# --- the overlay only renames images --------------------------------------------------------------


def _load(name: str) -> dict[str, Any]:
    data = yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def test_overlay_only_retags_the_images_of_the_test_stack() -> None:
    overlay = _load(e2e.OVERLAY)
    base = _load(e2e.TEST_FILE)
    assert set(overlay) == {"services"}
    for name, service in overlay["services"].items():
        assert name in base["services"]
        assert set(service) == {"image"}
        repository, tag = service["image"].split(":", 1)
        assert base["services"][name]["image"] == f"{repository}:qa"
        assert tag.startswith("${E2E_IMAGE_TAG:?")
    built = {name for name, service in base["services"].items() if "image" in service}
    pinned = {"postgres", "rabbitmq"}
    assert set(overlay["services"]) == built - pinned
    assert e2e.runtime_image("e2e-0123abcd") == "payments-runtime:e2e-0123abcd"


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
    assert api.describe(rows) == "pending/not_ready: 1, succeeded/delivered: 2"
    assert api.describe([]) == "no rows"


def test_request_body_targets_the_mock() -> None:
    data = api.body("12.50", label="load")
    assert data["webhook_url"] == "http://webhook-mock:8080/hooks/payments"
    assert (data["amount"], data["currency"]) == ("12.50", "RUB")
    assert api.new_key("x").startswith("e2e-x-")
    assert api.new_key("x") != api.new_key("x")
