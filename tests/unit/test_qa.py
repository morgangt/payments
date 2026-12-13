from __future__ import annotations

import json
import os
import re
import runpy
import shutil
import signal
import subprocess
import sys
import textwrap
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from payments.tools import qa
from payments.tools.qa import (
    BLOCKED,
    COMMANDS,
    FAILED,
    NO_TESTS,
    PASSED,
    SKIPPED,
    Run,
    StepResult,
    commit_sha,
    gate_steps,
    main,
    new_run_id,
    plan_all,
    render,
    step_env,
    suite_steps,
)

pytestmark = pytest.mark.unit

REPO = Path(__file__).resolve().parents[2]
SHA = "0123456789abcdef0123456789abcdef01234567"
SECRET = "s3cr3t-value-that-must-not-leak"
RUN_ID_RE = re.compile(r"\d{8}T\d{6}Z-[0-9a-f]{8}")


@dataclass
class Call:
    argv: tuple[str, ...]
    cwd: Path
    env: dict[str, str]
    log: Path


def _clean(argv: tuple[str, ...]) -> int:
    """Everything passes; the marker guard collects nothing (pytest exit code 5)."""
    return 5 if "--collect-only" in argv else 0


@dataclass
class FakeExecute:
    """Records every step and answers with ``code(argv)``; writes a line to the log."""

    code: Callable[[tuple[str, ...]], int] = _clean
    calls: list[Call] = field(default_factory=list)

    def __call__(self, argv: Sequence[str], *, cwd: Path, env: Mapping[str, str], log: Path) -> int:
        call = Call(tuple(argv), cwd, dict(env), log)
        self.calls.append(call)
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_text("fake output\n", encoding="utf-8")
        return self.code(call.argv)

    def steps(self) -> list[str]:
        return [call.log.name.removesuffix(".log") for call in self.calls]


@pytest.fixture
def root(tmp_path: Path) -> Path:
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text("[project]\nname = 'x'\n", encoding="utf-8")
    return project


@pytest.fixture
def env() -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", ""),
        "QA_COMMIT_SHA": SHA,
        "PAYMENTS_API_KEY": SECRET,
        "COVERAGE_PROCESS_CONFIG": "outer",
        "COVERAGE_PROCESS_START": "outer.toml",
    }


def _qa(root: Path, env: Mapping[str, str], fake: FakeExecute, *argv: str) -> int:
    return main(["--root", str(root), *argv], env=env, execute=fake)


def _summary(root: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(
        (root / "artifacts" / "qa-summary.json").read_text(encoding="utf-8")
    )
    return data


def _manifest(root: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(
        (root / "artifacts" / "qa-run.json").read_text(encoding="utf-8")
    )
    return data


def _fail_on(*words: str) -> Callable[[tuple[str, ...]], int]:
    return lambda argv: 1 if any(word in argv for word in words) else 0


# --- check ----------------------------------------------------------------------------------


def test_check_runs_every_static_step(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute()
    assert _qa(root, env, fake, "check") == 0
    assert fake.steps() == [
        "check.ruff-lint",
        "check.ruff-format",
        "check.mypy",
        "check.lock",
        "check.contracts",
        "check.markers",
    ]
    py = sys.executable
    argvs = [call.argv for call in fake.calls]
    assert argvs[0] == (py, "-m", "ruff", "check", "--no-cache", ".")
    assert argvs[1] == (py, "-m", "ruff", "format", "--check", "--no-cache", ".")
    assert argvs[2] == (py, "-m", "mypy", "--cache-dir", os.devnull)
    assert argvs[3][1:] == ("lock", "--check", "--offline")
    assert argvs[4] == (py, "tools/check_contracts.py")
    assert argvs[5][:5] == (py, "-m", "pytest", "--collect-only", "-q")
    assert argvs[5][5:] == (
        "-m",
        "not (unit or property or contract or integration or concurrency or fault or e2e)",
    )
    assert {call.cwd for call in fake.calls} == {root}


def test_markers_guard_fails_when_unmarked_tests_exist(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    fake = FakeExecute(code=lambda argv: 0)
    # pytest exits 0 when it collected something: an unmarked test exists.
    assert _qa(root, env, fake, "check") == 1
    steps = _summary(root)["invocations"][0]["steps"]
    assert [(s["step"], s["status"]) for s in steps][-1] == ("markers", FAILED)
    assert "would never run in a qa suite" in capsys.readouterr().out


def test_markers_guard_passes_when_nothing_is_unmarked(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute()
    assert _qa(root, env, fake, "check") == 0
    assert all(s["status"] == PASSED for s in _summary(root)["invocations"][0]["steps"])


def test_failed_lint_fails_check_but_runs_the_rest(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute(code=lambda argv: 1 if "ruff" in argv else 5 if "pytest" in argv else 0)
    assert _qa(root, env, fake, "check") == 1
    statuses = {s["step"]: s["status"] for s in _summary(root)["invocations"][0]["steps"]}
    assert statuses == {
        "ruff-lint": FAILED,
        "ruff-format": FAILED,
        "mypy": PASSED,
        "lock": PASSED,
        "contracts": PASSED,
        "markers": PASSED,
    }


# --- the run directory ----------------------------------------------------------------------


def test_check_starts_a_run(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute(code=lambda argv: 5 if "--collect-only" in argv else 0)
    assert _qa(root, env, fake, "check") == 0
    manifest = _manifest(root)
    assert RUN_ID_RE.fullmatch(manifest["run_id"])
    assert manifest["commit"] == SHA
    assert datetime.fromisoformat(manifest["started_at"]).tzinfo is not None
    for name in ("cases", "coverage", "junit", "logs"):
        assert (root / "artifacts" / name).is_dir()
    assert (root / "artifacts" / "logs" / "check.mypy.log").read_text() == "fake output\n"


def test_every_step_gets_the_run_environment(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute()
    _qa(root, env, fake, "unit")
    [call] = fake.calls
    artifacts = root / "artifacts"
    assert call.env["QA_RUN_ID"] == _manifest(root)["run_id"]
    assert call.env["QA_SUITE"] == "unit"
    assert call.env["ARTIFACTS_DIR"] == str(artifacts)
    assert call.env["COVERAGE_FILE"] == str(artifacts / "coverage" / ".coverage")
    assert call.env["PAYMENTS_API_KEY"] == SECRET  # passed through to the tests, never printed
    assert "COVERAGE_PROCESS_CONFIG" not in call.env
    assert "COVERAGE_PROCESS_START" not in call.env


def test_step_env_overrides_inherited_run_variables(tmp_path: Path) -> None:
    run = Run(tmp_path, tmp_path / "a", "run-1", None)
    base = {"QA_RUN_ID": "old", "ARTIFACTS_DIR": "old", "COVERAGE_FILE": "old", "KEEP": "1"}
    assert step_env(run, base, {"QA_SUITE": "test"}) == {
        "QA_RUN_ID": "run-1",
        "ARTIFACTS_DIR": str(tmp_path / "a"),
        "COVERAGE_FILE": str(tmp_path / "a" / "coverage" / ".coverage"),
        "KEEP": "1",
        "QA_SUITE": "test",
    }


@pytest.mark.parametrize("command", ["check", "all"])
def test_a_new_run_needs_an_empty_directory(
    root: Path, env: dict[str, str], command: str, capsys: pytest.CaptureFixture[str]
) -> None:
    (root / "artifacts").mkdir()
    (root / "artifacts" / "old.xml").write_text("", encoding="utf-8")
    fake = FakeExecute()
    assert _qa(root, env, fake, command) == 2
    assert fake.calls == []
    assert "is not empty: every run starts with an empty directory" in capsys.readouterr().err


def test_check_refuses_to_continue_a_previous_run(root: Path, env: dict[str, str]) -> None:
    assert _qa(root, env, FakeExecute(), "unit") == 0
    assert _qa(root, env, FakeExecute(), "check") == 2


def test_an_empty_directory_is_fine(root: Path, env: dict[str, str]) -> None:
    (root / "artifacts").mkdir()
    assert _qa(root, env, FakeExecute(), "unit") == 0


def test_later_commands_continue_the_run(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute(code=lambda argv: 5 if "pytest" in argv and "-m" in argv else 0)
    _qa(root, env, fake, "check")
    run_id = _manifest(root)["run_id"]
    _qa(root, env, fake, "unit")
    _qa(root, env, fake, "test", "-k", "IDE")
    assert {call.env["QA_RUN_ID"] for call in fake.calls} == {run_id}
    summary = _summary(root)
    assert summary["run_id"] == run_id
    assert [item["command"] for item in summary["invocations"]] == ["check", "unit", "test"]
    assert summary["invocations"][2]["args"] == ["-k", "IDE"]


def test_unit_alone_starts_a_run(root: Path, env: dict[str, str]) -> None:
    assert _qa(root, env, FakeExecute(), "unit") == 0
    assert RUN_ID_RE.fullmatch(_manifest(root)["run_id"])


def test_unit_refuses_a_directory_of_unknown_origin(root: Path, env: dict[str, str]) -> None:
    (root / "artifacts" / "cases").mkdir(parents=True)
    (root / "artifacts" / "cases" / "unit-1.json").write_text("{}", encoding="utf-8")
    assert _qa(root, env, FakeExecute(), "unit") == 2


def test_run_id_comes_from_the_environment(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute()
    assert _qa(root, {**env, "QA_RUN_ID": "ci-42.1"}, fake, "unit") == 0
    assert _manifest(root)["run_id"] == "ci-42.1"
    assert fake.calls[0].env["QA_RUN_ID"] == "ci-42.1"
    assert _qa(root, {**env, "QA_RUN_ID": "ci-42.1"}, fake, "e2e") == 0


@pytest.mark.parametrize("run_id", ["../x", "a b", "-x", "x" * 129])
def test_unsafe_run_id_is_rejected(
    root: Path, env: dict[str, str], run_id: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _qa(root, {**env, "QA_RUN_ID": run_id}, FakeExecute(), "unit") == 2
    assert "run ID: " in capsys.readouterr().err
    assert not (root / "artifacts").exists()


def test_run_id_must_match_the_run_in_progress(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    _qa(root, {**env, "QA_RUN_ID": "first"}, FakeExecute(), "unit")
    fake = FakeExecute()
    assert _qa(root, {**env, "QA_RUN_ID": "second"}, fake, "test") == 2
    assert fake.calls == []
    assert "QA_RUN_ID 'second' differs from the run in" in capsys.readouterr().err


@pytest.mark.parametrize(
    "content", ["{", '{"run_id": "../../x"}', "[]", '{"run_id": 7}', b"\xff\xfe"]
)
def test_broken_manifest_is_rejected(root: Path, env: dict[str, str], content: str | bytes) -> None:
    (root / "artifacts").mkdir()
    path = root / "artifacts" / "qa-run.json"
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content, encoding="utf-8")
    assert _qa(root, env, FakeExecute(), "unit") == 2


def test_manifest_without_a_commit_is_fine(root: Path, env: dict[str, str]) -> None:
    (root / "artifacts").mkdir()
    (root / "artifacts" / "qa-run.json").write_text('{"run_id": "r1", "commit": 5}')
    assert _qa(root, env, FakeExecute(), "unit") == 0
    assert _summary(root)["commit"] is None


def test_artifacts_must_be_a_directory(root: Path, env: dict[str, str]) -> None:
    (root / "artifacts").write_text("", encoding="utf-8")
    assert _qa(root, env, FakeExecute(), "unit") == 2


def test_root_must_be_the_project(tmp_path: Path, env: dict[str, str]) -> None:
    assert main(["--root", str(tmp_path), "check"], env=env, execute=FakeExecute()) == 2


def test_artifacts_location_options(root: Path, env: dict[str, str], tmp_path: Path) -> None:
    fake = FakeExecute()
    assert main(["--root", str(root), "--artifacts", "out/run", "unit"], env=env, execute=fake) == 0
    assert fake.calls[-1].env["ARTIFACTS_DIR"] == str(root / "out" / "run")
    elsewhere = tmp_path / "mounted"
    main(["--root", str(root), "--artifacts", str(elsewhere), "unit"], env=env, execute=fake)
    assert fake.calls[-1].env["ARTIFACTS_DIR"] == str(elsewhere)
    main(["--root", str(root), "unit"], env={**env, "ARTIFACTS_DIR": "from-env"}, execute=fake)
    assert fake.calls[-1].env["ARTIFACTS_DIR"] == str(root / "from-env")


def test_root_defaults_to_the_working_directory(
    root: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(root)
    fake = FakeExecute()
    assert main(["unit"], env=env, execute=fake) == 0
    assert fake.calls[0].cwd == root


def test_new_run_id() -> None:
    fixed = datetime(2026, 12, 13, 9, 5, 7, tzinfo=UTC)
    assert re.fullmatch(r"20261213T090507Z-[0-9a-f]{8}", new_run_id(fixed))
    assert new_run_id(fixed) != new_run_id(fixed)
    assert RUN_ID_RE.fullmatch(new_run_id())


# --- suites ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("suite", "markers", "measured"),
    [
        ("unit", "unit or property or contract", True),
        ("test", "integration or concurrency or fault", True),
        ("e2e", "e2e", False),
    ],
)
def test_suite_command_line(
    root: Path, env: dict[str, str], suite: str, markers: str, measured: bool
) -> None:
    fake = FakeExecute()
    assert _qa(root, env, fake, suite, "-k", "IDE or API", "-x") == 0
    [call] = fake.calls
    prefix = (sys.executable, "-m", "coverage", "run") if measured else (sys.executable,)
    junit = root / "artifacts" / "junit" / f"{suite}.xml"
    assert call.argv == (
        *prefix,
        *("-m", "pytest", "-m", markers, f"--junitxml={junit}", "-k", "IDE or API", "-x"),
    )
    assert call.env["QA_SUITE"] == suite


@pytest.mark.parametrize(
    ("code", "status", "exit_code"),
    [(0, PASSED, 0), (5, NO_TESTS, 0), (1, FAILED, 1), (2, FAILED, 1)],
)
def test_suite_exit_codes(
    root: Path, env: dict[str, str], code: int, status: str, exit_code: int
) -> None:
    assert _qa(root, env, FakeExecute(code=lambda argv: code), "test") == exit_code
    [step] = _summary(root)["invocations"][0]["steps"]
    assert (step["status"], step["exit_code"]) == (status, code)
    assert step["log"] == "logs/test.pytest.log"


def test_suite_steps_are_pure(tmp_path: Path) -> None:
    run = Run(tmp_path, tmp_path / "a", "r", None, python="py")
    [step] = suite_steps(run, "e2e", [])
    assert step.argv == (
        "py",
        "-m",
        "pytest",
        "-m",
        "e2e",
        f"--junitxml={tmp_path}/a/junit/e2e.xml",
    )


@pytest.mark.parametrize("command", ["check", "mutation", "coverage-gate", "all"])
def test_pytest_arguments_only_after_suites(root: Path, env: dict[str, str], command: str) -> None:
    with pytest.raises(SystemExit) as exc_info:
        _qa(root, env, FakeExecute(), command, "-k", "IDE")
    assert exc_info.value.code == 2


def test_unknown_command_is_a_usage_error(root: Path, env: dict[str, str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        _qa(root, env, FakeExecute(), "lint")
    assert exc_info.value.code == 2


# --- mutation -------------------------------------------------------------------------------


def test_mutation_fails_until_configured(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    fake = FakeExecute()
    assert _qa(root, env, fake, "mutation") == 1
    assert fake.calls == []
    [step] = _summary(root)["invocations"][0]["steps"]
    assert (step["step"], step["status"], step["exit_code"], step["log"]) == (
        "mutmut",
        FAILED,
        None,
        None,
    )
    assert "mutation testing is not configured" in capsys.readouterr().out


@pytest.mark.parametrize("content", ["[tool]\nmutmut = 1\n", "tool = 1\n", "[tool.mutmut\n"])
def test_mutation_config_must_be_a_table(root: Path, env: dict[str, str], content: str) -> None:
    (root / "pyproject.toml").write_text(content, encoding="utf-8")
    assert not qa.mutation_configured(root)


def test_mutation_runs_mutmut_when_configured(root: Path, env: dict[str, str]) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\npaths_to_mutate = ['src/']\n")
    fake = FakeExecute()
    assert _qa(root, env, fake, "mutation") == 0
    assert [call.argv[1:] for call in fake.calls] == [
        ("-m", "mutmut", "run"),
        ("-m", "mutmut", "results"),
    ]


def test_mutation_config_missing_pyproject(tmp_path: Path) -> None:
    assert not qa.mutation_configured(tmp_path)


# --- coverage gate --------------------------------------------------------------------------


def test_coverage_gate_steps(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute()
    assert _qa(root, {**env, "QA_RUN_ID": "r1"}, fake, "coverage-gate") == 0
    artifacts = root / "artifacts"
    data = f"--data-file={artifacts}/coverage/.coverage"
    cov = (sys.executable, "-m", "coverage")
    assert [call.argv for call in fake.calls] == [
        (*cov, "combine", "--keep", data, f"{artifacts}/coverage"),
        (*cov, "json", "--keep-combined", data, "-o", f"{artifacts}/coverage.json"),
        (*cov, "xml", "--keep-combined", data, "-o", f"{artifacts}/coverage.xml"),
        (*cov, "html", "--keep-combined", data, "-d", f"{artifacts}/coverage-html"),
        (
            *(sys.executable, "-m", "payments.tools.cases_report"),
            *("--matrix", f"{root}/tests/matrix.json", "--results", f"{artifacts}/cases"),
            *("--out", f"{artifacts}/cases.json", "--tier", "P0", "--run-id", "r1"),
        ),
        (
            *(sys.executable, "-m", "payments.tools.coverage_gate"),
            *("--coverage-json", f"{artifacts}/coverage.json", "--tier", "P0"),
            *("--config", f"{root}/coverage-gate.toml", "--cases-json", f"{artifacts}/cases.json"),
            *("--out", f"{artifacts}/coverage-gate.json"),
        ),
    ]


@pytest.mark.parametrize("tier", ["P1", "P2"])
def test_coverage_gate_options(root: Path, env: dict[str, str], tier: str) -> None:
    fake = FakeExecute()
    argv = ["coverage-gate", "--tier", tier, "--strict", "--matrix", "m.json"]
    assert _qa(root, env, fake, *argv, "--gate-config", "conf/gate.toml") == 0
    cases, gate = fake.calls[-2].argv, fake.calls[-1].argv
    assert cases[cases.index("--tier") + 1] == gate[gate.index("--tier") + 1] == tier
    assert cases[cases.index("--matrix") + 1] == str(root / "m.json")
    assert gate[gate.index("--config") + 1] == str(root / "conf" / "gate.toml")
    assert gate[-1] == "--strict"


@pytest.mark.case("QA-04")
def test_no_coverage_data_blocks_the_gate(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    fake = FakeExecute(code=_fail_on("combine"))
    assert _qa(root, env, fake, "coverage-gate") == 1
    statuses = {s["step"]: s["status"] for s in _summary(root)["invocations"][0]["steps"]}
    assert statuses == {
        "combine": FAILED,
        "coverage-json": BLOCKED,
        "coverage-xml": BLOCKED,
        "coverage-html": BLOCKED,
        "cases-report": PASSED,
        "coverage-gate": BLOCKED,
    }
    assert fake.steps() == ["coverage-gate.combine", "coverage-gate.cases-report"]
    out = capsys.readouterr().out
    assert "no coverage data: run 'qa unit' and 'qa test' in this run first" in out
    assert "coverage-gate/coverage-gate: not run, needs coverage-json" in out


@pytest.mark.case("QA-04")
@pytest.mark.parametrize("failing", ["payments.tools.cases_report", "payments.tools.coverage_gate"])
def test_either_gate_fails_the_command(root: Path, env: dict[str, str], failing: str) -> None:
    assert _qa(root, env, FakeExecute(code=_fail_on(failing)), "coverage-gate") == 1
    assert _summary(root)["passed"] is False


def test_gate_steps_without_strict(tmp_path: Path) -> None:
    run = Run(tmp_path, tmp_path, "r", None)
    steps = gate_steps(run, "P2", matrix=tmp_path / "m", gate_config=tmp_path / "g")
    assert "--strict" not in steps[-1].argv
    assert steps[-1].needs == ("coverage-json",)


# --- all ------------------------------------------------------------------------------------


def test_plan_all() -> None:
    assert plan_all("P0", []) == ["check", "unit", "test", "e2e", "coverage-gate"]
    assert plan_all("P1", []) == list(COMMANDS)
    assert plan_all("P2", ["test", "e2e"]) == ["check", "unit", "mutation", "coverage-gate"]


def test_all_runs_in_ci_order_and_keeps_going(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute(code=_fail_on("ruff"))
    assert _qa(root, env, fake, "all", "--skip", "e2e") == 1
    commands = [s["command"] for s in _summary(root)["invocations"][0]["steps"]]
    assert commands == [
        *["check"] * 6,
        "unit",
        "test",
        "e2e",
        "mutation",
        *["coverage-gate"] * 6,
    ]
    statuses = {
        (s["command"], s["step"]): s["status"] for s in _summary(root)["invocations"][0]["steps"]
    }
    assert statuses[("e2e", "-")] == SKIPPED
    assert statuses[("mutation", "-")] == SKIPPED  # not part of P0
    assert statuses[("unit", "pytest")] == PASSED
    assert statuses[("coverage-gate", "coverage-gate")] == PASSED
    assert "e2e.pytest" not in fake.steps()


def test_all_for_p1_runs_mutation_and_passes_the_tier(root: Path, env: dict[str, str]) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\n", encoding="utf-8")
    fake = FakeExecute(code=lambda argv: 5 if "--collect-only" in argv else 0)
    assert _qa(root, env, fake, "all", "--tier", "P1") == 0
    assert "mutation.mutmut-run" in fake.steps()
    gate = fake.calls[-1].argv
    assert gate[gate.index("--tier") + 1] == "P1"
    assert _summary(root)["passed"] is True


def test_skipped_commands_do_not_fail_the_run(root: Path, env: dict[str, str]) -> None:
    skip = [arg for name in ("check", "unit", "test", "e2e") for arg in ("--skip", name)]
    fake = FakeExecute()
    assert _qa(root, env, fake, "all", *skip) == 0
    assert fake.calls[0].log.name == "coverage-gate.combine.log"


# --- summary and output ---------------------------------------------------------------------


def test_summary_accumulates_and_never_holds_the_environment(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    _qa(root, env, FakeExecute(), "unit")
    _qa(root, env, FakeExecute(code=lambda argv: 1), "test")
    summary = _summary(root)
    assert [item["passed"] for item in summary["invocations"]] == [True, False]
    assert summary["passed"] is False
    assert summary["commit"] == SHA
    step = summary["invocations"][0]["steps"][0]
    assert set(step) == {"command", "step", "status", "exit_code", "seconds", "log"}
    assert step["seconds"] >= 0
    written = "".join(p.read_text(encoding="utf-8") for p in (root / "artifacts").rglob("*.json"))
    assert SECRET not in written
    assert SECRET not in capsys.readouterr().out


def test_unreadable_summary_is_started_again(root: Path, env: dict[str, str]) -> None:
    _qa(root, env, FakeExecute(), "unit")
    (root / "artifacts" / "qa-summary.json").write_text("[]", encoding="utf-8")
    _qa(root, env, FakeExecute(), "e2e")
    assert [item["command"] for item in _summary(root)["invocations"]] == ["e2e"]
    (root / "artifacts" / "qa-summary.json").write_text("{", encoding="utf-8")
    _qa(root, env, FakeExecute(), "e2e")
    assert len(_summary(root)["invocations"]) == 1


def test_render() -> None:
    run = Run(Path("/r"), Path("/r/a"), "run-7", None)
    results = [
        StepResult("check", "mypy", PASSED, 0, 5.25, "logs/check.mypy.log"),
        StepResult("mutation", "mutmut", FAILED, None, 0.0, None),
    ]
    assert render(run, "all", results, passed=False) == textwrap.dedent(
        """\
        qa all: run run-7
          check/mypy       passed      0       5.2s  logs/check.mypy.log
          mutation/mutmut  failed      -       0.0s
        qa all: FAILED"""
    )
    assert render(run, "check", [], passed=True) == "qa check: run run-7\nqa check: PASSED"


def test_interrupt_stops_and_keeps_what_finished(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    def code(argv: tuple[str, ...]) -> int:
        if "mypy" in argv:
            raise KeyboardInterrupt
        return 0

    fake = FakeExecute(code=code)
    assert _qa(root, env, fake, "check") == 130
    steps = _summary(root)["invocations"][0]["steps"]
    assert [s["step"] for s in steps] == ["ruff-lint", "ruff-format"]
    assert _summary(root)["invocations"][0]["passed"] is True
    assert "qa: interrupted" in capsys.readouterr().err


# --- commit SHA -----------------------------------------------------------------------------


def test_commit_from_the_environment(tmp_path: Path) -> None:
    assert commit_sha(tmp_path, {"QA_COMMIT_SHA": SHA.upper()}) == SHA
    assert commit_sha(tmp_path, {"QA_COMMIT_SHA": " abc1234 "}) == "abc1234"


def _git(cwd: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", "-c", "user.name=qa", "-c", "user.email=qa@example.invalid", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    return done.stdout.strip()


def test_commit_from_git(tmp_path: Path) -> None:
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "commit", "-q", "--allow-empty", "-m", "x")
    head = _git(tmp_path, "rev-parse", "HEAD")
    assert commit_sha(tmp_path, {"QA_COMMIT_SHA": "not-a-sha"}) == head


def test_no_commit_outside_a_repository(tmp_path: Path) -> None:
    (tmp_path / ".git").write_text("gitdir: /nonexistent\n", encoding="utf-8")
    assert commit_sha(tmp_path, {}) is None


def test_no_commit_without_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(shutil, "which", lambda name: None)
    assert commit_sha(tmp_path, {}) is None


def test_no_commit_when_git_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise subprocess.TimeoutExpired("git", 10)

    monkeypatch.setattr(subprocess, "run", broken)
    assert commit_sha(tmp_path, {}) is None


# --- real processes -------------------------------------------------------------------------


def test_execute_tees_output_and_returns_the_code(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = "import sys; print('to out', flush=True); print('to err', file=sys.stderr); sys.exit(3)"
    log = tmp_path / "logs" / "x.log"
    result = qa.execute([sys.executable, "-c", code], cwd=tmp_path, env=os.environ, log=log)
    assert result == 3
    assert log.read_text(encoding="utf-8").splitlines() == ["to out", "to err"]
    assert capsys.readouterr().out.splitlines() == ["to out", "to err"]


def test_execute_passes_cwd_and_env(tmp_path: Path) -> None:
    code = "import os; print(os.getcwd()); print(os.environ['QA_PROBE'])"
    log = tmp_path / "x.log"
    env = {**os.environ, "QA_PROBE": "here"}
    assert qa.execute([sys.executable, "-c", code], cwd=tmp_path, env=env, log=log) == 0
    assert log.read_text().splitlines() == [str(tmp_path), "here"]


def test_execute_missing_program(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    log = tmp_path / "x.log"
    assert qa.execute([str(tmp_path / "nope")], cwd=tmp_path, env={}, log=log) == 127
    assert log.read_text() == f"qa: cannot start {tmp_path / 'nope'}: FileNotFoundError\n"
    assert "cannot start" in capsys.readouterr().out


class _Interrupting:
    """A stdout that raises KeyboardInterrupt on the first line, as Ctrl-C would."""

    def write(self, text: str) -> int:
        raise KeyboardInterrupt

    def flush(self) -> None:
        pass


def test_execute_stops_the_child_on_interrupt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid_file = tmp_path / "pid"
    code = (
        "import os, pathlib, time; "
        f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid())); "
        "print('ready', flush=True); time.sleep(60)"
    )
    monkeypatch.setattr(sys, "stdout", _Interrupting())
    with pytest.raises(KeyboardInterrupt):
        qa.execute([sys.executable, "-c", code], cwd=tmp_path, env=os.environ, log=tmp_path / "l")
    pid = int(pid_file.read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


def test_stop_kills_a_child_that_ignores_sigterm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(qa, "_STOP_TIMEOUT", 0.5)
    code = (
        "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "print('ready', flush=True); time.sleep(60)"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", code], stdout=subprocess.PIPE, text=True, encoding="utf-8"
    )
    assert child.stdout is not None
    assert child.stdout.readline() == "ready\n"
    qa._stop(child)
    child.stdout.close()
    assert child.returncode == -signal.SIGKILL


def test_entrypoint_turns_sigterm_into_an_interrupt(monkeypatch: pytest.MonkeyPatch) -> None:
    installed: list[tuple[int, object]] = []
    monkeypatch.setattr(qa, "main", lambda: 7)
    assert qa.entrypoint(lambda signum, handler: installed.append((signum, handler))) == 7
    assert installed == [(signal.SIGTERM, qa._on_sigterm)]
    with pytest.raises(KeyboardInterrupt):
        qa._on_sigterm(signal.SIGTERM, None)


def test_runs_as_a_module(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    previous = signal.getsignal(signal.SIGTERM)
    monkeypatch.setattr(sys, "argv", ["qa", "--help"])
    monkeypatch.delitem(sys.modules, "payments.tools.qa")
    try:
        with pytest.raises(SystemExit) as exc_info:
            runpy.run_module("payments.tools.qa", run_name="__main__")
    finally:
        signal.signal(signal.SIGTERM, previous)
    assert exc_info.value.code == 0
    out = capsys.readouterr().out
    for command in (*COMMANDS, "all"):
        assert command in out


# --- a real run on a tiny project -----------------------------------------------------------

TINY_FILES = {
    "pyproject.toml": """
        [tool.coverage.run]
        source = ["src/demo"]
        branch = true
        parallel = true
        relative_files = true
        patch = ["subprocess"]

        [tool.pytest.ini_options]
        testpaths = ["checks"]
        addopts = ["-p", "no:cacheprovider", "--strict-markers"]
        markers = ["case(id): scenario", "unit: unit", "property: p", "contract: c"]
        """,
    "coverage-gate.toml": """
        package = "src/demo"
        critical = ["src/demo/core.py"]
        required_cases = ["QA-03"]
        """,
    "matrix.json": '{"cases": [{"id": "QA-03", "tier": "P0"}]}',
    "conftest.py": 'pytest_plugins = ["tests.plugins.cases"]\n',
    "src/demo/__init__.py": "",
    "src/demo/core.py": """
        from typing import TYPE_CHECKING

        if TYPE_CHECKING:
            from collections.abc import Sequence


        def classify(value: int) -> str:
            if value < 0:
                return "negative"  # reached only in a child process
            return "non-negative"
        """,
    "checks/test_core.py": """
        import os
        import subprocess
        import sys

        import pytest

        from demo.core import classify

        pytestmark = pytest.mark.unit


        @pytest.mark.case("QA-03")
        def test_in_process():
            assert classify(1) == "non-negative"


        @pytest.mark.case("QA-03")
        def test_in_a_child_process(tmp_path):
            code = "from demo.core import classify; assert classify(-1) == 'negative'"
            subprocess.run([sys.executable, "-c", code], cwd=tmp_path, env=os.environ, check=True)
        """,
}


def test_real_run_measures_child_processes_and_passes_the_gates(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    project = tmp_path / "tiny"
    for name, content in TINY_FILES.items():
        (project / name).parent.mkdir(parents=True, exist_ok=True)
        (project / name).write_text(textwrap.dedent(content).lstrip(), encoding="utf-8")
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COVERAGE_", "QA_", "PYTEST_", "HYPOTHESIS_"))
        and key != "ARTIFACTS_DIR"
    }
    env["PYTHONPATH"] = os.pathsep.join([str(project / "src"), str(REPO)])
    base = ["--root", str(project), "--artifacts", "out"]

    assert main([*base, "unit"], env=env) == 0, capsys.readouterr().out
    gate = ["coverage-gate", "--matrix", "matrix.json"]
    assert main([*base, *gate], env=env) == 0, capsys.readouterr().out

    out = project / "out"
    run_id = json.loads((out / "qa-run.json").read_text())["run_id"]
    coverage = json.loads((out / "coverage.json").read_text())
    core = coverage["files"]["src/demo/core.py"]
    assert core["summary"]["percent_covered"] == 100
    assert core["excluded_lines"] == [2, 3, 4]  # the TYPE_CHECKING block and a blank line
    assert len(list((out / "coverage").glob(".coverage.*"))) >= 2  # pytest and its child
    cases = json.loads((out / "cases.json").read_text())
    assert cases["run_id"] == run_id
    assert cases["gate"] == {"tier": "P0", "passed": True, "blocking": []}
    assert json.loads((out / "coverage-gate.json").read_text())["passed"] is True
    assert (out / "junit" / "unit.xml").is_file()
    assert (out / "coverage.xml").is_file()
    assert (out / "coverage-html" / "index.html").is_file()
    summary = json.loads((out / "qa-summary.json").read_text())
    assert summary["passed"] is True
    assert [item["command"] for item in summary["invocations"]] == ["unit", "coverage-gate"]
