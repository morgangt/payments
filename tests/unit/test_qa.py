from __future__ import annotations

import hashlib
import json
import os
import re
import runpy
import shutil
import signal
import subprocess
import sys
import textwrap
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from _pytest.config import get_config

from payments.tools import cases_report, mutation_gate, qa, run_report
from payments.tools.qa import (
    BLOCKED,
    COMMANDS,
    FAILED,
    INTERRUPTED,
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
IMAGE_ID = "sha256:" + "a" * 64
IMAGES = f"payments-qa:ci={IMAGE_ID} payments-runtime:ci="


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
        "PYTEST_ADDOPTS": "-p no:cases --co",
        "PYTEST_PLUGINS": "evil",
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


def _report(root: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(
        (root / "artifacts" / "summary.json").read_text(encoding="utf-8")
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
        "check.ruff-report",
        "check.ruff-format",
        "check.mypy",
        "check.lock",
        "check.contracts",
        "check.markers",
    ]
    py = sys.executable
    static = root / "artifacts" / "static"
    argvs = [call.argv for call in fake.calls]
    assert argvs[0] == (py, "-m", "ruff", "check", "--no-cache", ".")
    assert argvs[1] == (
        *(py, "-m", "ruff", "check", "--no-cache", "--exit-zero", "--output-format=json"),
        *(f"--output-file={static / 'ruff.json'}", "."),
    )
    assert argvs[2] == (py, "-m", "ruff", "format", "--check", "--no-cache", ".")
    assert argvs[3] == (
        *(py, "-m", "mypy", "--cache-dir", os.devnull, "--junit-format=per_file"),
        f"--junit-xml={static / 'mypy.xml'}",
    )
    assert argvs[4][1:] == ("lock", "--check", "--offline")
    assert argvs[5] == (py, "tools/check_contracts.py")
    assert argvs[6][:5] == (py, "-m", "pytest", "--collect-only", "-q")
    assert argvs[6][5:] == (
        "-m",
        "not (unit or property or contract or integration or concurrency or fault or e2e"
        " or mutation)",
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
        "ruff-report": FAILED,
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
    for name in ("cases", "coverage", "junit", "logs", "static"):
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
    assert call.env["COVERAGE_FILE"] == str(artifacts / "coverage" / ".coverage.unit")
    assert call.env["PAYMENTS_API_KEY"] == SECRET  # passed through to the tests, never printed
    assert "COVERAGE_PROCESS_CONFIG" not in call.env
    assert "COVERAGE_PROCESS_START" not in call.env
    assert "PYTEST_ADDOPTS" not in call.env
    assert "PYTEST_PLUGINS" not in call.env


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
    """Outside git and without $QA_COMMIT_SHA the commit is unknown; the inputs still count."""
    inputs = qa.inputs_hash(root, root / "artifacts")
    (root / "artifacts").mkdir()
    manifest = {"run_id": "r1", "commit": None, "inputs": inputs}
    (root / "artifacts" / "qa-run.json").write_text(json.dumps(manifest), encoding="utf-8")
    del env["QA_COMMIT_SHA"]
    assert _qa(root, env, FakeExecute(), "unit") == 0
    assert _summary(root)["commit"] is None


@pytest.mark.parametrize("recorded", ["", ', "inputs": 5', ', "inputs": "x"', ', "tree": null'])
def test_other_inputs_are_refused(
    root: Path, env: dict[str, str], recorded: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """A manifest without the hash (an older runner) or with another one is not continued."""
    (root / "artifacts").mkdir()
    (root / "artifacts" / "qa-run.json").write_text(f'{{"run_id": "r1"{recorded}}}')
    fake = FakeExecute()
    assert _qa(root, env, fake, "unit") == 2
    assert fake.calls == []
    assert "changed since this run started" in capsys.readouterr().err


def test_commit_is_informational(root: Path, env: dict[str, str]) -> None:
    """Same inputs under another commit (a rebased branch, a retagged image) continue the run."""
    assert _qa(root, env, FakeExecute(), "unit") == 0
    assert _manifest(root)["commit"] == SHA
    assert _qa(root, {**env, "QA_COMMIT_SHA": "f" * 40}, FakeExecute(), "test") == 0
    assert _manifest(root)["commit"] == SHA
    assert _summary(root)["commit"] == SHA


def _unhashable(root: Path, artifacts: Path) -> str:
    raise qa.Unhashable("src/x.py: not a regular file")


@pytest.mark.parametrize("command", ["check", "unit"])
def test_inputs_that_cannot_be_hashed_stop_the_run(
    root: Path,
    env: dict[str, str],
    command: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(qa, "inputs_digest", _unhashable)
    fake = FakeExecute()
    assert _qa(root, env, fake, command) == 2
    assert fake.calls == []
    assert "cannot hash the project inputs: src/x.py: not a regular file" in capsys.readouterr().err
    assert not (root / "artifacts" / "qa-run.json").exists()


def test_inputs_that_stop_hashing_refuse_to_continue(
    root: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    assert _qa(root, env, FakeExecute(), "unit") == 0
    monkeypatch.setattr(qa, "inputs_digest", _unhashable)
    fake = FakeExecute()
    assert _qa(root, env, fake, "test") == 2
    assert fake.calls == []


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
        ("test", "(integration or concurrency or fault) and not docker_host", True),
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
        *("-m", "pytest", "-k", "IDE or API", "-x", "-m", markers, f"--junitxml={junit}"),
    )
    assert call.env["QA_SUITE"] == suite
    assert call.env["COVERAGE_FILE"] == str(root / "artifacts" / "coverage" / f".coverage.{suite}")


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


def test_mutation_runs_the_gate_when_configured(root: Path, env: dict[str, str]) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\nsource_paths = ['src']\n")
    fake = FakeExecute()
    outer = {**env, "QA_RUN_ID": "r1", mutation_gate.SELECTION_ENV: "1"}
    assert _qa(root, outer, fake, "mutation") == 0
    artifacts = root / "artifacts"
    work = artifacts / "mutation"
    py = sys.executable
    common = ("--root", str(root), "--work", str(work), "--markers", qa.SUITES["unit"].markers)
    assert fake.steps() == [
        "mutation.prepare",
        "mutation.named",
        "mutation.mutmut-run",
        "mutation.gate",
    ]
    prepare, named, mutmut, gate = fake.calls
    assert prepare.argv == (py, "-m", "payments.tools.mutation_gate", "prepare", *common)
    assert named.argv == (
        *(py, "-m", "pytest", "-m", "mutation"),
        f"--junitxml={artifacts}/junit/mutation.xml",
        f"--basetemp={work}/named-tests",
    )
    assert mutmut.argv == (py, "-m", "mutmut", "run")
    # The report run_report expects for tier P1, and QA-05 from the gate's own verdict.
    assert ("mutation", "mutation.json", "P1") in run_report.REPORTS
    assert gate.argv == (
        *(py, "-m", "payments.tools.mutation_gate", "gate", *common),
        *("--out", f"{artifacts}/mutation.json", "--cases", f"{artifacts}/cases"),
    )
    # mutmut runs in the fresh copy; the steps start in the project root.
    assert mutmut.cwd == work / "project"
    assert {prepare.cwd, named.cwd, gate.cwd} == {root}
    # Only the named-mutant tests record cases for the run; mutmut's and the gate's pytest
    # runs, which fail on purpose, write into the work directory instead.
    assert (named.env["QA_SUITE"], named.env["ARTIFACTS_DIR"]) == ("mutation", str(artifacts))
    for call in (mutmut, gate):
        assert call.env["ARTIFACTS_DIR"] == str(work / "pytest")
        assert call.env["COVERAGE_FILE"] == str(work / ".coverage")
        assert "QA_SUITE" not in call.env
    # Only mutmut's own runs may use the --ignore options of [tool.mutmut]; Hypothesis is
    # derandomized there, so the clean run and every mutant see the same examples.
    assert mutmut.env[mutation_gate.SELECTION_ENV] == "1"
    assert mutmut.env["HYPOTHESIS_PROFILE"] == "ci"
    for call in (prepare, named, gate):
        assert mutation_gate.SELECTION_ENV not in call.env
    for call in fake.calls:
        assert not {"COVERAGE_PROCESS_START", "PYTEST_ADDOPTS"} & set(call.env)


def test_mutation_gate_waits_for_mutmut(root: Path, env: dict[str, str]) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\n", encoding="utf-8")
    fake = FakeExecute(code=_fail_on("run"))
    assert _qa(root, env, fake, "mutation") == 1
    statuses = {s["step"]: s["status"] for s in _summary(root)["invocations"][0]["steps"]}
    assert statuses == {
        "prepare": PASSED,
        "named": PASSED,
        "mutmut-run": FAILED,
        "gate": BLOCKED,
    }


def test_failed_prepare_blocks_every_mutation_step(root: Path, env: dict[str, str]) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\n", encoding="utf-8")
    fake = FakeExecute(code=_fail_on("prepare"))
    assert _qa(root, env, fake, "mutation") == 1
    assert fake.steps() == ["mutation.prepare"]


def test_stale_mutation_outputs_are_removed(root: Path, env: dict[str, str]) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\n", encoding="utf-8")
    artifacts = root / "artifacts"
    assert _qa(root, env, FakeExecute(), "mutation") == 0
    stale = [
        artifacts / "mutation.json",
        artifacts / "cases" / "mutation-gate.json",
        artifacts / "junit" / "mutation.xml",
        artifacts / "cases" / "mutation-1.json",
    ]
    for path in stale:
        path.write_text("{}", encoding="utf-8")
    assert _qa(root, env, FakeExecute(code=_fail_on("prepare")), "mutation") == 1
    # The gate's report and its QA-05 result go with prepare, so a failed prepare leaves none.
    assert not any(path.exists() for path in stale[:2])
    assert all(path.exists() for path in stale[2:])  # named did not run, nothing replaced
    assert _qa(root, env, FakeExecute(), "mutation") == 0
    assert not any(path.exists() for path in stale[2:])


@dataclass
class GateRecordsQa05(FakeExecute):
    """Like the real gate step, a passing ``gate`` writes QA-05 as passed into ``--cases``."""

    def __call__(self, argv: Sequence[str], *, cwd: Path, env: Mapping[str, str], log: Path) -> int:
        code = super().__call__(argv, cwd=cwd, env=env, log=log)
        if "--cases" in argv and code == 0:
            cases = Path(argv[list(argv).index("--cases") + 1])
            record = mutation_gate.case_result(passed=True, run_id=env["QA_RUN_ID"])
            (cases / mutation_gate.CASES_FILE).write_text(json.dumps(record), encoding="utf-8")
        return code


def _qa05(root: Path) -> tuple[str, list[str]]:
    """QA-05's status in the run's ``cases.json`` for tier P2, and the IDs that block it."""
    run_id, results = cases_report.load_results(root / "artifacts" / "cases")
    matrix = cases_report.parse_matrix(
        json.loads((REPO / "tests" / "matrix.json").read_text(encoding="utf-8"))
    )
    report = cases_report.build_report(matrix, results, "P2", run_id=run_id)
    [status] = [case["status"] for case in report["cases"] if case["id"] == "QA-05"]
    return status, report["gate"]["blocking"]


def test_a_passing_gate_is_what_passes_qa05(root: Path, env: dict[str, str]) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\n", encoding="utf-8")
    assert _qa(root, env, GateRecordsQa05(), "mutation") == 0
    status, blocking = _qa05(root)
    assert (status, "QA-05" in blocking) == ("pass", False)


@pytest.mark.parametrize("failing", ["prepare", "run"])
def test_qa05_is_not_a_pass_when_the_gate_does_not_run(
    root: Path, env: dict[str, str], failing: str
) -> None:
    """A failed prepare or mutmut run blocks the gate: QA-05 stays missing, and blocks P2."""
    (root / "pyproject.toml").write_text("[tool.mutmut]\n", encoding="utf-8")
    fake = GateRecordsQa05(code=_fail_on(failing))
    assert _qa(root, env, fake, "mutation") == 1
    assert "mutation.gate" not in fake.steps()
    status, blocking = _qa05(root)
    assert status == "missing"
    assert "QA-05" in blocking


def test_qa05_is_not_a_pass_when_mutation_is_skipped(root: Path, env: dict[str, str]) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\n", encoding="utf-8")
    fake = GateRecordsQa05(code=lambda argv: 5 if "--collect-only" in argv else 0)
    assert _qa(root, env, fake, "all", "--tier", "P2", "--skip", "mutation") == 0
    assert not any(step.startswith("mutation.") for step in fake.steps())
    status, blocking = _qa05(root)
    assert status == "missing"
    assert "QA-05" in blocking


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
        *["check"] * 7,
        "unit",
        "test",
        "e2e",
        *["coverage-gate"] * 6,
    ]
    statuses = {
        (s["command"], s["step"]): s["status"] for s in _summary(root)["invocations"][0]["steps"]
    }
    assert statuses[("e2e", "-")] == SKIPPED
    assert ("mutation", "-") not in statuses  # not part of P0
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


@pytest.mark.parametrize(
    "content",
    ["[]", "{", '{"invocations": {}}', '{"invocations": [1]}', b"\xff", '{"invocations": []}'],
)
def test_unreadable_or_foreign_summary_is_refused(
    root: Path, env: dict[str, str], content: str | bytes, capsys: pytest.CaptureFixture[str]
) -> None:
    _qa(root, env, FakeExecute(), "unit")
    path = root / "artifacts" / "qa-summary.json"
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content, encoding="utf-8")
    fake = FakeExecute()
    assert _qa(root, env, fake, "e2e") == 2
    assert fake.calls == []
    assert path.read_bytes() == (content if isinstance(content, bytes) else content.encode())
    assert "qa-summary.json: " in capsys.readouterr().err


@pytest.mark.parametrize("code", [0, 1])
def test_summary_spoiled_during_the_run_is_not_overwritten(
    root: Path, env: dict[str, str], code: int, capsys: pytest.CaptureFixture[str]
) -> None:
    path = root / "artifacts" / "qa-summary.json"

    def spoil(argv: tuple[str, ...]) -> int:
        path.write_text("{", encoding="utf-8")
        return code

    assert _qa(root, env, FakeExecute(code=spoil), "unit") == (code or 2)
    assert path.read_text() == "{"
    assert "cannot read" in capsys.readouterr().err


def test_render() -> None:
    run = Run(Path("/r"), Path("/r/a"), "run-7", None)
    results = [
        StepResult("check", "mypy", PASSED, 0, 5.25, "logs/check.mypy.log"),
        StepResult("mutation", "mutmut", FAILED, None, 0.0, None),
    ]
    assert render(run, "all", results, "FAILED") == textwrap.dedent(
        """\
        qa all: run run-7
          check/mypy       passed         0       5.2s  logs/check.mypy.log
          mutation/mutmut  failed         -       0.0s
        qa all: FAILED"""
    )
    assert render(run, "check", [], "PASSED") == "qa check: run run-7\nqa check: PASSED"


def test_interrupt_records_the_running_step(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    def code(argv: tuple[str, ...]) -> int:
        if "mypy" in argv:
            raise KeyboardInterrupt
        return 0

    fake = FakeExecute(code=code)
    assert _qa(root, env, fake, "check") == 130
    [invocation] = _summary(root)["invocations"]
    steps = invocation["steps"]
    assert [(s["step"], s["status"]) for s in steps] == [
        ("ruff-lint", PASSED),
        ("ruff-report", PASSED),
        ("ruff-format", PASSED),
        ("mypy", INTERRUPTED),
    ]
    assert steps[-1]["exit_code"] is None
    assert steps[-1]["log"] == "logs/check.mypy.log"
    assert (invocation["interrupted"], invocation["passed"], invocation["exit_code"]) == (
        True,
        False,
        130,
    )
    assert _summary(root)["passed"] is False
    captured = capsys.readouterr()
    assert "qa check: INTERRUPTED" in captured.out
    assert "qa: interrupted" in captured.err


def test_interrupted_all_is_not_a_pass(root: Path, env: dict[str, str]) -> None:
    def code(argv: tuple[str, ...]) -> int:
        if "coverage" in argv and "run" in argv:
            raise KeyboardInterrupt
        return _clean(argv)

    assert _qa(root, env, FakeExecute(code=code), "all") == 130
    summary = _summary(root)
    [invocation] = summary["invocations"]
    assert invocation["steps"][-1]["command"] == "unit"
    assert invocation["steps"][-1]["status"] == INTERRUPTED
    assert (invocation["passed"], summary["passed"], summary["gate_passed"]) == (
        False,
        False,
        False,
    )


# --- final report (summary.json, summary.md) -----------------------------------------------


def test_every_command_rewrites_the_final_report(root: Path, env: dict[str, str]) -> None:
    env["QA_IMAGES"] = IMAGES
    assert _qa(root, env, FakeExecute(), "check") == 0
    first = _report(root)
    assert first["result"] == "in progress"  # no coverage gate yet, nothing failed
    markdown = (root / "artifacts" / "summary.md").read_text(encoding="utf-8")
    assert "- Result: in progress\n" in markdown
    assert [(s["command"], s["step"]) for s in first["steps"]][:2] == [
        ("check", "ruff-lint"),
        ("check", "ruff-report"),
    ]
    assert _qa(root, env, FakeExecute(code=_fail_on("coverage")), "unit") == 1
    report = _report(root)
    manifest = _manifest(root)
    assert report["run_id"] == manifest["run_id"]
    assert report["commit"] == SHA
    assert report["inputs_hash"] == manifest["inputs"]
    assert report["started_at"] == manifest["started_at"] == first["started_at"]
    assert report["finished_at"] >= first["finished_at"]
    assert report["tier"] is None
    assert report["images"] == {
        "status": "recorded",
        "entries": [
            {"reference": "payments-qa:ci", "id": IMAGE_ID},
            {"reference": "payments-runtime:ci", "id": "unknown"},
        ],
        "rejected": 0,
    }
    assert report["steps"][-1] == {
        "command": "unit",
        "step": "pytest",
        "status": FAILED,
        "exit_code": 1,
        "seconds": report["steps"][-1]["seconds"],
    }
    assert report["passed"] is False
    assert report["result"] == "failed"
    assert report["complete"] is False
    assert report["e2e"]["status"] == "missing"
    listed = {item["path"]: item for item in report["artifacts"]}
    assert "summary.json" not in listed
    assert "summary.md" not in listed
    assert "logs/unit.pytest.log" in listed
    summary_bytes = (root / "artifacts" / "qa-summary.json").read_bytes()
    assert listed["qa-summary.json"]["sha256"] == hashlib.sha256(summary_bytes).hexdigest()
    assert listed["qa-summary.json"]["bytes"] == len(summary_bytes)
    markdown = (root / "artifacts" / "summary.md").read_text(encoding="utf-8")
    assert markdown.startswith(f"# QA run {manifest['run_id']}\n")
    assert f"- Commit: {SHA}\n" in markdown


def test_images_are_taken_when_the_run_starts(root: Path, env: dict[str, str]) -> None:
    assert _qa(root, {**env, "QA_IMAGES": IMAGES}, FakeExecute(), "check") == 0
    later = {**env, "QA_IMAGES": f"payments-qa:other={IMAGE_ID}"}
    assert _qa(root, later, FakeExecute(), "unit") == 0
    assert _manifest(root)["images"] == _report(root)["images"]
    assert _report(root)["images"]["entries"][0]["reference"] == "payments-qa:ci"


def test_unknown_commit_and_images_are_explicit(
    root: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(qa, "_git", lambda root, *args: None)
    del env["QA_COMMIT_SHA"]
    assert _qa(root, env, FakeExecute(), "unit") == 0
    report = _report(root)
    assert (report["commit"], report["images"]["status"]) == ("unknown", "unknown")
    assert _manifest(root)["commit"] is None


def test_a_manifest_of_an_older_runner_gives_unknowns(root: Path, env: dict[str, str]) -> None:
    assert _qa(root, env, FakeExecute(), "unit") == 0
    path = root / "artifacts" / "qa-run.json"
    manifest = _manifest(root)
    del manifest["images"], manifest["started_at"]
    path.write_text(json.dumps(manifest), encoding="utf-8")
    assert _qa(root, env, FakeExecute(), "test") == 0
    report = _report(root)
    assert (report["started_at"], report["images"]["status"]) == ("unknown", "unknown")


def test_the_report_never_holds_the_environment(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    env |= {
        "QA_IMAGES": f"payments-qa:ci={IMAGE_ID} {SECRET}=sha256:{SECRET} API_KEY={SECRET}",
        "QA_COMMIT_SHA": SECRET,
        "QA_RUN_ID": "run-1",
        "DB_PASSWORD": SECRET,
    }
    (root / "artifacts").mkdir()
    assert _qa(root, env, FakeExecute(), "all") == 0
    artifacts = root / "artifacts"
    for name in ("summary.json", "summary.md", "qa-run.json", "qa-summary.json"):
        assert SECRET not in (artifacts / name).read_text(encoding="utf-8"), name
    assert SECRET not in capsys.readouterr().out
    report = _report(root)
    assert report["images"]["status"] == "invalid"
    assert report["images"]["rejected"] == 2
    assert report["tier"] == "P0"
    assert report["passed"] is True
    assert report["run_id"] == "run-1"


@pytest.mark.parametrize(
    "error", [PermissionError("denied"), UnicodeEncodeError("utf-8", "\udcff", 0, 1, "surrogate")]
)
def test_a_report_that_cannot_be_written_fails_the_command(
    root: Path,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    error: Exception,
) -> None:
    def write(**kwargs: Any) -> dict[str, Any]:
        raise error

    monkeypatch.setattr(run_report, "write", write)
    assert _qa(root, env, FakeExecute(), "unit") == 2
    assert _qa(root, env, FakeExecute(code=lambda argv: 1), "test") == 1
    name = error.__class__.__name__
    assert f"cannot write the run report ({name})" in capsys.readouterr().err
    assert len(_summary(root)["invocations"]) == 2


def test_a_rejected_e2e_summary_fails_the_command(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    secret_url = "http://webhook-mock:8080/hooks/payments?token=abc"
    assert _qa(root, env, FakeExecute(), "unit") == 0
    capsys.readouterr()
    e2e = {"scenarios": {"load_sanity": {"case": "OPS-12", "target": secret_url}}}
    (root / "artifacts" / "e2e-summary.json").write_text(json.dumps(e2e), encoding="utf-8")
    assert _qa(root, env, FakeExecute(), "e2e") == 1
    captured = capsys.readouterr()
    assert "qa: report/e2e-summary: e2e-summary.json is not anonymised:" in captured.err
    assert "$.scenarios.load_sanity.target: text is not allowed" in captured.err
    assert "qa e2e: FAILED" in captured.out
    assert secret_url not in captured.out + captured.err
    invocation = _summary(root)["invocations"][-1]
    assert (invocation["exit_code"], invocation["passed"]) == (1, False)
    assert invocation["steps"][-1] == {
        "command": "report",
        "step": "e2e-summary",
        "status": FAILED,
        "exit_code": None,
        "seconds": 0.0,
        "log": None,
    }
    report = _report(root)
    assert (report["result"], report["passed"]) == ("failed", False)
    for name in ("summary.json", "summary.md", "qa-summary.json"):
        assert secret_url not in (root / "artifacts" / name).read_text(encoding="utf-8")


def test_a_valid_e2e_summary_adds_no_step(root: Path, env: dict[str, str]) -> None:
    assert _qa(root, env, FakeExecute(), "unit") == 0
    e2e = {"mode": "qa", "scenarios": {"load_sanity": {"case": "OPS-12", "payments": 50}}}
    (root / "artifacts" / "e2e-summary.json").write_text(json.dumps(e2e), encoding="utf-8")
    assert _qa(root, env, FakeExecute(), "e2e") == 0
    assert [s["command"] for s in _summary(root)["invocations"][-1]["steps"]] == ["e2e"]
    assert _report(root)["e2e"]["status"] == "valid"


def test_an_interrupted_command_still_reports_a_rejected_e2e_summary(
    root: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    assert _qa(root, env, FakeExecute(), "unit") == 0
    (root / "artifacts" / "e2e-summary.json").write_text("{", encoding="utf-8")
    capsys.readouterr()

    def interrupt(argv: tuple[str, ...]) -> int:
        raise KeyboardInterrupt

    assert _qa(root, env, FakeExecute(code=interrupt), "e2e") == 130
    steps = _summary(root)["invocations"][-1]["steps"]
    assert [(s["command"], s["status"]) for s in steps] == [
        ("e2e", INTERRUPTED),
        ("report", FAILED),
    ]
    err = capsys.readouterr().err
    assert "qa: report/e2e-summary: e2e-summary.json is not anonymised:" in err
    assert "qa:   $: not JSON" in err
    assert "qa: interrupted" in err


def test_the_e2e_summary_is_read_once_and_reported_as_checked(
    root: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    assert _qa(root, env, FakeExecute(), "unit") == 0
    (root / "artifacts" / "e2e-summary.json").write_text("{}", encoding="utf-8")
    # What the file holds at each read: rejected for the check, harmless a moment later.
    contents: list[object] = [{"scenarios": {"s": {"target": "http://x"}}}, {}]
    monkeypatch.setattr(run_report, "_load", lambda path: contents.pop(0))
    assert _qa(root, env, FakeExecute(), "e2e") == 1
    assert contents == [{}]  # the second read never happened
    report = _report(root)
    assert report["e2e"]["status"] == "rejected"
    assert (report["result"], report["passed"]) == ("failed", False)


def _signal_handlers() -> list[object]:
    return [signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)]


def test_signals_are_held_while_the_records_are_written(
    root: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[object] = []
    write = run_report.write

    def watching(**kwargs: Any) -> dict[str, Any]:
        seen.extend(_signal_handlers())
        return write(**kwargs)

    before = _signal_handlers()
    monkeypatch.setattr(run_report, "write", watching)
    assert _qa(root, env, FakeExecute(), "unit") == 0
    assert len(seen) == 2
    assert not {*seen} & {*before, signal.SIG_IGN, signal.SIG_DFL}
    assert _signal_handlers() == before


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_a_signal_while_the_records_are_written_is_recorded_as_an_interrupt(
    root: Path,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    sig: signal.Signals,
) -> None:
    write = run_report.write
    raised: list[int] = []

    def interrupted(**kwargs: Any) -> dict[str, Any]:
        if not raised:
            raised.append(sig)
            signal.raise_signal(sig)  # Ctrl-C or ``docker stop`` in the middle of writing
        return write(**kwargs)

    monkeypatch.setattr(run_report, "write", interrupted)
    assert _qa(root, env, FakeExecute(), "unit") == 130
    summary = _summary(root)
    assert len(summary["invocations"]) == 1  # written again in place, not appended
    invocation = summary["invocations"][0]
    assert (invocation["exit_code"], invocation["interrupted"], invocation["passed"]) == (
        130,
        True,
        False,
    )
    assert summary["passed"] is False
    report = _report(root)
    assert (report["result"], report["passed"]) == ("failed", False)
    captured = capsys.readouterr()
    assert "qa unit: INTERRUPTED" in captured.out
    assert "qa: interrupted" in captured.err


def test_a_signal_after_an_interrupt_while_the_records_are_written(
    root: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    write = run_report.write
    raised: list[int] = []

    def interrupted(**kwargs: Any) -> dict[str, Any]:
        if not raised:
            raised.append(signal.SIGINT)
            signal.raise_signal(signal.SIGINT)
        return write(**kwargs)

    def stop(argv: tuple[str, ...]) -> int:
        raise KeyboardInterrupt

    monkeypatch.setattr(run_report, "write", interrupted)
    assert _qa(root, env, FakeExecute(code=stop), "unit") == 130
    assert len(_summary(root)["invocations"]) == 1


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_a_signal_during_a_step_interrupts_it(
    root: Path, env: dict[str, str], sig: signal.Signals
) -> None:
    def stop(argv: tuple[str, ...]) -> int:
        signal.raise_signal(sig)
        return 0  # never reached

    assert _qa(root, env, FakeExecute(code=stop), "unit") == 130
    steps = _summary(root)["invocations"][-1]["steps"]
    assert [(s["command"], s["status"]) for s in steps] == [("unit", INTERRUPTED)]


def test_a_second_signal_right_after_the_first_waits_for_the_records() -> None:
    with qa.signal_guard() as signals:
        with pytest.raises(KeyboardInterrupt):
            signal.raise_signal(signal.SIGINT)  # stops the step
        signal.raise_signal(signal.SIGINT)  # before the caller has even caught the first
        assert signals.received == [signal.SIGINT]


class Stray(Exception):
    """Raised by a handler that is only in place outside the guard."""


def _stray(signum: int, frame: object) -> None:
    raise Stray(signum)


@pytest.fixture
def stray_handlers() -> Iterator[None]:
    previous = {sig: signal.signal(sig, _stray) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


@pytest.mark.usefixtures("stray_handlers")
def test_a_second_signal_while_held_stops_at_once() -> None:
    with qa.signal_guard() as signals:
        signals.hold()
        signal.raise_signal(signal.SIGTERM)  # waits for the records
        with pytest.raises(Stray):
            signal.raise_signal(signal.SIGTERM)  # a write that hangs: stop now
        assert signal.getsignal(signal.SIGTERM) is _stray  # the previous handlers are back


@pytest.mark.usefixtures("stray_handlers")
def test_a_second_signal_stops_a_hung_write(
    root: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def hung(**kwargs: Any) -> dict[str, Any]:
        signal.raise_signal(signal.SIGTERM)
        signal.raise_signal(signal.SIGTERM)
        raise AssertionError("not reached")

    monkeypatch.setattr(run_report, "write", hung)
    with pytest.raises(Stray):
        _qa(root, env, FakeExecute(), "unit")


@pytest.mark.usefixtures("stray_handlers")
def test_a_signal_while_the_e2e_summary_is_checked_waits_for_the_records(
    root: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    section = run_report.e2e_section

    def interrupted(artifacts: Path) -> dict[str, Any]:
        signal.raise_signal(signal.SIGINT)
        return section(artifacts)

    monkeypatch.setattr(run_report, "e2e_section", interrupted)
    assert _qa(root, env, FakeExecute(), "unit") == 130
    invocations = _summary(root)["invocations"]
    assert [(i["exit_code"], i["interrupted"]) for i in invocations] == [(130, True)]


def test_a_signal_while_the_records_fail_to_be_written(
    root: Path,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: list[int] = []

    def broken(**kwargs: Any) -> dict[str, Any]:
        calls.append(len(calls))
        if len(calls) == 1:
            signal.raise_signal(signal.SIGTERM)
        raise OSError

    monkeypatch.setattr(run_report, "write", broken)
    assert _qa(root, env, FakeExecute(), "unit") == 130
    # qa-summary.json was written before the report failed: it is written again, and says
    # what the exit code says.
    assert calls == [0, 1]
    [invocation] = _summary(root)["invocations"]
    assert (invocation["exit_code"], invocation["interrupted"]) == (130, True)
    err = capsys.readouterr().err
    assert "cannot write the run report (OSError)" in err
    assert "qa: interrupted" in err


def test_a_signal_while_nothing_could_be_written_still_interrupts(
    root: Path,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    write = qa._write_json

    def refused(path: Path, payload: Mapping[str, Any]) -> None:
        if path.name == qa.SUMMARY:
            signal.raise_signal(signal.SIGTERM)
            raise PermissionError(path)
        write(path, payload)

    monkeypatch.setattr(qa, "_write_json", refused)
    assert _qa(root, env, FakeExecute(), "unit") == 130
    assert not (root / "artifacts" / qa.SUMMARY).exists()
    assert "qa: interrupted" in capsys.readouterr().err


@pytest.mark.usefixtures("stray_handlers")
def test_a_hung_write_after_an_interrupted_step_takes_two_more_signals(
    root: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Documented: the signal that stops a step is not counted; a reflexive second waits."""
    raised: list[int] = []

    def stop(argv: tuple[str, ...]) -> int:
        signal.raise_signal(signal.SIGINT)
        return 0  # never reached

    def hung(**kwargs: Any) -> dict[str, Any]:
        signal.raise_signal(signal.SIGINT)  # right after the first: waits for the records
        raised.append(signal.SIGINT)
        signal.raise_signal(signal.SIGINT)  # the write hangs: stop now
        raise AssertionError("not reached")

    monkeypatch.setattr(run_report, "write", hung)
    with pytest.raises(Stray):
        _qa(root, env, FakeExecute(code=stop), "unit")
    assert raised == [signal.SIGINT]


def test_a_signal_after_the_records_are_written_changes_nothing(
    root: Path,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    guard = qa.signal_guard

    @contextmanager
    def late() -> Iterator[qa.Signals]:
        with guard() as signals:
            yield signals
            signal.raise_signal(signal.SIGTERM)  # still held, but the records are final

    monkeypatch.setattr(qa, "signal_guard", late)
    assert _qa(root, env, FakeExecute(), "unit") == 0
    [invocation] = _summary(root)["invocations"]
    assert (invocation["exit_code"], invocation["interrupted"]) == (0, False)
    captured = capsys.readouterr()
    assert "qa unit: PASSED" in captured.out
    assert "qa: interrupted" not in captured.err


def test_a_failed_rewrite_after_a_signal_keeps_the_exit_code(
    root: Path,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Documented: the report may lag behind ``qa-summary.json``, which is written first."""
    write = run_report.write
    calls: list[int] = []

    def flaky(**kwargs: Any) -> dict[str, Any]:
        calls.append(len(calls))
        if len(calls) > 1:
            raise OSError
        signal.raise_signal(signal.SIGTERM)
        return write(**kwargs)

    monkeypatch.setattr(run_report, "write", flaky)
    assert _qa(root, env, FakeExecute(), "unit") == 130
    [invocation] = _summary(root)["invocations"]
    assert (invocation["exit_code"], invocation["interrupted"]) == (130, True)
    assert _report(root)["result"] == "in progress"  # the first write: not interrupted
    err = capsys.readouterr().err
    assert "cannot write the run report (OSError)" in err
    assert "qa: interrupted" in err


def test_a_summary_that_cannot_be_written(
    root: Path,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    write = qa._write_json

    def refused(path: Path, payload: Mapping[str, Any]) -> None:
        if path.name == qa.SUMMARY:
            raise PermissionError(path)
        write(path, payload)

    monkeypatch.setattr(qa, "_write_json", refused)
    assert _qa(root, env, FakeExecute(), "unit") == 2
    # Documented: a failure of its own (a failed step) is kept, not replaced by 2.
    assert _qa(root, env, FakeExecute(code=lambda argv: 1), "unit") == 1
    assert not (root / "artifacts" / qa.SUMMARY).exists()
    err = capsys.readouterr().err
    assert f"{qa.SUMMARY}: cannot write (PermissionError)" in err


def test_a_rewrite_replaces_only_its_own_record(root: Path, env: dict[str, str]) -> None:
    run = qa.open_run(root, root / "artifacts", env, fresh=True)
    own = {"command": "unit", "exit_code": 0, "interrupted": False, "steps": [], "s": 1.5}
    other = {"command": "test", "exit_code": 0, "interrupted": False, "steps": []}
    qa.write_summary(run, own)
    qa.write_summary(run, other)  # another qa in the same run directory, meanwhile
    again = own | {"exit_code": 130, "interrupted": True}
    assert qa.write_summary(run, again, replaces=own)["invocations"] == [again, other]
    # Its own record is gone (rewritten by someone else): the new one is added, nothing dropped.
    late = again | {"s": 2.5}
    assert qa.write_summary(run, late, replaces=own)["invocations"] == [again, other, late]


def test_signal_guard_restores_a_handler_installed_outside_python(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[int, object]] = []

    def fake_signal(sig: int, handler: object) -> object:
        calls.append((sig, handler))
        return None  # what signal.signal returns for a handler not installed from Python

    monkeypatch.setattr(signal, "signal", fake_signal)
    with qa.signal_guard():
        pass
    assert calls[2:] == [(signal.SIGINT, signal.SIG_DFL), (signal.SIGTERM, signal.SIG_DFL)]


def test_a_file_name_that_is_not_utf8_does_not_break_the_report(
    root: Path, env: dict[str, str]
) -> None:
    assert _qa(root, env, FakeExecute(), "unit") == 0
    logs = os.fsencode(root / "artifacts" / "logs")
    with open(os.path.join(logs, b"odd\xff.log"), "wb") as stream:  # noqa: PTH123, PTH118
        stream.write(b"x")
    assert _qa(root, env, FakeExecute(), "test") == 0
    assert "logs/odd\\xff.log" in {item["path"] for item in _report(root)["artifacts"]}


# --- commit SHA -----------------------------------------------------------------------------


def test_commit_from_the_environment(tmp_path: Path) -> None:
    assert commit_sha(tmp_path, {"QA_COMMIT_SHA": SHA.upper()}) == SHA
    assert commit_sha(tmp_path, {"QA_COMMIT_SHA": " abc1234 "}) == "abc1234"


@dataclass
class FakeGit:
    """``subprocess.run`` of :func:`qa._git`: the qa image has no git, CI passes the SHA."""

    stdout: bytes
    returncode: int = 0
    calls: list[tuple[list[str], Path]] = field(default_factory=list)

    def __call__(self, argv: list[str], *, cwd: Path, **kwargs: object) -> Any:
        assert kwargs == {"capture_output": True, "timeout": 30, "check": False}
        self.calls.append((argv, cwd))
        return subprocess.CompletedProcess(argv, self.returncode, self.stdout, b"")


def _fake_git(monkeypatch: pytest.MonkeyPatch, git: FakeGit) -> FakeGit:
    monkeypatch.setattr(shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(subprocess, "run", git)
    return git


def test_commit_from_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    git = _fake_git(monkeypatch, FakeGit(SHA.encode() + b"\n"))
    assert commit_sha(tmp_path, {"QA_COMMIT_SHA": "not-a-sha"}) == SHA
    assert commit_sha(tmp_path, {}) == SHA
    assert git.calls == [(["/usr/bin/git", "rev-parse", "HEAD"], tmp_path)] * 2


def test_environment_wins_over_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    git = _fake_git(monkeypatch, FakeGit(b"f" * 40))
    assert commit_sha(tmp_path, {"QA_COMMIT_SHA": SHA}) == SHA
    assert git.calls == []


@pytest.mark.parametrize(
    ("stdout", "returncode"),
    [(SHA.encode(), 128), (b"", 0), (b"not a sha\n", 0), (b"\xff" * 40, 0)],
)
def test_no_commit_from_a_failed_or_odd_git(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stdout: bytes, returncode: int
) -> None:
    _fake_git(monkeypatch, FakeGit(stdout, returncode))
    assert commit_sha(tmp_path, {}) is None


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
    report = json.loads((out / "summary.json").read_text())
    assert (report["run_id"], report["tier"], report["passed"]) == (run_id, "P0", True)
    listed = {item["path"]: item for item in report["artifacts"]}
    assert (
        listed["cases.json"]["sha256"]
        == hashlib.sha256((out / "cases.json").read_bytes()).hexdigest()
    )
    reports = {item["name"]: item["status"] for item in report["reports"]}
    assert reports["junit-unit"] == reports["coverage-html"] == reports["cases"] == "present"
    assert reports["junit-test"] == reports["e2e-summary"] == reports["lint"] == "missing"


def test_real_check_saves_lint_and_type_reports(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    project = tmp_path / "tiny"
    files = {
        "pyproject.toml": '[tool.mypy]\nfiles = ["src"]\nstrict = true\n',
        "src/demo/__init__.py": "",
        "src/demo/core.py": "import os\n\n\ndef half(value):\n    return value / 2\n",
    }
    for name, content in files.items():
        (project / name).parent.mkdir(parents=True, exist_ok=True)
        (project / name).write_text(content, encoding="utf-8")
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COVERAGE_", "QA_", "PYTEST_", "RUFF_", "MYPY_"))
        and key != "ARTIFACTS_DIR"
    }
    assert main(["--root", str(project), "--artifacts", "out", "check"], env=env) == 1
    capsys.readouterr()
    out = project / "out"
    findings = json.loads((out / "static" / "ruff.json").read_text(encoding="utf-8"))
    assert [item["code"] for item in findings] == ["F401"]  # `import os`
    mypy = (out / "static" / "mypy.xml").read_text(encoding="utf-8")
    assert '<testsuite errors="0" failures="1" name="mypy"' in mypy
    assert 'file="src/demo/core.py"' in mypy  # one test case per file
    assert "core.py:4: error: Function is missing a type annotation" in mypy
    statuses = {s["step"]: s["status"] for s in _summary_of(out)["invocations"][0]["steps"]}
    assert (statuses["ruff-lint"], statuses["ruff-report"], statuses["mypy"]) == (
        FAILED,
        PASSED,
        FAILED,
    )
    reports = {item["name"]: item["status"] for item in _report_of(out)["reports"]}
    assert (reports["lint"], reports["types"]) == ("present", "present")


def _summary_of(out: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((out / "qa-summary.json").read_text(encoding="utf-8"))
    return data


def _report_of(out: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((out / "summary.json").read_text(encoding="utf-8"))
    return data


# --- stale results and changed code ---------------------------------------------------------


def test_a_suite_replaces_only_its_own_previous_outputs(root: Path, env: dict[str, str]) -> None:
    assert _qa(root, env, FakeExecute(), "e2e") == 0
    artifacts = root / "artifacts"
    stale = [
        "coverage/.coverage.unit.host.pid1.Xa.Hb",
        "cases/unit-1.json",
        "junit/unit.xml",
    ]
    kept = [
        "coverage/.coverage.test.host.pid2.Xa.Hb",
        "coverage/.coverage",
        "cases/test-2.json",
        "cases/unittest-3.json",
        "junit/test.xml",
    ]
    for name in stale + kept:
        (artifacts / name).write_text("old", encoding="utf-8")
    seen: list[list[str]] = []

    def code(argv: tuple[str, ...]) -> int:
        seen.append([name for name in stale + kept if (artifacts / name).exists()])
        return 0

    assert _qa(root, env, FakeExecute(code=code), "unit") == 0
    assert seen == [kept]  # deleted before pytest started


def test_a_blocked_step_cleans_nothing(tmp_path: Path) -> None:
    run = Run(tmp_path, tmp_path, "r", None)
    (tmp_path / "old.txt").write_text("x", encoding="utf-8")
    steps = [
        qa.Step("first", ("x",)),
        qa.Step("second", ("y",), needs=("first",), clean=("old.txt",)),
    ]
    results: list[StepResult] = []
    fake = FakeExecute(code=lambda argv: 1)
    qa.run_steps(run, "c", steps, base_env={}, execute=fake, results=results)
    assert [r.status for r in results] == [FAILED, BLOCKED]
    assert (tmp_path / "old.txt").exists()


def _project(path: Path) -> Path:
    """A project outside git, as in the qa image (built without ``.git``)."""
    for name, text in {
        "pyproject.toml": "[project]\nname = 'x'\n",
        "uv.lock": "version = 1\n",
        "src/pkg/__init__.py": "A = 1\n",
        "tests/test_a.py": "def test_a() -> None: ...\n",
        "tools/run.sh": "#!/bin/sh\n",
        "contracts/api.yaml": "openapi: 3.1.0\n",
        "README.md": "readme\n",
    }.items():
        (path / name).parent.mkdir(parents=True, exist_ok=True)
        (path / name).write_text(text, encoding="utf-8")
    return path


def _hash(root: Path, artifacts: str = "artifacts") -> str | None:
    return qa.inputs_hash(root, root / artifacts)


def test_inputs_hash_follows_code_tests_and_configuration(tmp_path: Path) -> None:
    root = _project(tmp_path)
    clean = _hash(root)
    assert clean is not None
    assert re.fullmatch(r"[0-9a-f]{64}", clean)
    for name in ("src/pkg/__init__.py", "tests/test_a.py", "uv.lock", "pyproject.toml"):
        path = root / name
        before = path.read_bytes()
        path.write_bytes(before + b"# changed\n")
        assert _hash(root) != clean, name
        path.write_bytes(before)
        assert _hash(root) == clean, name
    for name in (
        "src/pkg/new.py",
        "mock/app.py",
        "migrations/0001.sql",
        "docs/payments-test-plan-v1.2.md",
        "ruff.toml",
        "a.ini",
        "conftest.py",
        "noxfile.py",
    ):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text("x\n", encoding="utf-8")
        assert _hash(root) != clean, name
        (root / name).unlink()
    assert _hash(root) == clean
    (root / "tests" / "test_a.py").rename(root / "tests" / "test_b.py")
    assert _hash(root) != clean


def test_inputs_hash_follows_the_exec_bit_and_symlinks(tmp_path: Path) -> None:
    root = _project(tmp_path)
    clean = _hash(root)
    script = root / "tools" / "run.sh"
    script.chmod(0o755)
    assert _hash(root) != clean
    script.chmod(0o644)
    assert _hash(root) == clean
    (root / "src" / "link.py").symlink_to("pkg/__init__.py")
    linked = _hash(root)
    assert linked not in (None, clean)
    (root / "src" / "link.py").unlink()
    (root / "src" / "link.py").symlink_to("pkg/../pkg/__init__.py")  # same file, other target
    assert _hash(root) not in (None, clean, linked)
    (root / "src" / "link.py").unlink()
    assert _hash(root) == clean


def test_inputs_hash_follows_the_content_behind_a_link(tmp_path: Path) -> None:
    root = _project(tmp_path)
    (root / "shared.txt").write_text("A = 1\n", encoding="utf-8")  # not an input itself
    (root / "src" / "shared.py").symlink_to(root / "shared.txt")
    linked = _hash(root)
    assert linked is not None
    (root / "shared.txt").write_text("A = 2\n", encoding="utf-8")  # same link, other code
    assert _hash(root) not in (None, linked)


@pytest.mark.parametrize(
    ("make", "reason"),
    [
        (lambda outside: outside.mkdir(), "links out of the project"),
        (lambda outside: outside.write_text("A = 1\n"), "links out of the project"),
        (lambda outside: None, "cannot read (FileNotFoundError)"),  # dangling
    ],
    ids=["directory", "file", "dangling"],
)
def test_inputs_hash_refuses_links_it_cannot_follow_safely(
    tmp_path: Path, make: Callable[[Path], object], reason: str
) -> None:
    root = _project(tmp_path / "project")
    outside = tmp_path / "elsewhere"
    make(outside)
    (root / "src" / "linked").symlink_to(outside)
    with pytest.raises(qa.Unhashable, match=f"^{re.escape(f'src/linked: {reason}')}$"):
        qa.inputs_digest(root, root / "artifacts")
    assert _hash(root) is None


@pytest.mark.parametrize(
    ("links", "where"),
    [
        ({"src/a.py": "b.py", "src/b.py": "a.py"}, "src/a.py"),
        ({"mock": "mock"}, "mock"),
    ],
    ids=["pair", "itself"],
)
def test_inputs_hash_names_a_symlink_loop(
    tmp_path: Path, links: dict[str, str], where: str
) -> None:
    root = _project(tmp_path)
    for name, target in links.items():
        (root / name).symlink_to(target)
    with pytest.raises(qa.Unhashable, match=f"^{re.escape(where)}: symlink loop \\(OSError\\)$"):
        qa.inputs_digest(root, root / "artifacts")


@pytest.mark.parametrize(
    ("target", "into"),
    [
        ("artifacts/coverage/.coverage", "the run directory"),
        ("src/pkg/__pycache__/m.cpython-314.pyc", "__pycache__"),
        ("tests/.hypothesis/examples/x", ".hypothesis"),
        (".venv/lib/x.py", ".venv"),
    ],
)
def test_inputs_hash_refuses_links_into_what_it_leaves_out(
    tmp_path: Path, target: str, into: str
) -> None:
    """Their content would change, or a run would rewrite it, without changing the hash."""
    root = _project(tmp_path)
    (root / target).parent.mkdir(parents=True, exist_ok=True)
    (root / target).write_text("A = 1\n", encoding="utf-8")
    (root / "src" / "linked.py").symlink_to(root / target)
    reason = f"src/linked.py: links into {into}, which is not hashed"
    with pytest.raises(qa.Unhashable, match=f"^{re.escape(reason)}$"):
        qa.inputs_digest(root, root / "artifacts")


@pytest.mark.parametrize("where", ["src/linked", "mock"])
def test_inputs_hash_refuses_a_link_to_a_directory(tmp_path: Path, where: str) -> None:
    root = _project(tmp_path)
    (root / where).symlink_to(root / "contracts", target_is_directory=True)  # not walked
    with pytest.raises(qa.Unhashable, match=f"^{where}: not a regular file"):
        qa.inputs_digest(root, root / "artifacts")


@pytest.mark.parametrize("where", ["src/pipe.py", "mock"])
def test_inputs_hash_does_not_hang_on_a_fifo(tmp_path: Path, where: str) -> None:
    root = _project(tmp_path)
    os.mkfifo(root / where)  # nobody writes: a blocking open would hang here
    with pytest.raises(qa.Unhashable, match=f"^{where}: not a regular file"):
        qa.inputs_digest(root, root / "artifacts")


def test_inputs_hash_does_not_read_a_device(tmp_path: Path) -> None:
    root = _project(tmp_path)
    (root / "src" / "zero.py").symlink_to("/dev/zero")  # would read without end
    with pytest.raises(qa.Unhashable, match=r"^src/zero\.py: links out of the project$"):
        qa.inputs_digest(root, root / "artifacts")


def test_inputs_hash_does_not_hang_on_a_link_to_a_fifo_in_the_project(tmp_path: Path) -> None:
    root = _project(tmp_path)
    os.mkfifo(root / "pipe")  # not an input itself, and nobody writes
    (root / "src" / "pipe.py").symlink_to(root / "pipe")
    with pytest.raises(qa.Unhashable, match=r"^src/pipe\.py: not a regular file"):
        qa.inputs_digest(root, root / "artifacts")


def test_inputs_hash_of_an_input_that_is_a_file_or_a_link(tmp_path: Path) -> None:
    root = _project(tmp_path)
    clean = _hash(root)
    (root / "mock").write_text("not a directory\n", encoding="utf-8")
    as_file = _hash(root)
    assert as_file not in (None, clean)
    (root / "mock").unlink()
    (root / "mock").symlink_to(root / "tools" / "run.sh")
    assert _hash(root) not in (None, clean, as_file)


def test_inputs_hash_ignores_caches_outputs_and_other_files(tmp_path: Path) -> None:
    root = _project(tmp_path)
    clean = _hash(root)
    for name in (
        "src/pkg/__pycache__/__init__.cpython-314.pyc",
        "tests/__pycache__/test_a.cpython-314-pytest.pyc",
        "tests/.hypothesis/examples/x",
        "tests/old.pyc",
        "src/.venv/lib/x.py",
        ".pytest_cache/v/cache/lastfailed",
        "artifacts/qa-run.json",
        "artifacts/coverage/.coverage.unit.h.pid1.X1",
        "README.md",
        "notes/plan.md",
        "scripts/x.py",
    ):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text("x\n", encoding="utf-8")
    assert _hash(root) == clean


def test_inputs_hash_ignores_a_run_directory_among_the_inputs(tmp_path: Path) -> None:
    root = _project(tmp_path)
    clean = _hash(root, "tests/out")
    (root / "tests" / "out" / "logs").mkdir(parents=True)
    (root / "tests" / "out" / "logs" / "unit.pytest.log").write_text("x\n", encoding="utf-8")
    assert _hash(root, "tests/out") == clean
    assert qa.inputs_hash(root, root / "tests" / "out" / "logs" / "unit.pytest.log") == clean
    assert _hash(root, "elsewhere") != clean


def test_inputs_hash_of_an_unreadable_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _project(tmp_path)
    original = run_report.open_regular

    def open_regular(path: Path) -> tuple[int, os.stat_result]:
        if path.name == "test_a.py":
            raise PermissionError(path)
        return original(path)

    monkeypatch.setattr(run_report, "open_regular", open_regular)
    with pytest.raises(qa.Unhashable, match=r"^tests/test_a\.py: cannot read \(PermissionError\)$"):
        qa.inputs_digest(root, root / "artifacts")
    assert _hash(root) is None


def test_inputs_hash_of_an_unreadable_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _project(tmp_path)
    walk = os.walk

    def failing_walk(top: Path, onerror: Callable[[OSError], None]) -> Any:
        if Path(top).name == "tests":
            onerror(PermissionError(top))
        return walk(top, onerror=onerror)

    monkeypatch.setattr(os, "walk", failing_walk)
    assert _hash(root) is None


def test_changed_inputs_stop_a_continued_run_outside_git(
    tmp_path: Path, env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    root = _project(tmp_path)
    del env["QA_COMMIT_SHA"]
    base = ["--root", str(root), "--artifacts", "out"]
    assert main([*base, "unit"], env=env, execute=FakeExecute()) == 0
    manifest = json.loads((root / "out" / "qa-run.json").read_text())
    assert (manifest["commit"], manifest["inputs"]) == (None, _hash(root, "out"))
    assert main([*base, "test"], env=env, execute=FakeExecute()) == 0  # its own files are fine
    (root / "src" / "pkg" / "__pycache__").mkdir()
    (root / "src" / "pkg" / "__pycache__" / "x.pyc").write_bytes(b"\0")
    assert main([*base, "test"], env=env, execute=FakeExecute()) == 0
    (root / "src" / "pkg" / "__init__.py").write_text("A = 2\n", encoding="utf-8")
    fake = FakeExecute()
    assert main([*base, "coverage-gate"], env=env, execute=fake) == 2
    assert fake.calls == []
    assert "changed since this run started" in capsys.readouterr().err
    (root / "src" / "pkg" / "__init__.py").write_text("A = 1\n", encoding="utf-8")
    assert main([*base, "coverage-gate"], env=env, execute=FakeExecute()) == 0


# --- what the summary calls a pass ----------------------------------------------------------


def test_summary_passes_only_with_a_fresh_gate(root: Path, env: dict[str, str]) -> None:
    _qa(root, env, FakeExecute(), "unit")
    assert (_summary(root)["passed"], _summary(root)["gate_passed"]) == (False, False)
    _qa(root, env, FakeExecute(), "coverage-gate", "--tier", "P0")
    summary = _summary(root)
    assert (summary["passed"], summary["gate_passed"]) == (True, True)
    assert summary["invocations"][-1]["tier"] == "P0"
    _qa(root, env, FakeExecute(), "test")  # results changed after the gate
    assert _summary(root)["passed"] is False
    _qa(root, env, FakeExecute(), "coverage-gate")
    assert _summary(root)["passed"] is True


def test_empty_suite_exits_zero_but_is_not_a_pass(root: Path, env: dict[str, str]) -> None:
    assert _qa(root, env, FakeExecute(code=lambda argv: 5), "test") == 0
    [invocation] = _summary(root)["invocations"]
    assert (invocation["exit_code"], invocation["passed"]) == (0, False)
    assert invocation["steps"][0]["status"] == NO_TESTS


def test_failed_case_report_fails_the_summary(root: Path, env: dict[str, str]) -> None:
    fake = FakeExecute(code=_fail_on("payments.tools.cases_report"))
    assert _qa(root, env, fake, "coverage-gate") == 1
    assert (_summary(root)["gate_passed"], _summary(root)["passed"]) == (False, False)


def test_skipped_commands_exit_zero_but_are_not_a_pass(root: Path, env: dict[str, str]) -> None:
    assert _qa(root, env, FakeExecute(), "all", "--skip", "e2e") == 0
    summary = _summary(root)
    assert summary["invocations"][0]["passed"] is False
    assert summary["gate_passed"] is True
    assert summary["passed"] is True  # exit codes are 0 and the gate ran last


def test_gate_verdict_ignores_malformed_invocations() -> None:
    assert qa._gate_passed([{"command": "unit"}, {"steps": "x"}]) is False


@pytest.mark.parametrize("tier", ["P1", "P2"])
def test_from_p1_the_summary_needs_the_mutation_gate(
    root: Path, env: dict[str, str], tier: str
) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\n", encoding="utf-8")
    _qa(root, env, FakeExecute(), "unit")
    assert _qa(root, env, FakeExecute(), "coverage-gate", "--tier", tier) == 0
    assert (_summary(root)["gate_passed"], _summary(root)["passed"]) == (False, False)
    assert _qa(root, env, FakeExecute(), "mutation") == 0
    assert _summary(root)["passed"] is False  # the coverage gate has to follow it
    assert _qa(root, env, FakeExecute(), "coverage-gate", "--tier", tier) == 0
    assert (_summary(root)["gate_passed"], _summary(root)["passed"]) == (True, True)
    assert _report(root)["passed"] is True


def test_skipping_mutation_from_p1_exits_zero_but_is_not_a_pass(
    root: Path, env: dict[str, str]
) -> None:
    (root / "pyproject.toml").write_text("[tool.mutmut]\n", encoding="utf-8")
    assert _qa(root, env, FakeExecute(), "all", "--tier", "P1", "--skip", "mutation") == 0
    summary = _summary(root)
    assert (summary["gate_passed"], summary["passed"]) == (False, False)
    report = _report(root)
    assert (report["result"], report["passed"], report["complete"]) == ("in progress", False, False)
    assert {item["name"]: item["status"] for item in report["reports"]}["mutation"] == "missing"


def _gate_run(tier: object) -> dict[str, Any]:
    steps = [("cases-report", PASSED), ("coverage-gate", PASSED)]
    return {
        "tier": tier,
        "steps": [{"command": "coverage-gate", "step": n, "status": s} for n, s in steps],
    }


def _mutation_run(*steps: tuple[str, str]) -> dict[str, Any]:
    return {"steps": [{"command": "mutation", "step": n, "status": s} for n, s in steps]}


def test_the_latest_mutation_gate_is_what_counts() -> None:
    passed = _mutation_run(("prepare", PASSED), ("gate", PASSED))
    assert qa._gate_passed([passed, _gate_run("P1")]) is True
    assert qa._gate_passed([_gate_run("P0")]) is True  # P0 does not need it
    assert qa._gate_passed([_gate_run(None)]) is False  # an unknown tier needs it too
    assert qa._gate_passed([passed, _mutation_run(("-", SKIPPED)), _gate_run("P1")]) is True
    for again in (
        _mutation_run(("prepare", FAILED), ("gate", BLOCKED)),
        _mutation_run(("mutmut", FAILED)),  # not configured
        _mutation_run(("prepare", PASSED), ("named", INTERRUPTED)),
    ):
        assert qa._gate_passed([passed, again, _gate_run("P1")]) is False
        assert qa._gate_passed([passed, again, _gate_run("P0")]) is True


# --- pytest arguments that would change a suite ---------------------------------------------


@pytest.mark.parametrize(
    "args",
    [
        ["-m", "unit"],
        ["-mintegration"],
        ["-p", "no:cases"],
        ["-pno:tests.plugins.cases"],
        ["-xp", "no:cases"],
        ["-vvm", "x"],
        ["--junitxml=other.xml"],
        ["--junit-xml", "other.xml"],
        ["--noconftest"],
        ["-c", "other.ini"],
        ["--config-file=other.ini"],
        ["-o", "addopts="],
        ["--override-ini=markers="],
        ["--rootdir=/"],
        ["--confcutdir", "tests/unit"],
        ["-k", "IDE", "-m", "e2e"],
        ["--co"],
        ["--collect-only"],
        ["--setup-plan"],
        ["--setup-only"],
        ["--fixtures"],
        ["--funcargs"],
        ["--fixtures-per-test"],
        ["--cache-show=*"],
        ["--markers"],
        ["--version"],
        ["-V"],
        ["-xh"],
        ["--collectonly"],
        ["--setuponly"],
        ["--setupplan"],
        ["--pdb"],
        ["--trace"],
        ["--lf"],
        ["--last-failed"],
        ["--ff"],
        ["--lfnf=all"],
        ["--sw"],
        ["--stepwise-skip"],
        ["--ignore=tests/integration"],
        ["--ignore-glob", "*_e2e.py"],
        ["--deselect", "tests/unit/test_money.py::test_x"],
        ["--junit-prefix=x"],
        ["@args.txt"],
        ["-k", "@args.txt"],
        ["--", "@args.txt"],
    ],
)
def test_suite_option_overrides_are_refused(
    root: Path, env: dict[str, str], args: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    fake = FakeExecute()
    with pytest.raises(SystemExit) as exc_info:
        _qa(root, env, fake, "unit", *args)
    assert exc_info.value.code == 2
    assert fake.calls == []
    assert "would change what the suite runs or records" in capsys.readouterr().err


@pytest.mark.parametrize(
    "args",
    [
        ["-k", "money or pay"],
        ["-kmp"],  # the value of -k
        ["-x", "-vv", "-q"],
        ["-rA", "-Wmp"],
        ["--maxfail=1", "--exitfirst", "--setup-show"],
        ["--", "-m"],
        ["tests/unit/test_money.py::test_x"],
        ["-"],
        ["-k", "x@y"],
        ["--setup-show", "--collect-in-virtualenv"],
    ],
)
def test_ordinary_pytest_arguments_are_fine(args: list[str]) -> None:
    assert qa.forbidden_pytest_arg(args) is None


def _pytest_options() -> list[tuple[tuple[str, ...], bool]]:
    """Each option of the installed pytest and its plugins: strings, whether it takes a value."""
    config = get_config([])
    config.pluginmanager.load_setuptools_entrypoints("pytest11")
    actions = config._parser.optparser._actions
    return [(tuple(a.option_strings), a.nargs != 0) for a in actions if a.option_strings]


def test_every_alias_of_a_refused_option_is_refused() -> None:
    """Checked against pytest's own parser, so a new alias in a pytest release cannot slip by."""
    options = [names for names, _ in _pytest_options()]
    known = {name for names in options for name in names}
    assert "--timeout" in known  # plugin options are there too
    assert known >= qa._FORBIDDEN_LONG
    assert {f"-{char}" for char in qa._FORBIDDEN_SHORT} <= known
    refused = [names for names in options if any(qa.forbidden_pytest_arg([n]) for n in names)]
    assert len(refused) > 20
    for names in refused:
        assert [qa.forbidden_pytest_arg([name]) for name in names] == list(names)


def test_short_options_with_a_value_match_pytest() -> None:
    """Such an option ends a cluster: ``-kmp`` selects tests by ``mp``, it sets no ``-m``."""
    with_value = {
        name[1]
        for names, takes_value in _pytest_options()
        if takes_value
        for name in names
        if len(name) == 2
    }
    assert with_value == set(qa._VALUE_SHORT)


def test_pytest_help_is_refused_too() -> None:
    """``qa unit --help`` shows the runner's own help; pytest's is refused if it gets through."""
    assert qa.forbidden_pytest_arg(["--help"]) == "--help"
    assert qa.forbidden_pytest_arg(["-h"]) == "-h"
