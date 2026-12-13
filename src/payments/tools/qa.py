"""Entrypoint of the ``qa`` image (spec §8.3; test plan §9; plan task 1.9).

Commands, in the order CI runs them, each one a separate ``docker compose run qa <command>``:

``check``
    Ruff lint and format check, strict mypy, ``uv lock --check``, static contract checks, and a
    guard that every test carries a level marker (a test without one never runs in any suite).
``unit``
    ``unit or property or contract`` tests under coverage, no infrastructure.
``test``
    ``integration or concurrency or fault`` tests under coverage, real PostgreSQL and RabbitMQ.
``e2e``
    ``e2e`` tests against the running containers; not measured (test plan §9.1).
``mutation``
    mutmut over the critical set (§9.5); fails until ``[tool.mutmut]`` is configured.
``coverage-gate``
    ``coverage combine``, ``coverage.json``/``coverage.xml``/HTML, ``cases.json`` for the tier
    and the coverage gate (``--tier P0`` by default, ``P1``/``P2`` on request).
``all``
    Everything above in that order for a local run; ``mutation`` only from tier P1. A failed
    command does not stop the next one, so the reports always show the whole picture.

Arguments after ``unit``, ``test`` and ``e2e`` go to pytest unchanged (``qa test -k IDE``).

**Run directory.** Reports and coverage data go to ``--artifacts`` (``$ARTIFACTS_DIR``,
``artifacts`` by default), which CI mounts and empties before ``qa check``. ``check`` and
``all`` start a run and refuse a directory that is not empty (§9.4). They write
``qa-run.json`` with a fresh run ID (``$QA_RUN_ID`` when CI sets one, otherwise UTC time plus
random hex) and the commit SHA; the other commands continue that run, or start one in an empty
directory. Every pytest process gets the run ID, so ``cases_report`` never merges results of
another run. Layout::

    qa-run.json  qa-summary.json        run ID, commit; every step with status and exit code
    logs/<command>.<step>.log           full output of each step (lint and mypy included)
    junit/<suite>.xml  cases/*.json     JUnit XML and per-process case results
    coverage/.coverage.<host>.pid<pid>.<random>   one data file per measured process
    coverage/.coverage  coverage.json  coverage.xml  coverage-html/
    cases.json  coverage-gate.json  hypothesis/

**Coverage of child processes** (spike 0.6, ``tests/unit/test_coverage_processes.py``).
``unit`` and ``test`` run ``coverage run -m pytest`` from the project root with
``COVERAGE_FILE`` pointing into ``coverage/``. ``patch = ["subprocess"]`` in
``pyproject.toml`` measures every Python child that inherits the environment (uvicorn, the
worker, tools started by tests), whatever its cwd. A child must inherit ``os.environ``; data is
saved at interpreter exit, so a process killed by SIGKILL or by an unhandled SIGTERM is lost
and its branches need a controlled twin test (§9.1). ``combine`` runs in the same root, which
turns every path into ``src/payments/...``. Runtime containers carry no coverage and are not
measured. The package must be imported from ``src/`` (an editable install), or nothing is
attributed and the gate reports every module as not measured.

The exit code is 0 when every step passed (or a suite had no tests yet: the case and coverage
gates catch missing tests), 1 when any step failed, 2 on bad usage. Output of the steps is
passed through as is; the runner itself prints commands, statuses and paths, never the
environment.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import shlex
import shutil
import signal
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType
from typing import IO, Any, Final, NoReturn, Protocol, cast

from payments.tools.cases_report import TIERS, ReportError, tier_rank, validate_run_id

COMMANDS: Final = ("check", "unit", "test", "e2e", "mutation", "coverage-gate")
LEVEL_MARKERS: Final = (
    "unit",
    "property",
    "contract",
    "integration",
    "concurrency",
    "fault",
    "e2e",
)
MANIFEST: Final = "qa-run.json"
SUMMARY: Final = "qa-summary.json"
PASSED: Final = "passed"
NO_TESTS: Final = "no-tests"
FAILED: Final = "failed"
BLOCKED: Final = "blocked"
SKIPPED: Final = "skipped"
OK_STATUSES: Final = frozenset({PASSED, NO_TESTS, SKIPPED})
EXIT_NO_TESTS: Final = 5  # pytest.ExitCode.NO_TESTS_COLLECTED
EXIT_CANNOT_START: Final = 127
_STOP_TIMEOUT: Final = 10.0
_COMMIT_RE: Final = re.compile(r"[0-9a-f]{7,40}")
# Variables of an outer coverage process; a suite is measured by its own ``coverage run``.
_OUTER_COVERAGE: Final = ("COVERAGE_PROCESS_START", "COVERAGE_PROCESS_CONFIG")


@dataclass(frozen=True, slots=True)
class Suite:
    markers: str
    measured: bool


SUITES: Final = {
    "unit": Suite("unit or property or contract", measured=True),
    "test": Suite("integration or concurrency or fault", measured=True),
    "e2e": Suite("e2e", measured=False),
}


class UsageError(Exception):
    """The run cannot start: bad root, artifacts directory or run ID."""


@dataclass(frozen=True, slots=True)
class Step:
    """One process to run. ``outcomes`` maps exit codes to statuses; others mean failure."""

    name: str
    argv: tuple[str, ...]
    env: Mapping[str, str] = field(default_factory=dict)
    outcomes: Mapping[int, str] = field(default_factory=lambda: {0: PASSED})
    needs: tuple[str, ...] = ()
    hint: str = ""
    # Set when the step cannot run at all; it is then reported as failed with this reason.
    unavailable: str = ""


@dataclass(frozen=True, slots=True)
class StepResult:
    command: str
    step: str
    status: str
    exit_code: int | None
    seconds: float
    log: str | None


@dataclass(frozen=True, slots=True)
class Run:
    root: Path
    artifacts: Path
    run_id: str
    commit: str | None
    python: str = sys.executable

    def path(self, *parts: str) -> str:
        return str(self.artifacts.joinpath(*parts))


class Execute(Protocol):
    def __call__(
        self, argv: Sequence[str], *, cwd: Path, env: Mapping[str, str], log: Path
    ) -> int: ...


# --- running processes ----------------------------------------------------------------------


def _stop(process: subprocess.Popen[str]) -> None:
    process.terminate()
    try:
        process.wait(timeout=_STOP_TIMEOUT)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def execute(argv: Sequence[str], *, cwd: Path, env: Mapping[str, str], log: Path) -> int:
    """Run ``argv``, copy its combined output to stdout and to ``log``; return the exit code.

    A program that cannot be started gives 127. If the runner is interrupted (Ctrl-C, or
    SIGTERM from ``docker stop``), the child is terminated, then killed after 10 s.
    """
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("w", encoding="utf-8") as sink:
        try:
            process = subprocess.Popen(  # noqa: S603 - argv is built by this module
                list(argv),
                cwd=cwd,
                env=dict(env),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
        except OSError as exc:
            message = f"qa: cannot start {argv[0]}: {exc.__class__.__name__}\n"
            sink.write(message)
            sys.stdout.write(message)
            return EXIT_CANNOT_START
        stream = cast("IO[str]", process.stdout)  # stdout=PIPE
        try:
            for line in stream:
                sys.stdout.write(line)
                sink.write(line)
            return process.wait()
        except BaseException:
            _stop(process)
            raise
        finally:
            stream.close()
            sys.stdout.flush()


def step_env(run: Run, base: Mapping[str, str], extra: Mapping[str, str]) -> dict[str, str]:
    """Environment of a step: ``base`` without outer coverage variables, plus the run's own."""
    env = {key: value for key, value in base.items() if key not in _OUTER_COVERAGE}
    env.update(
        QA_RUN_ID=run.run_id,
        ARTIFACTS_DIR=str(run.artifacts),
        COVERAGE_FILE=run.path("coverage", ".coverage"),
    )
    env.update(extra)
    return env


def run_steps(
    run: Run,
    command: str,
    steps: Sequence[Step],
    *,
    base_env: Mapping[str, str],
    execute: Execute,
    results: list[StepResult],
) -> None:
    """Run ``steps`` in order, appending to ``results`` as each finishes."""
    statuses: dict[str, str] = {}
    for step in steps:
        log_name = f"logs/{command}.{step.name}.log"
        started = time.monotonic()
        code: int | None = None
        if step.unavailable:
            print(f"qa: {command}/{step.name}: {step.unavailable}")
            status, log = FAILED, None
        elif blocking := [name for name in step.needs if statuses.get(name) not in OK_STATUSES]:
            print(f"qa: {command}/{step.name}: not run, needs {', '.join(blocking)}")
            status, log = BLOCKED, None
        else:
            print(f"qa: {command}/{step.name}: {shlex.join(step.argv)}", flush=True)
            code = execute(
                step.argv,
                cwd=run.root,
                env=step_env(run, base_env, step.env),
                log=run.artifacts / log_name,
            )
            status, log = step.outcomes.get(code, FAILED), log_name
            if status == FAILED and step.hint:
                print(f"qa: {command}/{step.name}: {step.hint}")
        statuses[step.name] = status
        seconds = round(time.monotonic() - started, 3)
        results.append(StepResult(command, step.name, status, code, seconds, log))


# --- what each command runs -----------------------------------------------------------------


def check_steps(run: Run) -> list[Step]:
    py = run.python
    unmarked = f"not ({' or '.join(LEVEL_MARKERS)})"
    return [
        Step("ruff-lint", (py, "-m", "ruff", "check", "--no-cache", ".")),
        Step("ruff-format", (py, "-m", "ruff", "format", "--check", "--no-cache", ".")),
        Step("mypy", (py, "-m", "mypy", "--cache-dir", os.devnull)),
        # The qa container sits on internal networks only, so the check must not need an index.
        Step("lock", (shutil.which("uv") or "uv", "lock", "--check", "--offline")),
        Step("contracts", (py, "tools/check_contracts.py")),
        Step(
            "markers",
            (py, "-m", "pytest", "--collect-only", "-q", "-m", unmarked),
            outcomes={EXIT_NO_TESTS: PASSED},
            hint=f"the tests listed above have none of the markers {', '.join(LEVEL_MARKERS)}"
            " and would never run in a qa suite",
        ),
    ]


def suite_steps(run: Run, suite: str, pytest_args: Sequence[str]) -> list[Step]:
    spec = SUITES[suite]
    pytest = (
        "-m",
        "pytest",
        "-m",
        spec.markers,
        f"--junitxml={run.path('junit', f'{suite}.xml')}",
        *pytest_args,
    )
    prefix = ("-m", "coverage", "run") if spec.measured else ()
    return [
        Step(
            "pytest",
            (run.python, *prefix, *pytest),
            env={"QA_SUITE": suite},
            outcomes={0: PASSED, EXIT_NO_TESTS: NO_TESTS},
        )
    ]


def mutation_configured(root: Path) -> bool:
    try:
        with (root / "pyproject.toml").open("rb") as stream:
            data = tomllib.load(stream)
    except OSError, tomllib.TOMLDecodeError:
        return False
    tool = data.get("tool")
    return isinstance(tool, dict) and isinstance(tool.get("mutmut"), dict)


def mutation_steps(run: Run) -> list[Step]:
    if not mutation_configured(run.root):
        reason = "mutation testing is not configured: add [tool.mutmut] (test plan §9.5)"
        return [Step("mutmut", (), unavailable=reason)]
    py = run.python
    return [
        Step("mutmut-run", (py, "-m", "mutmut", "run")),
        Step("mutmut-results", (py, "-m", "mutmut", "results")),
    ]


def gate_steps(
    run: Run, tier: str, *, strict: bool = False, matrix: Path, gate_config: Path
) -> list[Step]:
    py = run.python
    data = f"--data-file={run.path('coverage', '.coverage')}"
    report = (py, "-m", "coverage")
    cases = (
        *(py, "-m", "payments.tools.cases_report"),
        *("--matrix", str(matrix), "--results", run.path("cases")),
        *("--out", run.path("cases.json"), "--tier", tier, "--run-id", run.run_id),
    )
    gate = (
        *(py, "-m", "payments.tools.coverage_gate"),
        *("--coverage-json", run.path("coverage.json"), "--tier", tier),
        *("--config", str(gate_config), "--cases-json", run.path("cases.json")),
        *("--out", run.path("coverage-gate.json"), *(["--strict"] if strict else [])),
    )
    combined = ("combine",)
    return [
        Step(
            "combine",
            (*report, "combine", "--keep", data, run.path("coverage")),
            hint="no coverage data: run 'qa unit' and 'qa test' in this run first",
        ),
        Step(
            "coverage-json",
            (*report, "json", "--keep-combined", data, "-o", run.path("coverage.json")),
            needs=combined,
        ),
        Step(
            "coverage-xml",
            (*report, "xml", "--keep-combined", data, "-o", run.path("coverage.xml")),
            needs=combined,
        ),
        Step(
            "coverage-html",
            (*report, "html", "--keep-combined", data, "-d", run.path("coverage-html")),
            needs=combined,
        ),
        Step("cases-report", cases),
        Step("coverage-gate", gate, needs=("coverage-json",)),
    ]


def plan_all(tier: str, skip: Sequence[str]) -> list[str]:
    """Commands of ``qa all`` in CI order; ``mutation`` only where the tier requires it."""
    commands = [name for name in COMMANDS if name != "mutation" or tier_rank(tier) >= 1]
    return [name for name in commands if name not in skip]


# --- the run directory ----------------------------------------------------------------------


def new_run_id(now: datetime | None = None) -> str:
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{secrets.token_hex(4)}"


def commit_sha(root: Path, env: Mapping[str, str]) -> str | None:
    """``$QA_COMMIT_SHA`` if it looks like a SHA, else ``git rev-parse HEAD``, else ``None``."""
    given = env.get("QA_COMMIT_SHA", "").strip().lower()
    if _COMMIT_RE.fullmatch(given):
        return given
    git = shutil.which("git")
    if git is None:
        return None
    try:
        done = subprocess.run(  # noqa: S603 - fixed arguments
            [git, "rev-parse", "HEAD"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except OSError, subprocess.TimeoutExpired:
        return None
    sha = done.stdout.strip()
    return sha if done.returncode == 0 and _COMMIT_RE.fullmatch(sha) else None


def _is_empty(directory: Path) -> bool:
    return not directory.exists() or (directory.is_dir() and not any(directory.iterdir()))


def open_run(root: Path, artifacts: Path, env: Mapping[str, str], *, fresh: bool) -> Run:
    """Start a run in an empty ``artifacts`` or continue the one recorded there."""
    if not (root / "pyproject.toml").is_file():
        raise UsageError(f"{root} is not the project root (no pyproject.toml)")
    if artifacts.exists() and not artifacts.is_dir():
        raise UsageError(f"{artifacts} is not a directory")
    wanted = env.get("QA_RUN_ID") or None
    manifest = artifacts / MANIFEST
    try:
        if not fresh and manifest.is_file():
            data = json.loads(manifest.read_text(encoding="utf-8"))
            run_id = validate_run_id(data.get("run_id") if isinstance(data, dict) else None)
            if wanted is not None and wanted != run_id:
                raise UsageError(f"QA_RUN_ID {wanted!r} differs from the run in {manifest}")
            commit = data.get("commit")
            return Run(root, artifacts, run_id, commit if isinstance(commit, str) else None)
        if not _is_empty(artifacts):
            raise UsageError(
                f"{artifacts} is not empty: every run starts with an empty directory"
                " (test plan §9.4)"
            )
        run_id = new_run_id() if wanted is None else validate_run_id(wanted)
    except ReportError as exc:
        raise UsageError(f"run ID: {exc}") from None
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise UsageError(f"{manifest}: cannot read ({exc.__class__.__name__})") from None
    run = Run(root, artifacts, run_id, commit_sha(root, env))
    for name in ("cases", "coverage", "junit", "logs"):
        (artifacts / name).mkdir(parents=True, exist_ok=True)
    payload = {"run_id": run_id, "started_at": _now(), "commit": run.commit}
    _write_json(manifest, payload)
    return run


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


def write_summary(
    run: Run, command: str, args: Sequence[str], started: str, results: Sequence[StepResult]
) -> bool:
    """Append this invocation to ``qa-summary.json``; return whether all of it passed."""
    path = run.artifacts / SUMMARY
    try:
        summary = json.loads(path.read_text(encoding="utf-8"))
    except OSError, UnicodeDecodeError, ValueError:
        summary = None
    if not isinstance(summary, dict) or not isinstance(summary.get("invocations"), list):
        summary = {"run_id": run.run_id, "commit": run.commit, "invocations": []}
    passed = all(result.status in OK_STATUSES for result in results)
    summary["invocations"].append(
        {
            "command": command,
            "args": list(args),
            "started_at": started,
            "passed": passed,
            "steps": [asdict(result) for result in results],
        }
    )
    summary["passed"] = all(item.get("passed") is True for item in summary["invocations"])
    _write_json(path, summary)
    return passed


def render(run: Run, command: str, results: Sequence[StepResult], passed: bool) -> str:
    lines = [f"qa {command}: run {run.run_id}"]
    width = max((len(f"{r.command}/{r.step}") for r in results), default=0)
    for result in results:
        code = "-" if result.exit_code is None else str(result.exit_code)
        lines.append(
            f"  {f'{result.command}/{result.step}':<{width}}  {result.status:<8}  {code:>3}"
            f"  {result.seconds:>8.1f}s  {result.log or ''}".rstrip()
        )
    lines.append(f"qa {command}: {'PASSED' if passed else 'FAILED'}")
    return "\n".join(lines)


# --- command line ---------------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="qa", description="Quality checks of test plan §9.", allow_abbrev=False
    )
    parser.add_argument("--root", type=Path, default=None, help="project root (default: cwd)")
    parser.add_argument(
        "--artifacts",
        type=Path,
        default=None,
        help="run directory, relative to the root (default: $ARTIFACTS_DIR or artifacts)",
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="command")
    commands.add_parser("check", help="lint, types, lock file, contracts", allow_abbrev=False)
    for name in SUITES:
        commands.add_parser(
            name, help=f"pytest -m '{SUITES[name].markers}' [pytest args]", allow_abbrev=False
        )
    commands.add_parser("mutation", help="mutmut over the critical set", allow_abbrev=False)
    for name in ("coverage-gate", "all"):
        sub = commands.add_parser(name, help=f"{name} for a tier", allow_abbrev=False)
        sub.add_argument("--tier", choices=TIERS, default="P0")
        sub.add_argument("--strict", action="store_true", help="fail on pending critical modules")
        sub.add_argument("--matrix", type=Path, default=Path("tests/matrix.json"))
        sub.add_argument("--gate-config", type=Path, default=Path("coverage-gate.toml"))
        if name == "all":
            sub.add_argument("--skip", action="append", choices=COMMANDS, default=[])
    return parser


def _steps_for(
    command: str, run: Run, args: argparse.Namespace, extra: Sequence[str]
) -> list[Step]:
    if command == "check":
        return check_steps(run)
    if command in SUITES:
        return suite_steps(run, command, extra)
    if command == "mutation":
        return mutation_steps(run)
    return gate_steps(
        run,
        args.tier,
        strict=args.strict,
        matrix=run.root / args.matrix,
        gate_config=run.root / args.gate_config,
    )


def main(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    execute: Execute = execute,
) -> int:
    parser = _parser()
    args, extra = parser.parse_known_args(argv)
    if extra and args.command not in SUITES:
        parser.error(f"unrecognized arguments: {' '.join(extra)}")
    env = os.environ if env is None else env
    root = (args.root or Path.cwd()).resolve()
    artifacts = root / (args.artifacts or Path(env.get("ARTIFACTS_DIR") or "artifacts"))
    command: str = args.command
    try:
        run = open_run(root, artifacts.resolve(), env, fresh=command in ("check", "all"))
    except UsageError as exc:
        print(f"qa: error: {exc}", file=sys.stderr)
        return 2
    commands = plan_all(args.tier, args.skip) if command == "all" else [command]
    started = _now()
    results: list[StepResult] = []
    interrupted = False
    try:
        for name in COMMANDS if command == "all" else commands:
            if name not in commands:
                results.append(StepResult(name, "-", SKIPPED, None, 0.0, None))
                continue
            steps = _steps_for(name, run, args, extra)
            run_steps(run, name, steps, base_env=env, execute=execute, results=results)
    except KeyboardInterrupt:
        interrupted = True
    passed = write_summary(run, command, extra, started, results) and not interrupted
    print(render(run, command, results, passed))
    if interrupted:
        print("qa: interrupted", file=sys.stderr)
        return 130
    return 0 if passed else 1


def _on_sigterm(signum: int, frame: FrameType | None) -> NoReturn:
    """``docker stop`` sends SIGTERM: stop the current step like Ctrl-C would."""
    raise KeyboardInterrupt


def entrypoint(install: Callable[..., object] = signal.signal) -> int:
    install(signal.SIGTERM, _on_sigterm)
    return main()


if __name__ == "__main__":
    sys.exit(entrypoint())
