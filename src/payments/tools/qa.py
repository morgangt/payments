"""Entrypoint of the ``qa`` image (spec §8.3; test plan §9; plan task 1.9).

Commands, in the order CI runs them, each one a separate ``docker compose run qa <command>``:

``check``
    Ruff lint and format check, strict mypy, ``uv lock --check``, static contract checks, and a
    guard that every test carries a level marker (a test without one never runs in any suite).
    The lint findings are also saved as ``static/ruff.json`` and the type check as JUnit XML,
    ``static/mypy.xml`` (a test case per file with errors, a single passing one otherwise).
``unit``
    ``unit or property or contract`` tests under coverage, no infrastructure.
``test``
    ``integration or concurrency or fault`` tests under coverage, real PostgreSQL and RabbitMQ
    (the test stack's services, ``PAYMENTS_IT_SERVICES=external``), except ``docker_host``:
    tests that stop or alarm a service container run on the Docker host, ``pytest -m
    docker_host`` (§8.4); the expression deselects them, nothing is skipped.
``e2e``
    ``e2e`` tests against the running containers; not measured (test plan §9.1).
``mutation``
    The mutation gate (§9.5, :mod:`payments.tools.mutation_gate`): a fresh copy of the
    project, the ``mutation`` tests (named mutants killed for real), mutmut over the critical
    set in that copy and the gate over both, which alone records QA-05; fails while
    ``[tool.mutmut]`` is missing.
``coverage-gate``
    ``coverage combine``, ``coverage.json``/``coverage.xml``/HTML, ``cases.json`` for the tier
    and the coverage gate (``--tier P0`` by default, ``P1``/``P2`` on request).
``all``
    Everything above in that order for a local run; ``mutation`` only from tier P1. A failed
    command does not stop the next one, so the reports always show the whole picture.

Arguments after ``unit``, ``test`` and ``e2e`` go to pytest (``qa test -k IDE``); options that
would change what the suite runs or records (``-m``, ``-p``, ``-c``, ``-o``, ``--junitxml``,
``--noconftest``, ``--rootdir``, ``--collect-only``, ``--lf``, ``--deselect``, ``--pdb``,
``@argsfile``, ... with all their aliases) are refused, the suite's own options come last,
and ``PYTEST_ADDOPTS``/``PYTEST_PLUGINS`` are not passed on.

**Run directory.** Reports and coverage data go to ``--artifacts`` (``$ARTIFACTS_DIR``,
``artifacts`` by default), which CI mounts and empties before ``qa check``. ``check`` and
``all`` start a run and refuse a directory that is not empty (§9.4). They write
``qa-run.json`` with a fresh run ID (``$QA_RUN_ID`` when CI sets one, otherwise UTC time plus
random hex), the commit SHA when known (informational), the image versions given by the host
and a content hash of the run's inputs
(``inputs_hash``: code, tests, docs, configuration, lock file). The hash needs no git, so it also
works in the qa image, which is built without ``.git``. The other commands continue that run,
or start one in an empty directory; they refuse to continue when the inputs differ (a rebuilt
image with changed code) or cannot be hashed, so results of code that no longer exists are
never mixed in. Every pytest process gets the run
ID, so ``cases_report`` never merges results of another run, and every suite first deletes its
own previous outputs (``coverage/.coverage.<suite>.*``, ``cases/<suite>-*.json``,
``junit/<suite>.xml``), so a re-run replaces them. Layout::

    qa-run.json  qa-summary.json        run ID, commit, images, inputs hash; every invocation
    summary.json  summary.md            final report, rewritten by every command (see below)
    logs/<command>.<step>.log           full output of each step (lint and mypy included)
    static/ruff.json  static/mypy.xml   lint findings (ruff JSON), type check (JUnit XML)
    junit/<suite>.xml  cases/<suite>-<pid>.json   JUnit XML and per-process case results
    coverage/.coverage.<suite>.<host>.pid<pid>.<random>   one data file per measured process
    coverage/.coverage  coverage.json  coverage.xml  coverage-html/
    cases.json  coverage-gate.json  hypothesis/
    e2e-summary.json                    anonymised E2E summary, written by the E2E suite
    mutation.json                       the mutation gate's report (§9.5)
    mutation/project/  mutation/project/mutants/   the copy mutmut runs in, its mutants and cache
    mutation/named/<id>.out/  mutation/named-tests/  logs of the named mutants' pytest runs

**Final report** (``payments.tools.run_report``). Every invocation, ``qa all`` and interrupted
ones included, ends with SIGINT and SIGTERM held back (see ``Signals``): a signal that arrives
meanwhile waits until the records are complete, the invocation is recorded as interrupted and
the command exits with 130; a second one stops it at once. The signal that stops a step turns
the hold on and is not counted, so a reflexive second Ctrl-C right after it waits for the
records too: a write that hangs after an interrupted step takes two more. One that comes after
the records are written finds the command finished and changes nothing: the exit code is the
recorded one.
Under that hold it reads the E2E summary once, when there is one: if it fails the
anonymisation check, a failed ``report/e2e-summary`` step is added, its problem paths go to
stderr and the command fails.
Then it rewrites ``qa-summary.json``, ``summary.json`` and ``summary.md`` from what it read,
so the last command of a run leaves the final
version: run ID, commit, inputs hash, tier, start and end times, the latest status of every
step, the image versions, which §9.4 reports are present or missing (``mutation.json`` from
tier P1), the checked E2E summary, and every file of the run directory with its size and
SHA-256. ``passed`` there is the verdict of ``qa-summary.json`` and additionally requires an E2E
summary, when present, to pass the anonymisation check; ``complete`` says that no required
report is missing. No environment value is copied into it.

**When a write fails** the error is printed and the command fails: with its own exit code
when that already is a failure (1 for a failed step, 130 if interrupted), otherwise with 2. The
files may not agree: ``qa-summary.json`` is written first, so ``summary.json`` can still show the
previous write (the next command of the run rewrites it). A signal held while the report failed
is still recorded: ``qa-summary.json`` is written again as interrupted, so its exit code is the
command's. Only a failed rewrite of ``qa-summary.json`` itself after a held signal leaves the
first record, which says the invocation was not interrupted. The rewrite replaces only this
invocation's own record. qa takes no lock, though: two commands at once in one run directory
can still lose a record.

**What the host or CI supplies** (the qa image has neither ``.git`` nor Docker), to the command
that starts the run (``qa check`` or ``qa all``), e.g. ``docker compose run -e QA_COMMIT_SHA
-e QA_IMAGES --rm qa check``:

* ``QA_COMMIT_SHA``: the commit under test (7 to 40 hex digits); without it ``git rev-parse
  HEAD`` is tried, then the commit is ``unknown``;
* ``QA_IMAGES``: whitespace-separated ``<reference>=<image ID>`` of every image of the stack,
  e.g. from ``docker compose -f compose.test.yaml config --images`` and ``docker image inspect
  --format '{{.Id}}' <reference>``; without it the images are ``unknown``, and entries that are
  not an exact reference and ``sha256:`` ID are rejected and only counted;
* ``e2e-summary.json`` in the run directory, written by the E2E suite (in ``qa e2e`` it gets
  ``$ARTIFACTS_DIR``; on the host it writes to the same directory). Its format, an allowlist of
  counts, durations, case IDs and status words without identifiers, URLs, keys or free text, is
  described in ``payments.tools.run_report``, with the residual risk it accepts: an identifier
  the suite spells out on purpose (hex split by underscores, digits in short groups, a card
  number as a list of integers, random tokens in names) passes, so what the suite writes there
  needs review;
* nothing for the mutation gate: ``qa mutation`` writes ``mutation.json`` and ``mutation/``
  itself.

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
gates catch missing tests), 1 when any step failed, 2 on bad usage, 130 when interrupted.
``qa-summary.json`` is stricter: an invocation is ``passed`` only if every step passed (a suite
without tests or a skipped command is not a pass), and the run is ``passed`` only if the latest
coverage gate, run after the last suite, passed both the case report and the thresholds, from
tier P1 (the tier of that gate) the latest mutation gate before it passed too (§9.5: skipping
``mutation`` exits 0 but is no pass), and no invocation failed or was interrupted. Output of
the steps is passed through as is; the runner itself prints commands, statuses and paths, never
the environment.
"""

from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
import secrets
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from types import FrameType
from typing import IO, Any, Final, NoReturn, Protocol, cast

from payments.tools import run_report
from payments.tools.cases_report import TIERS, ReportError, tier_rank, validate_run_id
from payments.tools.run_report import COMMIT_RE, IMAGES_ENV, parse_images, restore_images

COMMANDS: Final = ("check", "unit", "test", "e2e", "mutation", "coverage-gate")
LEVEL_MARKERS: Final = (
    "unit",
    "property",
    "contract",
    "integration",
    "concurrency",
    "fault",
    "e2e",
    "mutation",
)
MANIFEST: Final = "qa-run.json"
SUMMARY: Final = "qa-summary.json"
PASSED: Final = "passed"
NO_TESTS: Final = "no-tests"
FAILED: Final = "failed"
BLOCKED: Final = "blocked"
SKIPPED: Final = "skipped"
INTERRUPTED: Final = "interrupted"
OK_STATUSES: Final = frozenset({PASSED, NO_TESTS, SKIPPED})
EXIT_NO_TESTS: Final = 5  # pytest.ExitCode.NO_TESTS_COLLECTED
EXIT_CANNOT_START: Final = 127
_STOP_TIMEOUT: Final = 10.0
# Pytest options a user may not pass to a suite: they would change the selection, the plugins
# (the case recorder) or where results go. Short options are also caught inside a cluster.
_FORBIDDEN_LONG: Final = frozenset(
    {
        "--junitxml",
        "--junit-xml",
        "--noconftest",
        "--config-file",
        "--override-ini",
        "--rootdir",
        "--confcutdir",
        # Options that run no tests at all but would still exit 0 or 5.
        "--co",
        "--collect-only",
        "--collectonly",
        "--setup-plan",
        "--setupplan",
        "--setup-only",
        "--setuponly",
        "--fixtures",
        "--funcargs",
        "--fixtures-per-test",
        "--cache-show",
        "--markers",
        "--version",
        "--help",
        # Options that run only some of the selected tests, or wait for a debugger.
        "--lf",
        "--last-failed",
        "--ff",
        "--failed-first",
        "--lfnf",
        "--last-failed-no-failures",
        "--sw",
        "--stepwise",
        "--sw-skip",
        "--stepwise-skip",
        "--sw-reset",
        "--stepwise-reset",
        "--ignore",
        "--ignore-glob",
        "--deselect",
        "--pdb",
        "--trace",
        # Changes the test names that the JUnit XML and the case report rely on.
        "--junitprefix",
        "--junit-prefix",
    }
)
_FORBIDDEN_SHORT: Final = frozenset("mpcohV")
_VALUE_SHORT: Final = frozenset("kmpcorW")  # the rest of the cluster is the option's value
# Inputs of a run (``inputs_hash``): what the suites import, collect or are configured by.
INPUT_DIRS: Final = ("src", "tests", "mock", "tools", "migrations", "contracts", "docs")
INPUT_GLOBS: Final = ("*.toml", "*.ini", "*.cfg", "*.lock", "*.py", ".python-version")
_SKIP_DIRS: Final = frozenset(
    {"__pycache__", ".venv", ".mypy_cache", ".ruff_cache", ".pytest_cache", ".hypothesis"}
)
# Variables dropped from every step: an outer coverage process (a suite is measured by its own
# ``coverage run``) and pytest options or plugins that would bypass the suite's own options.
_DROPPED_ENV: Final = (
    "COVERAGE_PROCESS_START",
    "COVERAGE_PROCESS_CONFIG",
    "PYTEST_ADDOPTS",
    "PYTEST_PLUGINS",
    # Lets a run leave test modules out; only the mutmut-run step sets it, for its own pytest.
    "MUTATION_GATE_SELECTION",
)


@dataclass(frozen=True, slots=True)
class Suite:
    markers: str
    measured: bool


SUITES: Final = {
    "unit": Suite("unit or property or contract", measured=True),
    "test": Suite("(integration or concurrency or fault) and not docker_host", measured=True),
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
    # Globs under the run directory deleted right before the step runs (stale outputs).
    clean: tuple[str, ...] = ()
    # Working directory of the step; the project root when unset.
    cwd: Path | None = None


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
    inputs: str | None = None
    python: str = sys.executable
    started_at: str | None = None
    images: Mapping[str, Any] = field(default_factory=lambda: parse_images(None))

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
    """Environment of a step: ``base`` without ``_DROPPED_ENV``, plus the run's own."""
    env = {key: value for key, value in base.items() if key not in _DROPPED_ENV}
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
            for pattern in step.clean:
                for stale in run.artifacts.glob(pattern):
                    stale.unlink(missing_ok=True)
            print(f"qa: {command}/{step.name}: {shlex.join(step.argv)}", flush=True)
            try:
                code = execute(
                    step.argv,
                    cwd=step.cwd or run.root,
                    env=step_env(run, base_env, step.env),
                    log=run.artifacts / log_name,
                )
            except KeyboardInterrupt:
                seconds = round(time.monotonic() - started, 3)
                results.append(StepResult(command, step.name, INTERRUPTED, None, seconds, log_name))
                raise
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
    ruff_json = (
        "--exit-zero",
        "--output-format=json",
        f"--output-file={run.path('static', 'ruff.json')}",
    )
    mypy_xml = f"--junit-xml={run.path('static', 'mypy.xml')}"
    return [
        Step("ruff-lint", (py, "-m", "ruff", "check", "--no-cache", ".")),
        # The same findings, machine-readable; ruff writes either a report or the console.
        Step(
            "ruff-report",
            (py, "-m", "ruff", "check", "--no-cache", *ruff_json, "."),
        ),
        Step("ruff-format", (py, "-m", "ruff", "format", "--check", "--no-cache", ".")),
        Step(
            "mypy",
            (py, "-m", "mypy", "--cache-dir", os.devnull, "--junit-format=per_file", mypy_xml),
        ),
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


def forbidden_pytest_arg(args: Sequence[str]) -> str | None:
    """The first user argument that would override a suite option or run no tests, if any.

    ``@file`` is refused anywhere, even after ``--`` or as an option's value: pytest expands
    argument files before it parses anything, and such a file could hold any option.
    """
    if (argsfile := next((arg for arg in args if arg.startswith("@")), None)) is not None:
        return argsfile
    for arg in args:
        if arg == "--":
            break
        if arg.startswith("--"):
            if arg.split("=", 1)[0] in _FORBIDDEN_LONG:
                return arg
        elif arg.startswith("-"):
            for char in arg[1:]:
                if char in _FORBIDDEN_SHORT:
                    return arg
                if char in _VALUE_SHORT:
                    break
    return None


def suite_steps(run: Run, suite: str, pytest_args: Sequence[str]) -> list[Step]:
    spec = SUITES[suite]
    pytest = (
        *("-m", "pytest", *pytest_args),
        *("-m", spec.markers, f"--junitxml={run.path('junit', f'{suite}.xml')}"),
    )
    prefix = ("-m", "coverage", "run") if spec.measured else ()
    return [
        Step(
            "pytest",
            (run.python, *prefix, *pytest),
            env={"QA_SUITE": suite, "COVERAGE_FILE": run.path("coverage", f".coverage.{suite}")},
            outcomes={0: PASSED, EXIT_NO_TESTS: NO_TESTS},
            clean=(f"coverage/.coverage.{suite}.*", f"cases/{suite}-*.json", f"junit/{suite}.xml"),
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
    """Copy and checks, the named mutants as tests, mutmut in the copy, then the gate.

    mutmut and the gate run pytest in copies of the project; those runs get their own
    ``ARTIFACTS_DIR`` and coverage file, so they never add case results or coverage data to
    the run (their failures are the point of mutation testing). The gate records QA-05 from
    its own verdict (score and named mutants); no test carries QA-05, so when the gate is
    blocked or ``mutation`` is skipped, QA-05 is ``missing`` in ``cases.json``, never a pass.
    """
    if not mutation_configured(run.root):
        reason = "mutation testing is not configured: add [tool.mutmut] (test plan §9.5)"
        return [Step("mutmut", (), unavailable=reason)]
    py = run.python
    work = run.artifacts / "mutation"
    gate = (py, "-m", "payments.tools.mutation_gate")
    common = ("--root", str(run.root), "--work", str(work), "--markers", SUITES["unit"].markers)
    scratch = {"ARTIFACTS_DIR": str(work / "pytest"), "COVERAGE_FILE": str(work / ".coverage")}
    # mutmut runs the selection of [tool.mutmut] (with its --ignore options) and Hypothesis
    # derandomized, so the stats, the clean run and every mutant see the same examples.
    mutmut_env = scratch | {"MUTATION_GATE_SELECTION": "1", "HYPOTHESIS_PROFILE": "ci"}
    return [
        Step(
            "prepare",
            (*gate, "prepare", *common),
            clean=("mutation.json", "cases/mutation-gate.json"),
        ),
        Step(
            "named",
            (
                *(py, "-m", "pytest", "-m", "mutation"),
                f"--junitxml={run.path('junit', 'mutation.xml')}",
                f"--basetemp={work / 'named-tests'}",
            ),
            env={"QA_SUITE": "mutation"},
            outcomes={0: PASSED, EXIT_NO_TESTS: NO_TESTS},
            needs=("prepare",),
            clean=("cases/mutation-*.json", "junit/mutation.xml"),
        ),
        Step(
            "mutmut-run",
            (py, "-m", "mutmut", "run"),
            env=mutmut_env,
            needs=("prepare",),
            cwd=work / "project",
        ),
        Step(
            "gate",
            (
                *(*gate, "gate", *common),
                *("--out", run.path("mutation.json"), "--cases", run.path("cases")),
            ),
            env=scratch,
            needs=("mutmut-run",),
        ),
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


def needs_mutation(tier: object) -> bool:
    """Whether ``tier`` requires the mutation gate (test plan §9.5: from P1; unknown: yes)."""
    return tier not in TIERS or tier_rank(str(tier)) >= 1


def plan_all(tier: str, skip: Sequence[str]) -> list[str]:
    """Commands of ``qa all`` in CI order; ``mutation`` only where the tier requires it."""
    commands = [name for name in COMMANDS if name != "mutation" or needs_mutation(tier)]
    return [name for name in commands if name not in skip]


# --- the run directory ----------------------------------------------------------------------


def new_run_id(now: datetime | None = None) -> str:
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{secrets.token_hex(4)}"


def _git(root: Path, *args: str) -> bytes | None:
    """Output of a read-only git command in ``root``; ``None`` without git or on failure."""
    git = shutil.which("git")
    if git is None:
        return None
    try:
        done = subprocess.run(  # noqa: S603 - fixed arguments
            [git, *args], cwd=root, capture_output=True, timeout=30, check=False
        )
    except OSError, subprocess.TimeoutExpired:
        return None
    return done.stdout if done.returncode == 0 else None


def commit_sha(root: Path, env: Mapping[str, str]) -> str | None:
    """``$QA_COMMIT_SHA`` if it looks like a SHA, else ``git rev-parse HEAD``, else ``None``."""
    given = env.get("QA_COMMIT_SHA", "").strip().lower()
    if COMMIT_RE.fullmatch(given):
        return given
    sha = (_git(root, "rev-parse", "HEAD") or b"").decode("ascii", "replace").strip()
    return sha if COMMIT_RE.fullmatch(sha) else None


def _inside(path: Path, directory: Path) -> bool:
    return path == directory or directory in path.parents


def _raise(error: OSError) -> None:
    raise error


def _input_files(root: Path, artifacts: Path) -> list[Path]:
    files = [path for pattern in INPUT_GLOBS for path in root.glob(pattern)]
    for name in INPUT_DIRS:
        top = root / name
        if not top.is_dir() or top.is_symlink():
            files.extend([top] if top.is_symlink() or top.exists() else [])
            continue
        for directory, dirs, names in os.walk(top, onerror=_raise):
            here = Path(directory)
            if _inside(here, artifacts):
                dirs.clear()
                continue
            dirs[:] = [item for item in dirs if item not in _SKIP_DIRS]
            files.extend(here / item for item in dirs if (here / item).is_symlink())  # not walked
            files.extend(here / item for item in names if not item.endswith((".pyc", ".pyo")))
    return [path for path in files if not _inside(path, artifacts)]


class Unhashable(Exception):
    """An input that cannot be hashed; the message names it and says why."""


def inputs_hash(root: Path, artifacts: Path) -> str | None:
    """SHA-256 over everything the suites read (see ``inputs_digest``); ``None`` if unhashable."""
    try:
        return inputs_digest(root, artifacts)
    except Unhashable:
        return None


def inputs_digest(root: Path, artifacts: Path) -> str:
    """SHA-256 over everything the suites read: code, tests, docs, configuration, lock file.

    Covers ``INPUT_DIRS`` and the top-level ``INPUT_GLOBS`` files: for each file in sorted
    order its relative path, whether it is executable (or a symlink, then its target) and the
    SHA-256 of its bytes. Caches (``__pycache__``, ``.venv``, ...) and the run directory are left
    out. It needs no git, so it also works in the qa image, which is built without ``.git``.

    Only regular files are read, through ``run_report.open_regular`` (no FIFO or device can hang
    it). A symlink counts with the bytes of the file it resolves to, which must be a regular file
    inside the project root. Raises ``Unhashable`` for anything else: an unreadable file or
    directory, a FIFO or device, a dangling link, a symlink loop, a link to a directory (not
    walked: its files could change unnoticed), out of the project, or into what the hash leaves
    out (the run directory, a cache directory), whose content changes without changing the hash.

    The hash is compared only within one environment. The qa image is built without what
    ``.dockerignore`` leaves out, ``docs/`` included except the test plan, so the same commit
    hashes differently on the host and in the image, and a run started on one side cannot be
    continued on the other.
    """
    digest = hashlib.sha256()
    real_root, real_artifacts = root.resolve(), artifacts.resolve()
    try:
        files = sorted(set(_input_files(root, artifacts)))
    except OSError as exc:
        raise Unhashable(f"cannot list the inputs ({exc.__class__.__name__})") from None
    for path in files:
        name = path.relative_to(root).as_posix()
        try:
            info = path.lstat()
            source = path
            kind = b"x" if info.st_mode & 0o111 else b"-"
            if stat.S_ISLNK(info.st_mode):
                source = path.resolve(strict=True)
                if not _inside(source, real_root):
                    raise Unhashable(f"{name}: links out of the project")
                if (skipped := _left_out(source, real_root, real_artifacts)) is not None:
                    raise Unhashable(f"{name}: links into {skipped}, which is not hashed")
                kind = b"l" + os.fsencode(path.readlink()) + b"\0"
            content = _read_regular(source)
        except run_report.NotRegularFile:
            raise Unhashable(f"{name}: not a regular file (nor a link to one)") from None
        except OSError as exc:
            reason = "symlink loop" if exc.errno == errno.ELOOP else "cannot read"
            raise Unhashable(f"{name}: {reason} ({exc.__class__.__name__})") from None
        digest.update(os.fsencode(name) + b"\0" + kind + hashlib.sha256(content).digest())
    return digest.hexdigest()


def _left_out(source: Path, root: Path, artifacts: Path) -> str | None:
    """What ``source`` lies in that the hash leaves out, if anything (``source`` is in ``root``)."""
    if _inside(source, artifacts):
        return "the run directory"
    skipped = [part for part in source.relative_to(root).parts[:-1] if part in _SKIP_DIRS]
    return skipped[0] if skipped else None


def _read_regular(path: Path) -> bytes:
    descriptor, _ = run_report.open_regular(path)
    try:
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            return stream.read()
    finally:
        os.close(descriptor)


def _is_empty(directory: Path) -> bool:
    return not directory.exists() or (directory.is_dir() and not any(directory.iterdir()))


def _hash_or_refuse(root: Path, artifacts: Path) -> str:
    try:
        return inputs_digest(root, artifacts)
    except Unhashable as exc:
        raise UsageError(
            f"cannot hash the project inputs: {exc}; a continued run could not be told apart"
            " from changed code"
        ) from None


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
            inputs = _hash_or_refuse(root, artifacts)
            if data.get("inputs") != inputs:
                raise UsageError(
                    "the code, tests or configuration changed since this run started;"
                    " start a new run in an empty directory"
                )
            commit, started = data.get("commit"), data.get("started_at")
            return Run(
                root,
                artifacts,
                run_id,
                commit if isinstance(commit, str) else None,
                inputs,
                started_at=started if isinstance(started, str) else None,
                images=restore_images(data.get("images")),
            )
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
    inputs = _hash_or_refuse(root, artifacts)
    run = Run(
        root,
        artifacts,
        run_id,
        commit_sha(root, env),
        inputs,
        started_at=_now(),
        images=parse_images(env.get(IMAGES_ENV)),
    )
    for name in ("cases", "coverage", "junit", "logs", "static"):
        (artifacts / name).mkdir(parents=True, exist_ok=True)
    _write_json(manifest, manifest_of(run))
    return run


def manifest_of(run: Run) -> dict[str, Any]:
    """What ``qa-run.json`` records about ``run``."""
    return {
        "run_id": run.run_id,
        "started_at": run.started_at,
        "commit": run.commit,
        "inputs": run.inputs,
        "images": dict(run.images),
    }


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


def load_summary(run: Run) -> dict[str, Any]:
    """The run's ``qa-summary.json``, or a new one; anything unreadable or foreign is an error.

    The summary is the record of the run: it is never reset silently.
    """
    path = run.artifacts / SUMMARY
    if not path.exists():
        return {"run_id": run.run_id, "commit": run.commit, "invocations": []}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise UsageError(f"{path}: cannot read ({exc.__class__.__name__})") from None
    invocations = data.get("invocations") if isinstance(data, dict) else None
    if not isinstance(invocations, list) or not all(isinstance(i, dict) for i in invocations):
        raise UsageError(f"{path}: not a qa summary")
    if data.get("run_id") != run.run_id:
        raise UsageError(f"{path}: belongs to another run, not {run.run_id}")
    return cast("dict[str, Any]", data)


def _gate_passed(invocations: Sequence[Mapping[str, Any]]) -> bool:
    """Whether the latest coverage gate passed and no suite ran after it.

    From tier P1 (the tier of that coverage gate) the latest mutation gate, run before it, must
    have passed as well: ``mutation`` skipped or never run leaves no pass (test plan §9.5).
    """
    passed = False
    cases_passed = False
    mutation_passed = False
    for invocation in invocations:
        steps = invocation.get("steps")
        for step in steps if isinstance(steps, list) else []:
            command, name, status = step.get("command"), step.get("step"), step.get("status")
            if command in (*SUITES, "mutation") and status != SKIPPED:
                passed = False  # results changed after the last gate
                if command == "mutation":  # the gate is its last step
                    mutation_passed = name == "gate" and status == PASSED
            elif command == "coverage-gate" and name == "cases-report":
                cases_passed = status == PASSED
            elif command == "coverage-gate" and name == "coverage-gate":
                mutation_ok = mutation_passed or not needs_mutation(invocation.get("tier"))
                passed = cases_passed and status == PASSED and mutation_ok
    return passed


def write_summary(
    run: Run, invocation: Mapping[str, Any], *, replaces: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """Append ``invocation`` to ``qa-summary.json`` and recompute the run's verdict.

    ``replaces`` is this invocation's own earlier record: ``invocation`` is the same one, written
    again with what happened while it was being written. It takes the place of the latest record
    equal to ``replaces``, never of another command's; if there is none, it is appended.
    """
    summary = load_summary(run)
    invocations: list[dict[str, Any]] = summary["invocations"]
    own = None if replaces is None else json.loads(json.dumps(replaces))  # as it was written
    index = next((i for i in reversed(range(len(invocations))) if invocations[i] == own), None)
    if index is None:
        invocations.append(dict(invocation))
    else:
        invocations[index] = dict(invocation)
    summary["gate_passed"] = _gate_passed(invocations)
    summary["passed"] = summary["gate_passed"] and all(
        item.get("exit_code") == 0 and item.get("interrupted") is False for item in invocations
    )
    path = run.artifacts / SUMMARY
    try:
        _write_json(path, summary)
    except OSError as exc:
        raise UsageError(f"{path}: cannot write ({exc.__class__.__name__})") from None
    return summary


def render(run: Run, command: str, results: Sequence[StepResult], verdict: str) -> str:
    lines = [f"qa {command}: run {run.run_id}"]
    width = max((len(f"{r.command}/{r.step}") for r in results), default=0)
    for result in results:
        code = "-" if result.exit_code is None else str(result.exit_code)
        lines.append(
            f"  {f'{result.command}/{result.step}':<{width}}  {result.status:<11}  {code:>3}"
            f"  {result.seconds:>8.1f}s  {result.log or ''}".rstrip()
        )
    lines.append(f"qa {command}: {verdict}")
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


class Written(Enum):
    """How far ``_write_records`` got: ``qa-summary.json`` comes first, then the report."""

    NOTHING = "nothing"
    SUMMARY = "summary"  # qa-summary.json only: the run report failed
    ALL = "all"


def main(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    execute: Execute = execute,
) -> int:
    parser = _parser()
    args, extra = parser.parse_known_args(argv)
    command: str = args.command
    if extra and command not in SUITES:
        parser.error(f"unrecognized arguments: {' '.join(extra)}")
    if (refused := forbidden_pytest_arg(extra)) is not None:
        parser.error(f"{refused!r} would change what the suite runs or records")
    env = os.environ if env is None else env
    root = (args.root or Path.cwd()).resolve()
    artifacts = root / (args.artifacts or Path(env.get("ARTIFACTS_DIR") or "artifacts"))
    try:
        run = open_run(root, artifacts.resolve(), env, fresh=command in ("check", "all"))
        load_summary(run)
    except UsageError as exc:
        print(f"qa: error: {exc}", file=sys.stderr)
        return 2
    planned = plan_all(args.tier, []) if command == "all" else [command]
    skipped = set(args.skip) if command == "all" else set()
    started = _now()
    results: list[StepResult] = []
    interrupted = False

    def record(*, interrupted: bool) -> dict[str, Any]:
        ok = all(result.status in OK_STATUSES for result in results)
        return {
            "command": command,
            "args": list(extra),
            "tier": getattr(args, "tier", None),
            "started_at": started,
            "exit_code": 130 if interrupted else 0 if ok else 1,
            "interrupted": interrupted,
            "passed": not interrupted and all(result.status == PASSED for result in results),
            "steps": [asdict(result) for result in results],
        }

    with signal_guard() as signals:
        try:
            for name in planned:
                if name in skipped:
                    results.append(StepResult(name, "-", SKIPPED, None, 0.0, None))
                    continue
                steps = _steps_for(name, run, args, extra)
                run_steps(run, name, steps, base_env=env, execute=execute, results=results)
            signals.hold()
        except KeyboardInterrupt:
            signals.hold()
            interrupted = True
        # Held from here on: a Ctrl-C or ``docker stop`` waits until the records are complete.
        e2e = run_report.e2e_section(run.artifacts)  # read once: checked and reported as is
        results.extend(e2e_summary_check(e2e))
        seen = len(signals.received)
        invocation = record(interrupted=interrupted or seen > 0)
        written = _write_records(run, invocation, e2e)
        late = len(signals.received) > seen
        if written is not Written.NOTHING and late and not invocation["interrupted"]:
            first, invocation = invocation, record(interrupted=True)  # as the exit code will say
            written = _write_records(run, invocation, e2e, replaces=first)
        # The exit code is the recorded one: a signal from here on finds the command finished.
        # Only when qa-summary.json could not be written does a held signal count on its own.
        held = written is Written.NOTHING and bool(signals.received)
        interrupted = invocation["interrupted"] or held
        exit_code: int = 130 if interrupted else invocation["exit_code"]
        if written is Written.ALL:
            verdict = "INTERRUPTED" if interrupted else "PASSED" if exit_code == 0 else "FAILED"
            print(render(run, command, results, verdict))
        if interrupted:
            print("qa: interrupted", file=sys.stderr)
    # A failed write fails the command: with its own failure, if it has one (1 or 130).
    return exit_code if written is Written.ALL else exit_code or 2


def _write_records(
    run: Run,
    invocation: Mapping[str, Any],
    e2e: Mapping[str, Any],
    *,
    replaces: Mapping[str, Any] | None = None,
) -> Written:
    """Write ``invocation`` into ``qa-summary.json``, then rewrite the report."""
    try:
        summary = write_summary(run, invocation, replaces=replaces)
    except UsageError as exc:
        print(f"qa: error: {exc}", file=sys.stderr)
        return Written.NOTHING
    try:
        run_report.write(
            artifacts=run.artifacts,
            manifest=manifest_of(run),
            qa_summary=summary,
            finished_at=_now(),
            e2e=e2e,
        )
    except (OSError, ValueError) as exc:
        name = exc.__class__.__name__
        print(f"qa: error: cannot write the run report ({name})", file=sys.stderr)
        return Written.SUMMARY
    return Written.ALL


def e2e_summary_check(section: Mapping[str, Any]) -> list[StepResult]:
    """A failed ``report/e2e-summary`` step if the E2E summary is not anonymised (§9.4).

    ``section`` is ``run_report.e2e_section`` of the run. The summary is published with the
    artifacts, so a rejected one fails the command, not only the verdict in ``summary.json``,
    and an interrupted one too. Only the problem paths are printed, never the values.
    """
    if section["status"] != "rejected":
        return []
    print(f"qa: report/e2e-summary: {run_report.E2E_SUMMARY} is not anonymised:", file=sys.stderr)
    for problem in section["problems"]:
        print(f"qa:   {problem}", file=sys.stderr)
    return [StepResult("report", "e2e-summary", FAILED, None, 0.0, None)]


_SIGNALS: Final = (signal.SIGINT, signal.SIGTERM)


@dataclass(slots=True)
class Signals:
    """SIGINT and SIGTERM during one invocation, as installed by ``signal_guard``.

    Until ``hold``, a signal stops the steps like Ctrl-C (``KeyboardInterrupt``) and turns the
    hold on by itself, so a second one right after it cannot escape before the records are
    written. While held, a signal only lands in ``received``: the caller finishes the records,
    marks the invocation interrupted and exits with 130. A second signal while held puts the
    previous handlers back and is raised again, so a write that hangs can still be stopped.
    """

    received: list[int] = field(default_factory=list)
    holding: bool = False
    previous: dict[int, Any] = field(default_factory=dict)

    def hold(self) -> None:
        self.holding = True

    def handle(self, signum: int, frame: FrameType | None) -> None:
        if not self.holding:
            self.holding = True
            raise KeyboardInterrupt
        self.received.append(signum)
        if len(self.received) > 1:
            self.restore()
            signal.raise_signal(signum)

    def restore(self) -> None:
        for sig, handler in self.previous.items():
            signal.signal(sig, signal.SIG_DFL if handler is None else handler)


@contextmanager
def signal_guard() -> Iterator[Signals]:
    """Install ``Signals`` for SIGINT and SIGTERM; the previous handlers come back on exit."""
    signals = Signals()
    signals.previous = {sig: signal.signal(sig, signals.handle) for sig in _SIGNALS}
    try:
        yield signals
    finally:
        signals.restore()


def _on_sigterm(signum: int, frame: FrameType | None) -> NoReturn:
    """``docker stop`` sends SIGTERM: stop the current step like Ctrl-C would."""
    raise KeyboardInterrupt


def entrypoint(install: Callable[..., object] = signal.signal) -> int:
    install(signal.SIGTERM, _on_sigterm)
    return main()


if __name__ == "__main__":
    sys.exit(entrypoint())
