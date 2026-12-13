"""Mutation gate (test plan §9.4, §9.5; QA-05): mutmut over the critical set, named mutants.

The gate passes when

* each named mutant of ``mutation-gate.toml`` is killed: applied to a copy of the project, it
  makes every test listed in its ``detected_by`` fail, while those tests pass on the same copy
  without it (the baseline);
* the mutmut score over the critical set is at least 85%: killed / all mutants, compared in
  integers; ``timeout``, ``suspicious``, ``no tests`` and the rest count in the denominator
  only. A mutant that mutmut has not checked yet (an interrupted run) is an error;
* every mutant that is not killed is listed in the report with its path, line and status.

A named mutant is data, not a hand edit: a file, a snippet of its source and what the snippet
becomes. The snippet must occur exactly once in that file, otherwise the gate stops with an
error, so a refactoring that moves the code cannot silently turn the mutant into a no-op.
``detected_by`` keeps the README honest: the tests it names are the ones the README cites, and
the gate fails as soon as one of them stops detecting the mutant. ``named --full`` runs
mutmut's whole test selection against each named mutant instead and lists every test that
fails, which is how ``detected_by`` is chosen.

mutmut itself is configured in ``pyproject.toml`` (``[tool.mutmut]``). ``prepare`` refuses to
start when that configuration drifts from what the plan requires: ``only_mutate`` must be the
``critical`` list of ``coverage-gate.toml``, the tests must be selected with the ``qa unit``
markers (whole test modules may be left out, by name, and the report lists them), nothing may
be excluded from mutation (options or a ``pragma: no mutate`` in a critical module) and mutmut
may not keep its cache outside the work copy. Thresholds are fixed here: lowering one is a
code change, not a configuration tweak.

Every run starts from scratch (§9.5): ``prepare`` copies the project into
``<work>/project`` (code, tests and configuration, no caches), and mutmut runs there, so its
mutants and its cache live in ``<work>/project/mutants`` inside the run's artifacts and are
never reused by another run. Named mutants get their own copies in ``<work>/named/<id>``.
pytest processes started here never write to the run's case results or coverage data.

Usage::

    python -m payments.tools.mutation_gate prepare --root . --work artifacts/mutation \\
        --markers "unit or property or contract"
    (cd artifacts/mutation/project && python -m mutmut run)
    python -m payments.tools.mutation_gate gate --root . --work artifacts/mutation \\
        --markers "unit or property or contract" --out artifacts/mutation-gate.json
    python -m payments.tools.mutation_gate named --root . --work /tmp/named \\
        --markers "unit or property or contract" --full
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tomllib
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from fractions import Fraction
from pathlib import Path, PurePosixPath
from typing import Any, Final

from payments.tools.coverage_gate import GateError
from payments.tools.coverage_gate import load_config as load_coverage_config
from payments.tools.mutation_outcomes import OUTCOMES_ENV

THRESHOLD: Final = Fraction(85)
REPORT_VERSION: Final = 1
MUTANTS_DIR: Final = "mutants"
BASELINE: Final = "baseline"
PLUGIN: Final = "payments.tools.mutation_outcomes"
# What a copy of the project holds: everything the tests import, collect or read.
COPY_DIRS: Final = ("src", "tests", "mock", "tools", "migrations", "contracts", "docs")
COPY_GLOBS: Final = ("*.toml", "*.ini", "*.cfg", "*.lock", ".python-version")
_SKIP_NAMES: Final = frozenset(
    {"__pycache__", ".mypy_cache", ".ruff_cache", ".pytest_cache", ".hypothesis", MUTANTS_DIR}
)
# Exit codes as mutmut records them (mutmut.stats.status_by_exit_code); anything else is
# "suspicious". Only "killed" counts for the score.
KILLED: Final = "killed"
NOT_CHECKED: Final = "not checked"
SUSPICIOUS: Final = "suspicious"
STATUS_BY_EXIT_CODE: Final[Mapping[int | None, str]] = {
    None: NOT_CHECKED,
    0: "survived",
    1: KILLED,
    2: "check was interrupted by user",
    3: KILLED,
    5: "no tests",
    33: "no tests",
    34: "skipped",
    35: SUSPICIOUS,
    36: "timeout",
    37: "caught by type check",
    -24: "timeout",
    24: "timeout",
    152: "timeout",
    255: "timeout",
    -11: "segfault",
    -9: "segfault",
}
# mutmut options that would take code out of mutation, change how a result is counted or
# move the mutants (and the cache) out of the run's work copy.
_FORBIDDEN_MUTMUT_KEYS: Final = (
    "do_not_mutate",
    "do_not_mutate_patterns",
    "disable_mutation_types",
    "mutate_only_covered_lines",
    "type_check_command",
    "mutants_dir",
    "paths_to_mutate",
    "tests_dir",
    "pytest_add_cli_args",
)
_NO_MUTATE_RE: Final = re.compile(r"#\s*pragma:?\s*no\s+mutate", re.IGNORECASE)
_NAMED_KEYS: Final = frozenset({"id", "title", "file", "original", "mutated", "detected_by"})
_ID_RE: Final = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")
# Variables never passed to a pytest started here: a coverage process of the outer run (the
# copies must not show up in the run's coverage), pytest options and the case recorder's suite.
_DROPPED_ENV: Final = (
    "COVERAGE_PROCESS_START",
    "COVERAGE_PROCESS_CONFIG",
    "COVERAGE_FILE",
    "PYTEST_ADDOPTS",
    "PYTEST_PLUGINS",
    "QA_SUITE",
    "QA_RUN_ID",
    "PYTHONPATH",
)
PYTEST_TIMEOUT: Final = 1800.0
TEST_TIMEOUT: Final = 120  # seconds per test (pytest-timeout); a mutant may make a test hang


class MutationError(Exception):
    """The gate cannot be evaluated: bad configuration, a missing snippet, no mutmut results."""


# --- configuration --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class NamedMutant:
    id: str
    title: str
    file: str
    original: str
    mutated: str
    detected_by: tuple[str, ...]


def _text(entry: Mapping[str, Any], key: str, where: str, *, empty: bool = False) -> str:
    value = entry.get(key)
    if not isinstance(value, str) or (not empty and not value.strip()):
        raise MutationError(f"{where}: '{key}' must be a{'' if empty else ' non-empty'} string")
    return value


def _relative_file(value: str, where: str) -> str:
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts or "\\" in value or path.suffix != ".py":
        raise MutationError(f"{where}: 'file' must be a relative POSIX path to a .py file")
    return path.as_posix()


def _node_ids(entry: Mapping[str, Any], where: str) -> tuple[str, ...]:
    value = entry.get("detected_by")
    if not isinstance(value, list) or not value or not all(isinstance(item, str) for item in value):
        raise MutationError(f"{where}: 'detected_by' must be a non-empty list of test node IDs")
    for item in value:
        path, sep, name = item.partition("::")
        if not sep or not name or not path.startswith("tests/") or not path.endswith(".py"):
            raise MutationError(f"{where}: {item!r} is not a test node ID under tests/")
    if len(set(value)) != len(value):
        raise MutationError(f"{where}: 'detected_by' lists a test twice")
    return tuple(value)


def parse_named(data: Mapping[str, Any]) -> tuple[NamedMutant, ...]:
    """The ``[[named]]`` tables of ``mutation-gate.toml``; unknown keys are rejected."""
    unknown = sorted(set(data) - {"named"})
    if unknown:
        raise MutationError(f"config: unknown keys {', '.join(unknown)}")
    entries = data.get("named")
    if not isinstance(entries, list) or not entries:
        raise MutationError("config: expected at least one [[named]] mutant")
    mutants: list[NamedMutant] = []
    for index, entry in enumerate(entries, 1):
        where = f"config: named mutant #{index}"
        if not isinstance(entry, dict):
            raise MutationError(f"{where}: expected a table")
        unknown = sorted(set(entry) - _NAMED_KEYS)
        if unknown:
            raise MutationError(f"{where}: unknown keys {', '.join(unknown)}")
        mutant_id = _text(entry, "id", where)
        if _ID_RE.fullmatch(mutant_id) is None or mutant_id == BASELINE:
            raise MutationError(f"{where}: 'id' must be a lowercase slug other than {BASELINE}")
        where = f"config: named mutant {mutant_id!r}"
        original = _text(entry, "original", where)
        mutated = _text(entry, "mutated", where, empty=True)
        if original == mutated:
            raise MutationError(f"{where}: 'mutated' must differ from 'original'")
        mutants.append(
            NamedMutant(
                id=mutant_id,
                title=_text(entry, "title", where),
                file=_relative_file(_text(entry, "file", where), where),
                original=original,
                mutated=mutated,
                detected_by=_node_ids(entry, where),
            )
        )
    ids = [mutant.id for mutant in mutants]
    if len(set(ids)) != len(ids):
        raise MutationError("config: named mutant IDs must be unique")
    return tuple(mutants)


def _load_toml(path: Path) -> dict[str, Any]:
    try:
        with path.open("rb") as stream:
            return tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise MutationError(f"{path}: cannot read ({exc.__class__.__name__})") from None


def load_named(path: Path) -> tuple[NamedMutant, ...]:
    return parse_named(_load_toml(path))


def selection_problems(args: Sequence[str], markers: str) -> list[str]:
    """Why mutmut's test selection is not the ``markers`` suite; empty when it is.

    Besides one ``-m markers`` it may only name test paths and leave whole test modules out
    with ``--ignore=tests/....py``: anything else (``-k``, ``--deselect``, another ``-m``, an
    option file) could drop tests without showing up in the report.
    """
    problems: list[str] = []
    found: list[str] = []
    rest = iter(args)
    for arg in rest:
        if arg == "-m":
            found.append(next(rest, ""))
        elif arg.startswith("--ignore="):
            path = PurePosixPath(arg.removeprefix("--ignore="))
            if path.parts[:1] != ("tests",) or ".." in path.parts or path.suffix != ".py":
                problems.append(f"{arg!r} may only leave out a test module under tests/")
        elif arg.startswith(("-", "@")) or not (arg == "tests" or arg.startswith("tests/")):
            problems.append(f"{arg!r} is not allowed; only test paths and --ignore=tests/...")
    if found != [markers]:
        problems.append(f"it must select -m {markers!r} exactly once")
    return [f"[tool.mutmut] pytest_add_cli_args_test_selection: {p}" for p in problems]


def check_mutmut_config(
    pyproject: Mapping[str, Any], critical: Sequence[str], markers: str
) -> list[str]:
    """Why ``[tool.mutmut]`` does not match the plan (§9.5); empty when it does."""
    tool = pyproject.get("tool")
    table = tool.get("mutmut") if isinstance(tool, dict) else None
    if not isinstance(table, dict):
        return ["pyproject.toml has no [tool.mutmut] table"]
    problems = [
        f"[tool.mutmut] {key} is not allowed: it would exclude code, reclassify results or"
        " move the cache out of the run"
        for key in _FORBIDDEN_MUTMUT_KEYS
        if key in table
    ]
    if table.get("source_paths") != ["src"]:
        problems.append('[tool.mutmut] source_paths must be ["src"]')
    only = table.get("only_mutate")
    if not isinstance(only, list) or sorted(map(str, only)) != sorted(critical):
        problems.append(
            "[tool.mutmut] only_mutate must list exactly the critical modules of coverage-gate.toml"
        )
    selection = table.get("pytest_add_cli_args_test_selection")
    if not isinstance(selection, list) or not all(isinstance(arg, str) for arg in selection):
        problems.append("[tool.mutmut] pytest_add_cli_args_test_selection must be a list")
    else:
        problems.extend(selection_problems(selection, markers))
    return problems


def find_snippet(source: str, snippet: str) -> int:
    """Line (1-based) where ``snippet`` starts; it must occur exactly once in ``source``."""
    count = source.count(snippet)
    if count != 1:
        raise MutationError(f"the original snippet occurs {count} times, expected exactly once")
    return source[: source.index(snippet)].count("\n") + 1


def apply_mutant(project: Path, mutant: NamedMutant) -> int:
    """Replace the snippet in the copy at ``project``; return the line it starts on."""
    path = project / mutant.file
    try:
        source = path.read_text(encoding="utf-8")
        line = find_snippet(source, mutant.original)
        path.write_text(source.replace(mutant.original, mutant.mutated, 1), encoding="utf-8")
    except MutationError as exc:
        raise MutationError(f"named mutant {mutant.id!r} in {mutant.file}: {exc}") from None
    except (OSError, UnicodeDecodeError) as exc:
        raise MutationError(
            f"named mutant {mutant.id!r}: cannot read {mutant.file} ({exc.__class__.__name__})"
        ) from None
    return line


@dataclass(frozen=True, slots=True)
class Setup:
    """Everything ``prepare`` checks, loaded from the project root."""

    critical: tuple[str, ...]
    named: tuple[NamedMutant, ...]
    test_selection: tuple[str, ...]


def load_setup(root: Path, markers: str, config: Path, coverage_config: Path) -> Setup:
    """Load and cross-check the configuration; raise :class:`MutationError` on any problem."""
    try:
        critical = load_coverage_config(coverage_config).critical
    except GateError as exc:
        raise MutationError(str(exc)) from None
    pyproject = _load_toml(root / "pyproject.toml")
    problems = check_mutmut_config(pyproject, critical, markers)
    for module in critical:
        try:
            source = (root / module).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            problems.append(f"critical module {module}: cannot read ({exc.__class__.__name__})")
            continue
        if _NO_MUTATE_RE.search(source):
            problems.append(f"critical module {module}: 'pragma: no mutate' is not allowed")
    named = load_named(config)
    for mutant in named:
        try:
            find_snippet((root / mutant.file).read_text(encoding="utf-8"), mutant.original)
        except MutationError as exc:
            problems.append(f"named mutant {mutant.id!r} in {mutant.file}: {exc}")
        except (OSError, UnicodeDecodeError) as exc:
            problems.append(
                f"named mutant {mutant.id!r}: cannot read {mutant.file} ({exc.__class__.__name__})"
            )
    if problems:
        raise MutationError("; ".join(problems))
    selection = pyproject["tool"]["mutmut"]["pytest_add_cli_args_test_selection"]
    return Setup(critical, named, tuple(selection))


# --- copies of the project ------------------------------------------------------------------


def copy_project(root: Path, target: Path) -> None:
    """A fresh copy of the project's code, tests and configuration at ``target``.

    Caches, mutmut's ``mutants`` and ``target`` itself (when it lies inside the project) are
    left out; an existing ``target`` is replaced, so nothing of an earlier run survives.
    """
    root, target = root.resolve(), target.resolve()
    if target == root or target in root.parents:
        raise MutationError(f"{target} would contain the project it copies")
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True)

    def ignore(directory: str, names: list[str]) -> set[str]:
        here = Path(directory)
        return {name for name in names if name in _SKIP_NAMES or here / name == target}

    for name in COPY_DIRS:
        if (root / name).is_dir():
            shutil.copytree(root / name, target / name, symlinks=True, ignore=ignore)
    for pattern in COPY_GLOBS:
        for path in root.glob(pattern):
            if path.is_file():
                shutil.copy2(path, target / path.name)


def child_env(base: Mapping[str, str], project: Path, scratch: Path) -> dict[str, str]:
    """Environment of a pytest run in a copy: imports from the copy, writes into ``scratch``."""
    env = {key: value for key, value in base.items() if key not in _DROPPED_ENV}
    env.update(
        PYTHONPATH=str(project / "src"),
        PYTHONDONTWRITEBYTECODE="1",
        ARTIFACTS_DIR=str(scratch),
        COVERAGE_FILE=str(scratch / ".coverage"),
    )
    return env


# --- running pytest -------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PytestRun:
    exit_code: int
    outcomes: Mapping[str, str]


type RunPytest = Callable[[Sequence[str], Path, Mapping[str, str], Path], int]


def run_process(argv: Sequence[str], cwd: Path, env: Mapping[str, str], log: Path) -> int:
    """Run ``argv`` with its output in ``log``; a run that hangs is killed after 30 minutes."""
    with log.open("w", encoding="utf-8") as sink:
        try:
            return subprocess.run(  # noqa: S603 - argv is built by this module
                list(argv),
                cwd=cwd,
                env=dict(env),
                stdout=sink,
                stderr=subprocess.STDOUT,
                timeout=PYTEST_TIMEOUT,
                check=False,
            ).returncode
        except subprocess.TimeoutExpired:
            sink.write(f"\nmutation-gate: killed after {PYTEST_TIMEOUT:.0f} s\n")
            return -9


def run_tests(
    project: Path,
    args: Sequence[str],
    *,
    python: str,
    base_env: Mapping[str, str],
    runner: RunPytest = run_process,
) -> PytestRun:
    """Run pytest with ``args`` in the copy at ``project``; a hanging test fails after 2 min."""
    scratch = project.parent / f"{project.name}.out"
    if scratch.exists():
        shutil.rmtree(scratch)
    scratch.mkdir(parents=True)
    outcomes_file = scratch / "outcomes.json"
    env = child_env(base_env, project, scratch)
    env[OUTCOMES_ENV] = str(outcomes_file)
    argv = (
        *(python, "-m", "pytest", "-p", PLUGIN, "-q", "-p", "no:cacheprovider"),
        *("--timeout", str(TEST_TIMEOUT), *args),
    )
    code = runner(argv, project, env, scratch / "pytest.log")
    try:
        data = json.loads(outcomes_file.read_text(encoding="utf-8"))
    except OSError, ValueError:
        data = {}
    outcomes = {str(k): str(v) for k, v in data.items()} if isinstance(data, dict) else {}
    return PytestRun(code, outcomes)


@dataclass(frozen=True, slots=True)
class NamedResult:
    id: str
    title: str
    file: str
    line: int
    killed: bool
    exit_code: int
    # Outcome of each listed test (or, with --full, of every test that failed).
    tests: dict[str, str]
    problem: str | None = None


def _judge(mutant: NamedMutant, line: int, run: PytestRun, *, full: bool) -> NamedResult:
    if full:
        tests = {nodeid: out for nodeid, out in run.outcomes.items() if out == "failed"}
        killed = run.exit_code == 1 and bool(tests)
        problem = None if killed else "no test of the suite fails"
    else:
        tests = {nodeid: run.outcomes.get(nodeid, "not run") for nodeid in mutant.detected_by}
        alive = sorted(nodeid for nodeid, outcome in tests.items() if outcome != "failed")
        killed = run.exit_code == 1 and not alive
        problem = None if killed else f"not detected by {', '.join(alive) or 'the run'}"
    return NamedResult(
        mutant.id, mutant.title, mutant.file, line, killed, run.exit_code, tests, problem
    )


def run_named(
    root: Path,
    work: Path,
    named: Sequence[NamedMutant],
    markers: str,
    *,
    full: Sequence[str] | None = None,
    jobs: int = 4,
    python: str = sys.executable,
    base_env: Mapping[str, str] | None = None,
    runner: RunPytest = run_process,
) -> list[NamedResult]:
    """Kill every named mutant in its own copy; the baseline runs the same tests unmutated.

    Each mutant runs the tests of its ``detected_by`` with ``-m markers``, the baseline all
    of them. With ``full`` (mutmut's test selection) every copy runs that whole selection
    instead. Raises :class:`MutationError` when a snippet is missing or the baseline does not
    pass: a kill only means something if the same tests pass without the mutant.
    """
    env = os.environ if base_env is None else base_env
    listed = sorted({nodeid for mutant in named for nodeid in mutant.detected_by})
    args = {BASELINE: (*listed, "-m", markers)} | {
        mutant.id: (*mutant.detected_by, "-m", markers) for mutant in named
    }
    if full is not None:
        args = dict.fromkeys(args, tuple(full))
    copies = {name: work / "named" / name for name in args}
    for project in copies.values():
        copy_project(root, project)
    lines = {mutant.id: apply_mutant(copies[mutant.id], mutant) for mutant in named}

    def run(name: str) -> PytestRun:
        return run_tests(copies[name], args[name], python=python, base_env=env, runner=runner)

    with ThreadPoolExecutor(max_workers=max(1, jobs)) as pool:
        runs = dict(zip(copies, pool.map(run, copies), strict=True))
    baseline = runs[BASELINE]
    broken = (
        []
        if full is not None
        else [nodeid for nodeid in listed if baseline.outcomes.get(nodeid) != "passed"]
    )
    if baseline.exit_code != 0 or broken:
        detail = f": {', '.join(broken)}" if broken else ""
        raise MutationError(
            f"the baseline run without mutants did not pass (exit code {baseline.exit_code})"
            f"{detail}; see {copies[BASELINE]}.out/pytest.log"
        )
    return [
        _judge(mutant, lines[mutant.id], runs[mutant.id], full=full is not None) for mutant in named
    ]


# --- mutmut results -------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Mutant:
    path: str
    name: str
    line: int | None
    status: str


def status_of(exit_code: object) -> str:
    if exit_code is None or (isinstance(exit_code, int) and not isinstance(exit_code, bool)):
        return STATUS_BY_EXIT_CODE.get(exit_code, SUSPICIOUS)
    raise MutationError(f"unexpected mutmut exit code {exit_code!r}")


def parse_meta(path: str, data: object) -> list[Mutant]:
    """Mutants of one source file from mutmut's ``<file>.meta``."""
    if not isinstance(data, dict) or not isinstance(data.get("exit_code_by_key"), dict):
        raise MutationError(f"{path}: not a mutmut meta file (no exit_code_by_key)")
    spans = data.get("source_span_by_key", {})
    if not isinstance(spans, dict):
        raise MutationError(f"{path}: source_span_by_key must be an object")
    mutants = []
    for name, code in data["exit_code_by_key"].items():
        span = spans.get(name)
        line = span[0] if isinstance(span, list) and span and isinstance(span[0], int) else None
        mutants.append(Mutant(path, str(name), line, status_of(code)))
    return mutants


def read_mutmut_results(mutants_dir: Path, critical: Iterable[str]) -> list[Mutant]:
    """Every mutant of the critical modules; a module without results is an error."""
    found: list[Mutant] = []
    for module in critical:
        meta = mutants_dir / f"{module}.meta"
        try:
            data = json.loads(meta.read_text(encoding="utf-8"))
        except FileNotFoundError:
            raise MutationError(
                f"no mutmut results for {module} ({meta} is missing): run mutmut first"
            ) from None
        except (OSError, UnicodeDecodeError, ValueError) as exc:
            raise MutationError(f"{meta}: cannot read ({exc.__class__.__name__})") from None
        found.extend(parse_meta(module, data))
    return found


# --- the gate -------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Score:
    killed: int
    total: int

    @property
    def passed(self) -> bool:
        """``killed / total >= 85 %`` in integers; no mutants at all is a failure."""
        return self.total > 0 and (
            self.killed * 100 * THRESHOLD.denominator >= THRESHOLD.numerator * self.total
        )

    @property
    def percent(self) -> str:
        """Rounded down to hundredths, so 84.999… never shows as 85.00."""
        if self.total == 0:
            return "n/a"
        hundredths = self.killed * 10_000 // self.total
        return f"{hundredths // 100}.{hundredths % 100:02d}"


@dataclass(slots=True)
class Report:
    score: Score
    files: dict[str, Score]
    by_status: dict[str, int]
    survivors: list[Mutant]
    named: list[NamedResult]
    test_selection: tuple[str, ...] = ()
    problems: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not self.problems


def score_of(mutants: Iterable[Mutant]) -> Score:
    items = list(mutants)
    return Score(sum(mutant.status == KILLED for mutant in items), len(items))


def evaluate(
    mutants: Sequence[Mutant],
    named: Sequence[NamedResult],
    test_selection: Sequence[str] = (),
) -> Report:
    score = score_of(mutants)
    files = {
        path: score_of(m for m in mutants if m.path == path)
        for path in sorted({m.path for m in mutants})
    }
    by_status: dict[str, int] = {}
    for mutant in mutants:
        by_status[mutant.status] = by_status.get(mutant.status, 0) + 1
    survivors = sorted(
        (m for m in mutants if m.status != KILLED),
        key=lambda m: (m.path, m.line or 0, m.name),
    )
    problems = [f"named mutant {r.id!r} survived: {r.problem}" for r in named if not r.killed]
    if not named:
        problems.append("no named mutants were run")
    if (unchecked := by_status.get(NOT_CHECKED, 0)) > 0:
        problems.append(f"{unchecked} mutants were not checked (an interrupted mutmut run?)")
    if not score.passed:
        problems.append(
            f"mutation score {score.percent}% ({score.killed}/{score.total}) is below {THRESHOLD}%"
        )
    return Report(
        score,
        files,
        dict(sorted(by_status.items())),
        survivors,
        list(named),
        tuple(test_selection),
        problems,
    )


def to_json(report: Report) -> dict[str, Any]:
    def score(value: Score) -> dict[str, Any]:
        return {"killed": value.killed, "total": value.total, "percent": value.percent}

    return {
        "version": REPORT_VERSION,
        "passed": report.passed,
        "threshold_percent": str(THRESHOLD),
        "score": score(report.score),
        "by_status": report.by_status,
        "files": {path: score(value) for path, value in report.files.items()},
        "named": [asdict(result) for result in report.named],
        "survivors": [asdict(mutant) for mutant in report.survivors],
        "test_selection": list(report.test_selection),
        "problems": report.problems,
    }


def render(report: Report) -> str:
    lines = [
        f"mutation score {report.score.percent}% ({report.score.killed}/{report.score.total}),"
        f" threshold {THRESHOLD}%"
    ]
    width = max((len(path) for path in report.files), default=0)
    lines.extend(
        f"  {path:<{width}}  {value.percent:>6}%  {value.killed}/{value.total}"
        for path, value in report.files.items()
    )
    lines.append("named mutants:")
    lines.extend(
        f"  {'killed  ' if r.killed else 'SURVIVED'}  {r.id}  {r.file}:{r.line}  {r.title}"
        for r in report.named
    )
    lines.append(f"not killed ({len(report.survivors)}):")
    lines.extend(
        f"  {m.path}:{m.line if m.line is not None else '?'}  {m.status}  {m.name}"
        for m in report.survivors
    )
    lines.extend(f"problem: {problem}" for problem in report.problems)
    lines.append(f"mutation gate: {'PASSED' if report.passed else 'FAILED'}")
    return "\n".join(lines)


# --- command line ---------------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mutation_gate", description="Mutation gate of test plan §9.5.", allow_abbrev=False
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="command")
    for name, text in (
        ("prepare", "check the configuration and copy the project for mutmut"),
        ("gate", "run the named mutants, read mutmut's results, write the report"),
        ("named", "run the named mutants only and print what detects them"),
    ):
        sub = commands.add_parser(name, help=text, allow_abbrev=False)
        sub.add_argument("--root", type=Path, default=Path())
        sub.add_argument("--work", type=Path, required=True, help="work directory of the run")
        sub.add_argument("--markers", required=True, help="pytest -m of the qa unit suite")
        sub.add_argument("--config", type=Path, default=Path("mutation-gate.toml"))
        sub.add_argument("--coverage-config", type=Path, default=Path("coverage-gate.toml"))
        if name != "prepare":
            sub.add_argument("--jobs", type=int, default=min(os.cpu_count() or 1, 6))
            sub.add_argument("--out", type=Path, help="JSON report")
        if name == "named":
            sub.add_argument("--full", action="store_true", help="run the whole suite")
    return parser


def _write(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


def main(argv: Sequence[str] | None = None, *, runner: RunPytest = run_process) -> int:
    args = _parser().parse_args(argv)
    root: Path = args.root.resolve()
    work: Path = (root / args.work).resolve()
    try:
        setup = load_setup(root, args.markers, root / args.config, root / args.coverage_config)
        if args.command == "prepare":
            copy_project(root, work / "project")
            print(f"mutation-gate: project copied to {work / 'project'}")
            return 0
        full = setup.test_selection if args.command == "named" and args.full else None
        named = run_named(
            root, work, setup.named, args.markers, full=full, jobs=args.jobs, runner=runner
        )
        if args.command == "named":
            payload = {"named": [asdict(result) for result in named]}
            if args.out:
                _write(args.out, payload)
            print(json.dumps(payload, ensure_ascii=False, indent=1))
            return 0 if all(result.killed for result in named) else 1
        mutants = read_mutmut_results(work / "project" / MUTANTS_DIR, setup.critical)
    except MutationError as exc:
        print(f"mutation-gate: error: {exc}", file=sys.stderr)
        if getattr(args, "out", None) and args.command == "gate":
            _write(args.out, {"version": REPORT_VERSION, "passed": False, "error": str(exc)})
        return 1
    report = evaluate(mutants, named, setup.test_selection)
    if args.out:
        _write(args.out, to_json(report))
    print(render(report))
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
