"""Mutation gate logic (test plan §9.5): score, threshold, named mutants, report.

The named mutants are killed for real in ``tests/mutation``; here the gate runs on synthetic
mutmut results and on a small throwaway project.
"""

from __future__ import annotations

import ast
import json
import os
import re
import subprocess
import sys
import tomllib
from collections.abc import Mapping, Sequence
from fractions import Fraction
from pathlib import Path
from typing import Any, Final

import pytest
from hypothesis import given
from hypothesis import strategies as st
from mutmut.mutation.file_mutation import mutate_file_contents
from mutmut.stats import status_by_exit_code

from payments.tools import mutation_gate
from payments.tools.cases_report import load_results
from payments.tools.coverage_gate import load_config as load_coverage_config
from payments.tools.mutation_gate import (
    ALLOWED_MUTMUT_KEYS,
    BASELINE,
    KILLED,
    NOT_CHECKED,
    SELECTION_ENV,
    STATUS_BY_EXIT_CODE,
    SUSPICIOUS,
    THRESHOLD,
    Mutant,
    MutationError,
    NamedMutant,
    NamedResult,
    PytestRun,
    Score,
    Unmutated,
    apply_mutant,
    check_mutmut_config,
    child_env,
    copy_project,
    evaluate,
    find_snippet,
    ignored_modules,
    load_setup,
    main,
    parse_meta,
    parse_named,
    read_mutmut_results,
    render,
    run_named,
    run_tests,
    status_of,
    to_json,
    unmutated_functions,
)
from payments.tools.mutation_outcomes import OUTCOMES_ENV
from payments.tools.qa import SUITES

pytestmark = pytest.mark.unit

REPO = Path(__file__).resolve().parents[2]
MARKERS = SUITES["unit"].markers
CALC = "src/demo/calc.py"
CALC_SOURCE = """def add(a: int, b: int) -> int:
    return a + b


def is_adult(age: int) -> bool:
    return age >= 18
"""
TESTS = """import pytest

from demo.calc import add, is_adult

pytestmark = pytest.mark.unit


def test_add() -> None:
    assert add(2, 3) == 5


def test_adult_boundary() -> None:
    assert is_adult(18)
    assert not is_adult(17)


def test_unrelated() -> None:
    assert True
"""
NAMED_TOML = """
[[named]]
id = "plus-is-minus"
title = "addition subtracts"
file = "src/demo/calc.py"
original = '''
    return a + b
'''
mutated = '''
    return a - b
'''
detected_by = ["tests/test_calc.py::test_add"]

[[named]]
id = "adult-at-19"
title = "the age boundary moves"
file = "src/demo/calc.py"
original = "age >= 18"
mutated = "age > 18"
detected_by = ["tests/test_calc.py::test_adult_boundary"]
"""
PYPROJECT = f"""
[project]
name = "demo"
version = "0"

[tool.mutmut]
source_paths = ["src"]
only_mutate = ["{CALC}"]
pytest_add_cli_args_test_selection = ["-m", "unit", "tests"]
also_copy = ["coverage-gate.toml", "mutation-gate.toml"]

[tool.pytest.ini_options]
addopts = ["-p", "no:cacheprovider"]
markers = ["unit: unit"]
"""


def _named(**changes: Any) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": "m1",
        "title": "title",
        "file": "src/x.py",
        "original": "a",
        "mutated": "b",
        "detected_by": ["tests/unit/test_x.py::test_x"],
    }
    entry.update(changes)
    return {key: value for key, value in entry.items() if value is not None}


def _mutant(path: str = "src/a.py", line: int | None = 3, status: str = KILLED) -> Mutant:
    return Mutant(path, f"{path}.x_f__mutmut_{line}", line, status)


def _result(mutant_id: str = "m1", *, killed: bool = True) -> NamedResult:
    return NamedResult(
        mutant_id,
        "title",
        "src/x.py",
        7,
        killed,
        1 if killed else 0,
        {"tests/unit/test_x.py::test_x": "failed" if killed else "passed"},
        None if killed else "not detected by tests/unit/test_x.py::test_x",
    )


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


@pytest.fixture
def demo(tmp_path: Path) -> Path:
    """A tiny project with a critical module, its tests and both gate configurations."""
    root = tmp_path / "demo"
    _write(root / "pyproject.toml", PYPROJECT)
    _write(root / "coverage-gate.toml", f'package = "src/demo"\ncritical = ["{CALC}"]\n')
    _write(root / "mutation-gate.toml", NAMED_TOML)
    _write(root / "src/demo/__init__.py", "")
    _write(root / CALC, CALC_SOURCE)
    _write(root / "tests/__init__.py", "")
    _write(root / "tests/test_calc.py", TESTS)
    return root


# --- score and threshold ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("killed", "total", "passed", "percent"),
    [
        (85, 100, True, "85.00"),
        (84, 100, False, "84.00"),
        (17, 20, True, "85.00"),
        (849_999, 1_000_000, False, "84.99"),
        (850_000, 1_000_000, True, "85.00"),
        (2, 3, False, "66.66"),
        (100, 100, True, "100.00"),
        (0, 5, False, "0.00"),
        (0, 0, False, "n/a"),
    ],
)
def test_score_threshold_is_exact(killed: int, total: int, passed: bool, percent: str) -> None:
    score = Score(killed, total)
    assert (score.passed, score.percent) == (passed, percent)


@given(
    st.integers(min_value=1, max_value=10**6).flatmap(
        lambda n: st.tuples(st.integers(0, n), st.just(n))
    )
)
def test_score_matches_the_fraction(pair: tuple[int, int]) -> None:
    killed, total = pair
    assert Score(killed, total).passed == (Fraction(killed, total) * 100 >= THRESHOLD)
    assert Fraction(Score(killed, total).percent) <= Fraction(killed * 100, total)


def test_threshold_is_85_percent() -> None:
    assert THRESHOLD == 85


# --- mutmut results ---------------------------------------------------------------------------


def test_status_table_agrees_with_mutmut() -> None:
    for code, status in status_by_exit_code.items():
        assert status_of(code) == status
    assert set(STATUS_BY_EXIT_CODE) == set(status_by_exit_code)


@pytest.mark.parametrize("code", [99, -6, 4])
def test_unknown_exit_codes_are_suspicious(code: int) -> None:
    assert code not in status_by_exit_code  # mutmut's table defaults to suspicious as well
    assert status_of(code) == SUSPICIOUS


@pytest.mark.parametrize("code", [True, "1", 1.0, [1]])
def test_exit_code_must_be_an_integer_or_null(code: object) -> None:
    with pytest.raises(MutationError, match="unexpected mutmut exit code"):
        status_of(code)


def test_meta_gives_status_and_line() -> None:
    data = {
        "exit_code_by_key": {"m.f__mutmut_1": 1, "m.f__mutmut_2": 0, "m.f__mutmut_3": None},
        "source_span_by_key": {"m.f__mutmut_1": [10, 4, 10, 9], "m.f__mutmut_2": [12, 0, 13, 1]},
    }
    assert parse_meta("src/m.py", data) == [
        Mutant("src/m.py", "m.f__mutmut_1", 10, KILLED),
        Mutant("src/m.py", "m.f__mutmut_2", 12, "survived"),
        Mutant("src/m.py", "m.f__mutmut_3", None, NOT_CHECKED),
    ]


@pytest.mark.parametrize(
    "data",
    [
        [],
        {},
        {"exit_code_by_key": []},
        {"exit_code_by_key": {}, "source_span_by_key": []},
    ],
)
def test_malformed_meta_is_an_error(data: object) -> None:
    with pytest.raises(MutationError, match=r"src/m\.py"):
        parse_meta("src/m.py", data)


def test_results_are_read_for_every_critical_module(tmp_path: Path) -> None:
    for module, codes in (("src/a.py", {"a.f__mutmut_1": 1}), ("src/b.py", {"b.g__mutmut_1": 0})):
        _write(tmp_path / f"{module}.meta", json.dumps({"exit_code_by_key": codes}))
    found = read_mutmut_results(tmp_path, ["src/a.py", "src/b.py"])
    assert [(m.path, m.status) for m in found] == [("src/a.py", KILLED), ("src/b.py", "survived")]


def test_critical_module_without_results_is_an_error(tmp_path: Path) -> None:
    _write(tmp_path / "src/a.py.meta", json.dumps({"exit_code_by_key": {}}))
    with pytest.raises(MutationError, match=r"no mutmut results for src/b\.py"):
        read_mutmut_results(tmp_path, ["src/a.py", "src/b.py"])


def test_unreadable_results_are_an_error(tmp_path: Path) -> None:
    _write(tmp_path / "src/a.py.meta", "{not json")
    with pytest.raises(MutationError, match="cannot read"):
        read_mutmut_results(tmp_path, ["src/a.py"])


# --- evaluation and report --------------------------------------------------------------------


def test_survivors_are_listed_with_path_line_and_status() -> None:
    mutants = [
        *[_mutant("src/b.py", line) for line in range(1, 18)],
        _mutant("src/b.py", 40, "survived"),
        _mutant("src/a.py", 9, "timeout"),
        _mutant("src/a.py", 2, "no tests"),
    ]
    report = evaluate(mutants, [_result()])
    assert [(m.path, m.line, m.status) for m in report.survivors] == [
        ("src/a.py", 2, "no tests"),
        ("src/a.py", 9, "timeout"),
        ("src/b.py", 40, "survived"),
    ]
    assert (report.score.killed, report.score.total, report.score.percent) == (17, 20, "85.00")
    assert report.passed
    assert report.by_status == {KILLED: 17, "no tests": 1, "survived": 1, "timeout": 1}
    assert {path: (s.killed, s.total) for path, s in report.files.items()} == {
        "src/a.py": (0, 2),
        "src/b.py": (17, 18),
    }


def test_timeouts_and_suspicious_do_not_count_as_killed() -> None:
    mutants = [*[_mutant(line=n) for n in range(84)], _mutant(status="timeout")]
    mutants += [_mutant(status=SUSPICIOUS)] * 15
    report = evaluate(mutants, [_result()])
    assert (report.score.killed, report.score.total) == (84, 100)
    assert report.problems == ["mutation score 84.00% (84/100) is below 85%"]
    assert not report.passed


def test_a_surviving_named_mutant_fails_the_gate_whatever_the_score() -> None:
    report = evaluate([_mutant()], [_result("m1"), _result("m2", killed=False)])
    assert report.score.percent == "100.00"
    assert report.problems == [
        "named mutant 'm2' survived: not detected by tests/unit/test_x.py::test_x"
    ]


def test_unchecked_mutants_and_missing_named_mutants_fail() -> None:
    report = evaluate([_mutant(), _mutant(status=NOT_CHECKED)], [])
    assert report.problems == [
        "no named mutants were run",
        "1 mutants were not checked (an interrupted mutmut run?)",
        "mutation score 50.00% (1/2) is below 85%",
    ]


def test_no_mutants_at_all_fail() -> None:
    assert evaluate([], [_result()]).problems == ["mutation score n/a% (0/0) is below 85%"]


def test_report_format() -> None:
    selection = ("-m", MARKERS, "tests")
    skipped = [Unmutated("src/b.py", "C.p", 9, "decorated: @property")]
    report = evaluate(
        [_mutant(), _mutant("src/b.py", 5, "survived")], [_result()], selection, skipped
    )
    data = to_json(report)
    assert json.loads(json.dumps(data)) == data
    assert data == {
        "version": 1,
        "passed": False,
        "threshold_percent": "85",
        "score": {"killed": 1, "total": 2, "percent": "50.00"},
        "by_status": {KILLED: 1, "survived": 1},
        "files": {
            "src/a.py": {"killed": 1, "total": 1, "percent": "100.00"},
            "src/b.py": {"killed": 0, "total": 1, "percent": "0.00"},
        },
        "named": [
            {
                "id": "m1",
                "title": "title",
                "file": "src/x.py",
                "line": 7,
                "killed": True,
                "exit_code": 1,
                "tests": {"tests/unit/test_x.py::test_x": "failed"},
                "problem": None,
            }
        ],
        "survivors": [
            {"path": "src/b.py", "name": "src/b.py.x_f__mutmut_5", "line": 5, "status": "survived"}
        ],
        "test_selection": list(selection),
        "not_mutated": [
            {"path": "src/b.py", "function": "C.p", "line": 9, "reason": "decorated: @property"}
        ],
        "problems": ["mutation score 50.00% (1/2) is below 85%"],
    }
    text = render(report)
    assert "not mutated by mutmut (1):\n  src/b.py:9  C.p  decorated: @property" in text
    assert "src/b.py:5  survived  src/b.py.x_f__mutmut_5" in text
    assert "killed    m1  src/x.py:7  title" in text
    assert text.endswith("mutation gate: FAILED")


def test_render_marks_survivors_without_a_line() -> None:
    report = evaluate([_mutant(line=None, status="survived")], [_result(killed=False)])
    text = render(report)
    assert "src/a.py:?  survived" in text
    assert "SURVIVED  m1" in text


# --- configuration ----------------------------------------------------------------------------


UNMUTATED_SOURCE = """
from typing import Protocol


def plain(x):
    return x + 1


class Port(Protocol):
    def send(self, x): ...


class Thing:
    @property
    def size(self):
        return 1

    @staticmethod
    def make():
        return Thing()

    @classmethod
    def build(cls):
        return cls()

    @functools.cache
    @staticmethod
    def cached():
        return 2

    def __new__(cls):
        return super().__new__(cls)

    async def run(self):
        return 3
"""


def test_functions_mutmut_skips_are_listed() -> None:
    found = unmutated_functions("src/t.py", UNMUTATED_SOURCE)
    assert [(u.function, u.line, u.reason) for u in found] == [
        ("Port.send", 10, "method of a Protocol class"),
        ("Thing.size", 15, "decorated: @property"),
        ("Thing.cached", 28, "decorated: @functools.cache, @staticmethod"),
        ("Thing.__new__", 31, "mutmut never mutates __new__"),
    ]
    assert {u.path for u in found} == {"src/t.py"}


def test_repository_lists_its_unmutated_properties() -> None:
    setup = load_setup(REPO, MARKERS, REPO / "mutation-gate.toml", REPO / "coverage-gate.toml")
    found = {(u.path, u.function) for u in setup.unmutated}
    assert ("src/payments/domain/transitions.py", "PaymentState.is_final") in found
    assert all(u.path in setup.critical for u in setup.unmutated)


def test_named_mutant_is_parsed() -> None:
    assert parse_named({"named": [_named()]}) == (
        NamedMutant("m1", "title", "src/x.py", "a", "b", ("tests/unit/test_x.py::test_x",)),
    )


def test_deletion_is_a_valid_mutation() -> None:
    assert parse_named({"named": [_named(mutated="")]})[0].mutated == ""


@pytest.mark.parametrize(
    ("data", "message"),
    [
        ({}, "at least one"),
        ({"named": []}, "at least one"),
        ({"named": [_named()], "threshold": 50}, "unknown keys threshold"),
        ({"named": ["x"]}, "expected a table"),
        ({"named": [_named(skip=True)]}, "unknown keys skip"),
        ({"named": [_named(id="Bad Id")]}, "lowercase slug"),
        ({"named": [_named(id=BASELINE)]}, "lowercase slug"),
        ({"named": [_named(id=None)]}, "'id' must be"),
        ({"named": [_named(title=" ")]}, "'title' must be"),
        ({"named": [_named(original="")]}, "'original' must be"),
        ({"named": [_named(mutated=None)]}, "'mutated' must be"),
        ({"named": [_named(mutated="a")]}, "must differ"),
        ({"named": [_named(file="/etc/x.py")]}, "relative POSIX"),
        ({"named": [_named(file="src/../x.py")]}, "relative POSIX"),
        ({"named": [_named(file="src\\x.py")]}, "relative POSIX"),
        ({"named": [_named(file="src/x.txt")]}, "relative POSIX"),
        ({"named": [_named(detected_by=[])]}, "non-empty list"),
        ({"named": [_named(detected_by="tests/a.py::t")]}, "non-empty list"),
        ({"named": [_named(detected_by=[1])]}, "non-empty list"),
        ({"named": [_named(detected_by=["tests/a.py"])]}, "not a test node ID"),
        ({"named": [_named(detected_by=["tests/a.py::"])]}, "not a test node ID"),
        ({"named": [_named(detected_by=["src/a.py::t"])]}, "not a test node ID"),
        ({"named": [_named(detected_by=["tests/a::t"])]}, "not a test node ID"),
        ({"named": [_named(detected_by=["tests/a.py::t"] * 2)]}, "twice"),
        ({"named": [_named(), _named()]}, "unique"),
    ],
)
def test_bad_named_configuration_is_rejected(data: dict[str, Any], message: str) -> None:
    with pytest.raises(MutationError, match=message):
        parse_named(data)


def test_unreadable_configuration_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(MutationError, match="cannot read"):
        mutation_gate.load_named(tmp_path / "missing.toml")


def _pyproject(**changes: Any) -> dict[str, Any]:
    table: dict[str, Any] = {
        "source_paths": ["src"],
        "only_mutate": ["src/b.py", "src/a.py"],
        "pytest_add_cli_args_test_selection": ["-m", MARKERS, "tests"],
    }
    table.update(changes)
    return {"tool": {"mutmut": {k: v for k, v in table.items() if v is not None}}}


def _selection(*extra: str) -> dict[str, Any]:
    return _pyproject(pytest_add_cli_args_test_selection=["-m", MARKERS, "tests", *extra])


def test_matching_mutmut_configuration_has_no_problems() -> None:
    assert check_mutmut_config(_pyproject(), ["src/a.py", "src/b.py"], MARKERS) == []


@pytest.mark.parametrize(
    ("pyproject", "message"),
    [
        ({}, "no \\[tool.mutmut\\]"),
        ({"tool": {"mutmut": 1}}, "no \\[tool.mutmut\\]"),
        (_pyproject(source_paths=["src/payments"]), "source_paths"),
        (_pyproject(only_mutate=["src/a.py"]), "only_mutate"),
        (_pyproject(only_mutate=["src/*"]), "only_mutate"),
        (_pyproject(only_mutate=None), "only_mutate"),
        (_pyproject(pytest_add_cli_args_test_selection=None), "must be a list"),
        (_pyproject(pytest_add_cli_args_test_selection=[1]), "must be a list"),
        (_pyproject(pytest_add_cli_args_test_selection=["tests"]), "must select"),
        (_pyproject(pytest_add_cli_args_test_selection=["-m", "unit"]), "must select"),
        (_pyproject(pytest_add_cli_args_test_selection=["-m"]), "must select"),
        (
            _pyproject(pytest_add_cli_args_test_selection=["-m", MARKERS, "-m", "unit"]),
            "exactly once",
        ),
        (_selection("-k", "not slow"), "'-k' is not allowed"),
        (_selection("--deselect=tests/a.py::t"), "is not allowed"),
        (_selection("@args.txt"), "'@args.txt' is not allowed"),
        (_selection("src"), "single path 'tests'"),
        (_selection("tests_other"), "single path 'tests'"),
        (_selection("tests/unit"), "single path 'tests'"),
        (_pyproject(pytest_add_cli_args_test_selection=["-m", MARKERS]), "single path 'tests'"),
        (
            _pyproject(pytest_add_cli_args_test_selection=["-m", MARKERS, "tests/unit"]),
            "single path 'tests'",
        ),
        (_selection("--ignore=tests"), "only leave out a test module"),
        (_selection("--ignore=src/a.py"), "only leave out a test module"),
        (_selection("--ignore=tests/../src/a.py"), "only leave out a test module"),
        (_selection("--ignore=tests/unit"), "only leave out a test module"),
        (_pyproject(do_not_mutate=["src/a.py"]), "do_not_mutate is not allowed"),
        (_pyproject(mutants_dir="../m"), "mutants_dir is not allowed"),
        (_pyproject(type_check_command=["mypy"]), "type_check_command is not allowed"),
        (_pyproject(pytest_add_cli_args=["-k", "x"]), "pytest_add_cli_args is not allowed"),
        # An allow-list: a setting nobody reviewed is refused too, whatever it does.
        (_pyproject(max_stack_depth=2), "max_stack_depth is not allowed"),
        (_pyproject(debug=True), "debug is not allowed"),
        (_pyproject(use_git_change_detection=True), "use_git_change_detection must be false"),
        (_pyproject(also_copy="docs/"), "also_copy must be a list"),
    ],
)
def test_mutmut_configuration_drift_is_reported(pyproject: dict[str, Any], message: str) -> None:
    problems = check_mutmut_config(pyproject, ["src/a.py", "src/b.py"], MARKERS)
    assert any(re.search(message, problem) for problem in problems), problems


def test_selection_may_leave_out_whole_test_modules() -> None:
    selection = _selection("--ignore=tests/unit/test_a.py", "--ignore=tests/test_b.py")
    assert check_mutmut_config(selection, ["src/a.py", "src/b.py"], MARKERS) == []
    args = selection["tool"]["mutmut"]["pytest_add_cli_args_test_selection"]
    assert ignored_modules(args) == ["tests/unit/test_a.py", "tests/test_b.py"]


def test_every_entry_of_the_copy_must_reach_mutmuts_copy() -> None:
    copied = ["Dockerfile", "README.md", "compose.yaml", "docs", "pyproject.toml", "src", "tests"]
    config = _pyproject(also_copy=["docs/", "compose.yaml"])
    assert check_mutmut_config(config, ["src/a.py", "src/b.py"], MARKERS, copied) == [
        "[tool.mutmut] also_copy misses Dockerfile, README.md: the tests read them"
    ]
    config = _pyproject(also_copy=["docs/", "compose.yaml", "Dockerfile", "README.md"])
    assert check_mutmut_config(config, ["src/a.py", "src/b.py"], MARKERS, copied) == []


def test_allowed_settings_are_the_ones_the_repository_uses() -> None:
    with (REPO / "pyproject.toml").open("rb") as stream:
        table = tomllib.load(stream)["tool"]["mutmut"]
    assert set(table) == ALLOWED_MUTMUT_KEYS


# Never part of a copy: version control, local environments, the run's own outputs and the
# secrets bootstrap writes (gitignored, present after a run of §8.3). Tests may name them (to
# skip or check them) but must not need them to pass.
NOT_COPIED = frozenset({".git", ".venv", "artifacts", ".secrets", ".secrets-test"})


# Separators around a path inside a longer string: a shell command, an option, a message.
_PATH_SPLIT: Final = re.compile(r"[\s'\"=:,;()\[\]{}<>|]+")


def path_words(source: str) -> set[str]:
    """Every word of every string literal in ``source`` that could be a relative path.

    Literal parts of f-strings are literals too, and each part of ``ROOT / "docs" / "x.md"`` is
    one, so ``f"{ROOT}/compose.yaml"``, ``"docker compose -f compose.test.yaml"`` and ``ROOT /
    "Dockerfile"`` all count; a leading ``/`` or ``./`` is dropped.
    """
    words: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            for word in _PATH_SPLIT.split(node.value):
                words.add(word.removeprefix("./").lstrip("/"))
    return words - {""}


def test_path_words_see_f_strings_joins_and_commands() -> None:
    source = (
        'a = f"{ROOT}/compose.yaml"\n'
        'b = ROOT / "docs" / "x.md"\n'
        'c = "docker compose -f ./compose.test.yaml up"\n'
        'd = f"--env-file={ROOT}/.env.example"\n'
    )
    words = path_words(source)
    assert {"compose.yaml", "docs", "x.md", "compose.test.yaml", ".env.example"} <= words
    assert not {w for w in words if w.startswith("/") or w.startswith("./")}


def test_every_root_file_the_tests_name_is_copied_for_mutmut(tmp_path: Path) -> None:
    """A test that reads ``ROOT / name`` fails in mutmut's copy unless ``name`` is copied.

    Every top-level entry of the repository that some test names in a string literal (see
    :func:`path_words`: ``"compose.yaml"``, ``"docs/..."``, ``f"{ROOT}/Dockerfile"``) must be
    in the gate's copy and, through ``also_copy``, in mutmut's. Names a test computes (a glob,
    ``iterdir``, a string built from variables) are not seen; the clean baseline run of the
    selection in the copy catches those.
    """
    _check_root_files(REPO, tmp_path / "copy")


@pytest.mark.parametrize("directory", [".secrets", ".secrets-test"])
def test_a_secrets_directory_beside_the_code_is_never_copied(
    tmp_path: Path, directory: str
) -> None:
    """After ``bootstrap``/``bootstrap-test`` the checkout has them; tests name them."""
    repo = tmp_path / "repo"
    copy_project(REPO, repo)
    (repo / directory).mkdir()
    _check_root_files(repo, tmp_path / "copy")
    assert not (tmp_path / "copy" / directory).exists()


def _check_root_files(repo: Path, copy: Path) -> None:
    words: set[str] = set()
    for path in (repo / "tests").rglob("*.py"):
        words |= path_words(path.read_text(encoding="utf-8"))
    entries = {path.name for path in repo.iterdir()} - mutation_gate._SKIP_NAMES
    named = {
        name for name in entries if name in words or any(w.startswith(f"{name}/") for w in words)
    }
    assert {"Dockerfile", "compose.yaml", ".dockerignore", "README.md"} <= named
    copy_project(repo, copy)
    copied = {path.name for path in copy.iterdir()}
    assert named - NOT_COPIED <= copied, sorted(named - NOT_COPIED - copied)
    with (repo / "pyproject.toml").open("rb") as stream:
        table = tomllib.load(stream)["tool"]["mutmut"]
    in_mutmut = {entry.rstrip("/") for entry in table["also_copy"]} | mutation_gate.MUTMUT_COPIES
    assert named - NOT_COPIED <= in_mutmut, sorted(named - NOT_COPIED - in_mutmut)
    assert not NOT_COPIED & copied


def test_repository_configuration_matches_the_plan() -> None:
    """The real pyproject.toml, coverage-gate.toml and mutation-gate.toml agree (§9.5)."""
    setup = load_setup(REPO, MARKERS, REPO / "mutation-gate.toml", REPO / "coverage-gate.toml")
    assert setup.critical == load_coverage_config(REPO / "coverage-gate.toml").critical
    assert len(setup.named) == 5
    with (REPO / "pyproject.toml").open("rb") as stream:
        table = tomllib.load(stream)["tool"]["mutmut"]
    assert setup.test_selection == tuple(table["pytest_add_cli_args_test_selection"])


def test_selected_meta_checks_pass_on_mutmuts_view_of_the_sources(tmp_path: Path) -> None:
    """mutmut's clean run must pass: no selected meta check may trip over the mutants.

    In mutmut's copy every critical module holds all of its mutants side by side, each a
    function of its own behind a trampoline (``x_f__mutmut_1``, ...), and only the one under
    test runs. A check that reads the sources as text or a syntax tree sees them all at once,
    whichever is active: it kills no mutant, and the first mutant that breaks its rule (a log
    call whose action became ``None``) fails the stats run, and with it ``qa mutation``,
    after the long wait for mutmut. Such checks are in ``tests/meta`` (``support.py`` scans
    the code base), so the selection's part of ``tests/meta`` runs here on a copy whose
    critical modules were rewritten by mutmut's own generator. A check that fails here
    belongs in the ``--ignore`` list of ``[tool.mutmut]``.
    """
    project = tmp_path / "project"
    copy_project(REPO, project)
    setup = load_setup(REPO, MARKERS, REPO / "mutation-gate.toml", REPO / "coverage-gate.toml")
    for module in setup.critical:
        path = project / module
        mutated = mutate_file_contents(module, path.read_text(encoding="utf-8")).code
        assert "__mutmut_orig" in mutated, module  # the copy is what mutmut's runs see
        path.write_text(mutated, encoding="utf-8")
    args = ["tests/meta" if arg == "tests" else arg for arg in setup.test_selection]
    assert args != list(setup.test_selection)

    run = run_tests(project, args, python=sys.executable, base_env=os.environ)

    failed = sorted(node for node, outcome in run.outcomes.items() if outcome != "passed")
    log = (tmp_path / "project.out" / "pytest.log").read_text(encoding="utf-8")
    assert (run.exit_code, failed) == (0, []), log[-3000:]
    assert any(node.startswith("tests/meta/") for node in run.outcomes)


@pytest.mark.parametrize(("source", "count"), [("x = 1\n", 0), ("a + b\na + b\n", 2)])
def test_snippet_must_occur_exactly_once(source: str, count: int) -> None:
    with pytest.raises(MutationError, match=f"occurs {count} times, expected exactly once"):
        find_snippet(source, "a + b")


def test_snippet_line_is_where_it_starts() -> None:
    assert find_snippet("one\ntwo\nthree\n", "two\nthr") == 2


def test_missing_snippet_stops_the_setup(demo: Path) -> None:
    _write(demo / CALC, CALC_SOURCE.replace("a + b", "b + a"))
    with pytest.raises(MutationError, match=r"'plus-is-minus' in src/demo/calc\.py: the orig"):
        load_setup(demo, "unit", demo / "mutation-gate.toml", demo / "coverage-gate.toml")


def test_setup_collects_every_problem(demo: Path) -> None:
    _write(demo / CALC, CALC_SOURCE + "x = 1  # pragma: no mutate\n")
    (demo / "mutation-gate.toml").write_text(
        NAMED_TOML.replace(
            'file = "src/demo/calc.py"\noriginal = "age', 'file = "src/no.py"\noriginal = "age'
        ),
        encoding="utf-8",
    )
    with pytest.raises(MutationError) as excinfo:
        load_setup(demo, "other", demo / "mutation-gate.toml", demo / "coverage-gate.toml")
    message = str(excinfo.value)
    assert "must select -m 'other'" in message
    assert "'pragma: no mutate' is not allowed" in message
    assert "'adult-at-19': cannot read src/no.py (FileNotFoundError)" in message


def test_unreadable_critical_module_and_coverage_config(demo: Path) -> None:
    (demo / CALC).unlink()
    with pytest.raises(MutationError, match=r"critical module src/demo/calc\.py: cannot read"):
        load_setup(demo, "unit", demo / "mutation-gate.toml", demo / "coverage-gate.toml")
    with pytest.raises(MutationError, match="cannot read config"):
        load_setup(demo, "unit", demo / "mutation-gate.toml", demo / "missing.toml")


def test_apply_mutant_patches_the_copy_only(demo: Path, tmp_path: Path) -> None:
    [plus, _] = mutation_gate.load_named(demo / "mutation-gate.toml")
    copy = tmp_path / "copy"
    copy_project(demo, copy)
    assert apply_mutant(copy, plus) == 2
    assert "return a - b" in (copy / CALC).read_text(encoding="utf-8")
    assert (demo / CALC).read_text(encoding="utf-8") == CALC_SOURCE
    with pytest.raises(MutationError, match="occurs 0 times"):
        apply_mutant(copy, plus)  # already applied
    (copy / CALC).unlink()
    with pytest.raises(MutationError, match=r"cannot read src/demo/calc\.py"):
        apply_mutant(copy, plus)


# --- copies and pytest runs -------------------------------------------------------------------


def test_copy_is_fresh_and_leaves_caches_out(demo: Path, tmp_path: Path) -> None:
    for name in ("__pycache__/calc.pyc", ".hypothesis/x", "mutants/old.py"):
        _write(demo / "src" / name, "junk")
    _write(demo / "uv.lock", "lock")
    _write(demo / "notes.md", "not an input")
    target = tmp_path / "copy"
    _write(target / "stale.txt", "from an earlier run")
    copy_project(demo, target)
    assert (target / CALC).read_text(encoding="utf-8") == CALC_SOURCE
    assert (target / "uv.lock").is_file()
    assert (target / "tests" / "test_calc.py").is_file()
    for absent in ("stale.txt", "notes.md", "src/__pycache__", "src/.hypothesis", "src/mutants"):
        assert not (target / absent).exists()


def test_copy_inside_the_project_skips_itself(demo: Path) -> None:
    target = demo / "tests" / "work"
    copy_project(demo, target)
    assert (target / "tests" / "test_calc.py").is_file()
    assert not (target / "tests" / "work").exists()


@pytest.mark.parametrize("relative", [".", ".."])
def test_copy_never_contains_its_source(demo: Path, relative: str) -> None:
    with pytest.raises(MutationError, match="would contain the project"):
        copy_project(demo, demo / relative)


def test_child_environment_is_isolated(tmp_path: Path) -> None:
    base = {
        "PATH": "/bin",
        "COVERAGE_PROCESS_CONFIG": "x",
        "COVERAGE_PROCESS_START": "x",
        "COVERAGE_FILE": "x",
        "PYTEST_ADDOPTS": "--co",
        "PYTEST_PLUGINS": "evil",
        "QA_SUITE": "unit",
        "QA_RUN_ID": "run-1",
        "PYTHONPATH": "/elsewhere",
        "ARTIFACTS_DIR": "/run",
    }
    env = child_env(base, tmp_path / "copy", tmp_path / "out")
    assert env == {
        "PATH": "/bin",
        "PYTHONPATH": str(tmp_path / "copy" / "src"),
        "PYTHONDONTWRITEBYTECODE": "1",
        "ARTIFACTS_DIR": str(tmp_path / "out"),
        "COVERAGE_FILE": str(tmp_path / "out" / ".coverage"),
    }


class FakePytest:
    """Fails the listed tests whose mutation is present in the copy at ``cwd``."""

    def __init__(self, *, baseline_code: int = 0) -> None:
        self.baseline_code = baseline_code
        self.calls: list[tuple[tuple[str, ...], Path]] = []

    def __call__(self, argv: Sequence[str], cwd: Path, env: Mapping[str, str], log: Path) -> int:
        self.calls.append((tuple(argv), cwd))
        source = (cwd / CALC).read_text(encoding="utf-8")
        tests = [arg for arg in argv if "::" in arg] or [
            "tests/test_calc.py::test_add",
            "tests/test_calc.py::test_adult_boundary",
            "tests/test_calc.py::test_unrelated",
        ]
        broken = {
            "tests/test_calc.py::test_add": "a - b" in source,
            "tests/test_calc.py::test_adult_boundary": "age > 18" in source,
        }
        outcomes = {test: "failed" if broken.get(test) else "passed" for test in tests}
        Path(env[OUTCOMES_ENV]).write_text(json.dumps(outcomes), encoding="utf-8")
        log.write_text("log\n", encoding="utf-8")
        if cwd.name == BASELINE:
            return self.baseline_code
        return 1 if "failed" in outcomes.values() else 0


def test_run_tests_builds_the_pytest_command(demo: Path) -> None:
    fake = FakePytest()
    args = ["tests/test_calc.py::test_add", "-m", "unit"]
    run = run_tests(demo, args, python="py", base_env={}, runner=fake)
    assert run == PytestRun(0, {"tests/test_calc.py::test_add": "passed"})
    [(argv, cwd)] = fake.calls
    assert cwd == demo
    assert argv == (
        *("py", "-m", "pytest", "-p", "payments.tools.mutation_outcomes", "-q"),
        *("-p", "no:cacheprovider", "--timeout", "120", *args),
    )


@pytest.mark.parametrize(
    ("args", "flagged"),
    [
        (["-m", "unit", "tests", "--ignore=tests/test_x.py"], True),
        (["-m", "unit", "tests"], False),
        (["tests/test_calc.py::test_add", "-m", "unit"], False),
    ],
)
def test_only_runs_of_the_selection_may_ignore_modules(
    demo: Path, args: list[str], flagged: bool
) -> None:
    seen: list[Mapping[str, str]] = []

    def runner(argv: Sequence[str], cwd: Path, env: Mapping[str, str], log: Path) -> int:
        seen.append(env)
        return 0

    run_tests(demo, args, python="py", base_env={SELECTION_ENV: "1"}, runner=runner)
    assert (seen[0].get(SELECTION_ENV) == "1") is flagged


def test_run_without_outcomes_has_none(demo: Path) -> None:
    def crash(argv: Sequence[str], cwd: Path, env: Mapping[str, str], log: Path) -> int:
        return 4

    assert run_tests(demo, [], python="py", base_env={}, runner=crash) == PytestRun(4, {})


def test_named_mutants_are_killed_by_their_tests(demo: Path, tmp_path: Path) -> None:
    named = mutation_gate.load_named(demo / "mutation-gate.toml")
    fake = FakePytest()
    results = run_named(demo, tmp_path, named, "unit", base_env={}, runner=fake)
    assert [(r.id, r.killed, r.line, r.tests) for r in results] == [
        ("plus-is-minus", True, 2, {"tests/test_calc.py::test_add": "failed"}),
        ("adult-at-19", True, 6, {"tests/test_calc.py::test_adult_boundary": "failed"}),
    ]
    runs = {cwd.name: argv for argv, cwd in fake.calls}
    assert set(runs) == {BASELINE, "plus-is-minus", "adult-at-19"}
    # The copies did their job; their pytest logs stay next to where they were.
    for name in runs:
        assert not (tmp_path / "named" / name).exists()
        assert (tmp_path / "named" / f"{name}.out" / "pytest.log").is_file()
    assert runs[BASELINE][-4:-2] == (
        "tests/test_calc.py::test_add",
        "tests/test_calc.py::test_adult_boundary",
    )


def test_named_mutant_survives_when_a_listed_test_passes(demo: Path, tmp_path: Path) -> None:
    text = NAMED_TOML.replace(
        'detected_by = ["tests/test_calc.py::test_add"]',
        'detected_by = ["tests/test_calc.py::test_add", "tests/test_calc.py::test_unrelated"]',
    )
    named = parse_named(tomllib.loads(text))
    results = run_named(demo, tmp_path, named, "unit", base_env={}, runner=FakePytest())
    assert not results[0].killed
    assert results[0].problem == "not detected by tests/test_calc.py::test_unrelated"
    assert results[1].killed
    # The surviving mutant's copy is kept for inspection, the others are gone.
    assert (tmp_path / "named" / "plus-is-minus" / CALC).is_file()
    assert not (tmp_path / "named" / "adult-at-19").exists()
    assert not (tmp_path / "named" / BASELINE).exists()


def test_baseline_must_pass(demo: Path, tmp_path: Path) -> None:
    named = mutation_gate.load_named(demo / "mutation-gate.toml")
    with pytest.raises(MutationError, match=r"baseline run without mutants did not pass \(exit"):
        run_named(demo, tmp_path, named, "unit", base_env={}, runner=FakePytest(baseline_code=1))
    assert (tmp_path / "named" / BASELINE / CALC).is_file()  # kept to find out why


def test_baseline_must_run_every_listed_test(demo: Path, tmp_path: Path) -> None:
    text = NAMED_TOML.replace("tests/test_calc.py::test_add", "tests/test_calc.py::test_gone")
    named = parse_named(tomllib.loads(text))

    def runner(argv: Sequence[str], cwd: Path, env: Mapping[str, str], log: Path) -> int:
        outcomes = {"tests/test_calc.py::test_adult_boundary": "passed"}
        Path(env[OUTCOMES_ENV]).write_text(json.dumps(outcomes), encoding="utf-8")
        return 0

    with pytest.raises(MutationError, match=r"code 0\): tests/test_calc.py::test_gone; see"):
        run_named(demo, tmp_path, named, "unit", base_env={}, runner=runner)


def test_full_run_lists_every_failing_test(demo: Path, tmp_path: Path) -> None:
    named = mutation_gate.load_named(demo / "mutation-gate.toml")
    fake = FakePytest()
    selection = ("-m", "unit", "tests")
    results = run_named(demo, tmp_path, named, "unit", full=selection, base_env={}, runner=fake)
    assert [(r.id, r.killed, r.tests) for r in results] == [
        ("plus-is-minus", True, {"tests/test_calc.py::test_add": "failed"}),
        ("adult-at-19", True, {"tests/test_calc.py::test_adult_boundary": "failed"}),
    ]
    assert all(argv[-3:] == selection for argv, _ in fake.calls)


def test_full_run_reports_a_mutant_no_test_detects(demo: Path, tmp_path: Path) -> None:
    text = NAMED_TOML.replace('mutated = "age > 18"', 'mutated = "age >= 18 "')
    named = parse_named(tomllib.loads(text))
    results = run_named(
        demo, tmp_path, named, "unit", full=("tests",), base_env={}, runner=FakePytest()
    )
    assert (results[1].killed, results[1].problem) == (False, "no test of the suite fails")


def test_process_runner_logs_output_and_kills_a_hang(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "out.log"
    code = mutation_gate.run_process(
        [sys.executable, "-c", "print('hello'); raise SystemExit(3)"], tmp_path, os.environ, log
    )
    assert (code, log.read_text(encoding="utf-8")) == (3, "hello\n")
    monkeypatch.setattr(mutation_gate, "PYTEST_TIMEOUT", 0.2)
    code = mutation_gate.run_process(
        [sys.executable, "-c", "import time; time.sleep(30)"], tmp_path, os.environ, log
    )
    assert code == -9
    assert "killed after 0 s" in log.read_text(encoding="utf-8")


# --- command line, end to end on the demo project --------------------------------------------


def _meta(root: Path, codes: Mapping[str, int | None]) -> None:
    meta = root / "work" / "project" / "mutants" / f"{CALC}.meta"
    _write(meta, json.dumps({"exit_code_by_key": codes, "source_span_by_key": {}}))


def _main(demo: Path, *args: str, real: bool = False) -> int:
    """``main`` on the demo project; pytest runs for real only when ``real`` is set."""
    argv = [args[0], "--root", str(demo), "--work", "work", "--markers", "unit", *args[1:]]
    return main(argv) if real else main(argv, runner=FakePytest())


def test_prepare_copies_the_project(demo: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert _main(demo, "prepare") == 0
    assert (demo / "work" / "project" / CALC).read_text(encoding="utf-8") == CALC_SOURCE
    assert "project copied to" in capsys.readouterr().out


def test_prepare_refuses_a_drifted_configuration(
    demo: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["prepare", "--root", str(demo), "--work", "w", "--markers", "other"]) == 1
    assert "must select -m 'other'" in capsys.readouterr().err
    assert not (demo / "w").exists()


def test_gate_kills_named_mutants_for_real_and_writes_the_report(
    demo: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _main(demo, "prepare") == 0
    _meta(demo, {f"demo.calc.x_add__mutmut_{n}": 1 for n in range(1, 7)} | {"s": 0})
    out = demo / "report.json"
    assert _main(demo, "gate", "--out", str(out), "--jobs", "3", real=True) == 0
    report = json.loads(out.read_text(encoding="utf-8"))
    assert (report["passed"], report["score"]) == (
        True,
        {"killed": 6, "total": 7, "percent": "85.71"},
    )
    assert [(n["id"], n["killed"], n["tests"]) for n in report["named"]] == [
        ("plus-is-minus", True, {"tests/test_calc.py::test_add": "failed"}),
        ("adult-at-19", True, {"tests/test_calc.py::test_adult_boundary": "failed"}),
    ]
    assert report["survivors"] == [{"path": CALC, "name": "s", "line": None, "status": "survived"}]
    assert capsys.readouterr().out.endswith("mutation gate: PASSED\n")


def test_gate_fails_below_the_threshold(demo: Path) -> None:
    _meta(demo, {"k": 1, "s": 0})
    out = demo / "report.json"
    assert _main(demo, "gate", "--out", str(out)) == 1
    assert json.loads(out.read_text(encoding="utf-8"))["problems"] == [
        "mutation score 50.00% (1/2) is below 85%"
    ]


def _case_file(directory: Path) -> tuple[str | None, dict[str, Any]]:
    run_id, results = load_results(directory)
    [result] = results.values()
    return run_id, {"cases": sorted(result.cases), "outcome": result.outcome}


@pytest.mark.parametrize(
    ("meta", "code", "outcome"), [({"k": 1}, 0, "passed"), ({"s": 0}, 1, "failed")]
)
def test_gate_records_qa05_from_its_verdict(
    demo: Path, monkeypatch: pytest.MonkeyPatch, meta: dict[str, int], code: int, outcome: str
) -> None:
    """QA-05 needs the score and the named mutants, not only the named tests passing."""
    monkeypatch.setenv("QA_RUN_ID", "run-7")
    _meta(demo, meta)
    cases = demo / "cases"
    assert _main(demo, "gate", "--cases", str(cases)) == code
    assert [path.name for path in cases.iterdir()] == ["mutation-gate.json"]
    assert _case_file(cases) == ("run-7", {"cases": ["QA-05"], "outcome": outcome})


def test_gate_error_records_qa05_as_failed(demo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("QA_RUN_ID", raising=False)
    cases = demo / "cases"
    assert _main(demo, "gate", "--cases", str(cases)) == 1  # no mutmut results
    assert _case_file(cases) == ("local", {"cases": ["QA-05"], "outcome": "failed"})


@pytest.mark.parametrize("command", ["gate", "named", "prepare"])
def test_an_unexpected_crash_still_fails_the_gate(
    demo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: str,
) -> None:
    """A bug in the gate itself must not leave QA-05 or the report out (or a stale pass)."""

    def crash(*args: object, **kwargs: object) -> None:
        raise RuntimeError("boom")

    monkeypatch.setenv("QA_RUN_ID", "run-7")
    monkeypatch.setattr(mutation_gate, "load_setup", crash)
    out, cases = demo / "report.json", demo / "cases"
    if command == "gate":
        out.write_text('{"passed": true}', encoding="utf-8")
        cases.mkdir()
        record = mutation_gate.case_result(passed=True, run_id="run-7")
        (cases / mutation_gate.CASES_FILE).write_text(json.dumps(record), encoding="utf-8")
        assert _main(demo, command, "--out", str(out), "--cases", str(cases)) == 1
        report = json.loads(out.read_text(encoding="utf-8"))
        assert report == {"version": 1, "passed": False, "error": "unexpected RuntimeError: boom"}
        assert _case_file(cases) == ("run-7", {"cases": ["QA-05"], "outcome": "failed"})
    else:
        assert _main(demo, command) == 1
        assert not cases.exists()
    err = capsys.readouterr().err
    assert "Traceback" in err
    assert err.endswith("mutation-gate: error: unexpected RuntimeError: boom\n")


def test_gate_with_a_bad_run_id_records_nothing(
    demo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("QA_RUN_ID", "../x")
    _meta(demo, {"k": 1})
    assert _main(demo, "gate", "--cases", str(demo / "cases")) == 0
    assert not (demo / "cases").exists()
    assert "QA_RUN_ID" in capsys.readouterr().err


def test_gate_without_mutmut_results_is_an_error(
    demo: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = demo / "report.json"
    assert _main(demo, "gate", "--out", str(out)) == 1
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["passed"] is False
    assert report["error"].startswith(f"no mutmut results for {CALC}")
    assert "mutation-gate: error: no mutmut results" in capsys.readouterr().err


def test_gate_without_report_file_still_answers(demo: Path) -> None:
    _meta(demo, {"k": 1})
    assert _main(demo, "gate") == 0
    assert _main(demo, "named") == 0  # no report wanted either


def test_named_full_lists_what_detects_each_mutant(
    demo: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = demo / "named.json"
    assert _main(demo, "named", "--full", "--out", str(out)) == 0
    data = json.loads(out.read_text(encoding="utf-8"))
    assert [(n["id"], sorted(n["tests"])) for n in data["named"]] == [
        ("plus-is-minus", ["tests/test_calc.py::test_add"]),
        ("adult-at-19", ["tests/test_calc.py::test_adult_boundary"]),
    ]
    assert '"plus-is-minus"' in capsys.readouterr().out


def test_named_exits_1_when_a_mutant_survives(demo: Path) -> None:
    (demo / "mutation-gate.toml").write_text(
        NAMED_TOML.replace('mutated = "age > 18"', 'mutated = "age >= 18 "'), encoding="utf-8"
    )
    assert _main(demo, "named", "--full") == 1


# --- the outcome plugin -----------------------------------------------------------------------


def test_outcome_plugin_records_every_test(tmp_path: Path) -> None:
    _write(
        tmp_path / "test_sample.py",
        "import pytest\n\n"
        "@pytest.fixture\ndef broken():\n    yield\n    raise RuntimeError('teardown')\n\n"
        "def test_ok():\n    pass\n\n"
        "def test_bad():\n    assert False\n\n"
        "def test_teardown(broken):\n    pass\n\n"
        "@pytest.mark.skip(reason='demo')\ndef test_skipped():\n    pass\n",
    )
    out = tmp_path / "outcomes.json"
    argv = [sys.executable, "-m", "pytest", "-p", "payments.tools.mutation_outcomes", "-q"]
    argv += ["-p", "no:cacheprovider", "test_sample.py"]
    # Only pytest and the plugin itself: the sample needs no other plugin, and starts faster.
    env = {**os.environ, OUTCOMES_ENV: str(out), "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"}
    env.pop("PYTEST_ADDOPTS", None)
    done = subprocess.run(argv, cwd=tmp_path, env=env, capture_output=True, check=False)
    assert done.returncode == 1, done.stdout
    assert json.loads(out.read_text(encoding="utf-8")) == {
        "test_sample.py::test_bad": "failed",
        "test_sample.py::test_ok": "passed",
        "test_sample.py::test_skipped": "skipped",
        "test_sample.py::test_teardown": "failed",
    }
    env.pop(OUTCOMES_ENV)
    out.unlink()
    subprocess.run(argv, cwd=tmp_path, env=env, capture_output=True, check=False)
    assert not out.exists()
