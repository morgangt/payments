from __future__ import annotations

import json
import os
import runpy
import subprocess
import sys
import tomllib
from fractions import Fraction
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.tools.coverage_gate import (
    CRITICAL,
    MODULE,
    MODULE_MIN_STATEMENTS,
    PACKAGE,
    Counts,
    GateConfig,
    GateError,
    GateResult,
    default_exclusions,
    evaluate,
    hidden_lines,
    load_config,
    load_coverage,
    main,
    meets,
    parse_config,
    parse_coverage,
    render_table,
    to_json,
)

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[2]
MONEY = "src/payments/domain/money.py"
SIGNING = "src/payments/adapters/signing.py"
PENDING = "src/payments/worker/publisher.py"
OTHER = "src/payments/api/routes.py"
APP = "src/payments/api/app.py"
CONFIG = GateConfig(
    package="src/payments",
    critical=(MONEY, SIGNING),
    pending_critical=(PENDING,),
    required_cases=("QA-03", "QA-04"),
)
CASES = {"QA-03": 2, "QA-04": 1}


def _full(statements: int = 50, branches: int = 20) -> Counts:
    return Counts(statements, statements, branches, branches)


def _touch(root: Path, *paths: str) -> None:
    for path in paths:
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text("", encoding="utf-8")


@pytest.fixture
def root(tmp_path: Path) -> Path:
    _touch(tmp_path, MONEY, SIGNING)
    return tmp_path


def _files(overrides: dict[str, Counts] | None = None) -> dict[str, Counts]:
    """Critical files at 100% plus a big package file, so the package total is 100%."""
    files = {MONEY: _full(), SIGNING: _full(), OTHER: _full(1000, 400)}
    files.update(overrides or {})
    return files


def _evaluate(
    root: Path,
    files: dict[str, Counts],
    tier: str = "P1",
    *,
    config: GateConfig = CONFIG,
    cases: dict[str, int] | None = None,
    strict: bool = False,
) -> GateResult:
    return evaluate(config, files, tier, root, CASES if cases is None else cases, strict=strict)


def _statuses(result: GateResult, scope: str, target: str) -> dict[str, str]:
    return {
        check.metric: check.status
        for check in result.checks
        if check.scope == scope and check.target == target
    }


# --- exact comparison ---------------------------------------------------------------------


@pytest.mark.case("QA-03")
@pytest.mark.parametrize(
    ("covered", "total", "threshold", "expected"),
    [
        (100, 100, Fraction(100), True),
        (99, 100, Fraction(100), False),
        (9999, 10000, Fraction(100), False),  # 99.99% prints as 100% when rounded
        (999_999_999, 10**9, Fraction(100), False),
        (98, 100, Fraction(98), True),
        (9799, 10000, Fraction(98), False),  # 97.99%
        (979_999, 10**6, Fraction(98), False),  # 97.9999%
        (49, 50, Fraction(98), True),
        (48, 50, Fraction(98), False),
        (19, 20, Fraction(95), True),
        (1899, 2000, Fraction(95), False),
        (9, 10, Fraction(90), True),
        (8999, 10000, Fraction(90), False),
        (17, 20, Fraction(85), True),
        (8499, 10000, Fraction(85), False),
        (197, 200, Fraction(985, 10), True),  # a threshold with a denominator
        (196, 200, Fraction(985, 10), False),
        (1, 3, Fraction(100, 3), True),  # 33.333...% exactly
        (0, 1, Fraction(0), True),
        (0, 1, Fraction(1, 10**12), False),
    ],
)
def test_meets_compares_without_rounding(
    covered: int, total: int, threshold: Fraction, expected: bool
) -> None:
    assert meets(covered, total, threshold) is expected


@pytest.mark.case("QA-03")
def test_meets_does_not_suffer_from_float_precision() -> None:
    total = 10**18
    covered = total - 1
    assert covered / total * 100 >= 100  # the float comparison is fooled
    assert meets(covered, total, Fraction(100)) is False
    assert meets(total, total, Fraction(100)) is True


@pytest.mark.case("QA-03")
@pytest.mark.parametrize("threshold", [Fraction(0), Fraction(85), Fraction(100)])
def test_meets_zero_denominator_is_not_applicable(threshold: Fraction) -> None:
    assert meets(0, 0, threshold) is None


@pytest.mark.case("QA-03")
@given(
    st.integers(min_value=1, max_value=10**30).flatmap(
        lambda total: st.tuples(st.integers(min_value=0, max_value=total), st.just(total))
    ),
    st.fractions(min_value=0, max_value=100),
)
def test_meets_matches_exact_rational(sample: tuple[int, int], threshold: Fraction) -> None:
    covered, total = sample
    assert meets(covered, total, threshold) is (Fraction(covered, total) * 100 >= threshold)


def test_thresholds_follow_the_test_plan() -> None:
    assert (CRITICAL.lines, CRITICAL.branches) == (Fraction(100), Fraction(100))
    assert (PACKAGE.lines, PACKAGE.branches) == (Fraction(98), Fraction(95))
    assert (MODULE.lines, MODULE.branches) == (Fraction(90), Fraction(85))
    assert MODULE_MIN_STATEMENTS == 20


# --- configuration ------------------------------------------------------------------------


def test_repository_config_is_valid_and_critical_files_exist() -> None:
    config = load_config(REPO_ROOT / "coverage-gate.toml")
    assert config.package == "src/payments"
    assert len(config.critical) >= 8
    for path in config.critical:
        assert (REPO_ROOT / path).is_file(), path
    matrix = json.loads((REPO_ROOT / "tests" / "matrix.json").read_text(encoding="utf-8"))
    known = {row["id"] for row in matrix["cases"]}
    assert set(config.required_cases) <= known
    assert {"QA-03", "QA-04"} <= set(config.required_cases)


def test_parse_config_defaults() -> None:
    config = parse_config({"package": "src/payments", "critical": [MONEY]})
    assert config == GateConfig("src/payments", (MONEY,), (), ())


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    ("data", "message"),
    [
        ({"package": "src/payments", "critical": [MONEY], "critcal": []}, "unknown keys critcal"),
        ({"critical": [MONEY]}, "'package'"),
        ({"package": 1, "critical": [MONEY]}, "'package'"),
        ({"package": "", "critical": [MONEY]}, "'package'"),
        ({"package": ".", "critical": [MONEY]}, "'package'"),
        ({"package": "/src/payments", "critical": [MONEY]}, "'package'"),
        ({"package": "src/../payments", "critical": [MONEY]}, "'package'"),
        ({"package": "src/payments/", "critical": [MONEY]}, "'package'"),
        ({"package": "src\\payments", "critical": [MONEY]}, "'package'"),
        ({"package": "src/payments"}, "at least one module"),
        ({"package": "src/payments", "critical": []}, "at least one module"),
        ({"package": "src/payments", "critical": MONEY}, "list of non-empty strings"),
        ({"package": "src/payments", "critical": [MONEY, 1]}, "list of non-empty strings"),
        ({"package": "src/payments", "critical": [""]}, "list of non-empty strings"),
        ({"package": "src/payments", "critical": [MONEY, MONEY]}, "duplicates"),
        ({"package": "src/payments", "critical": ["/" + MONEY]}, "not a .py path"),
        ({"package": "src/payments", "critical": ["src/payments/../x.py"]}, "not a .py path"),
        ({"package": "src/payments", "critical": ["src/payments//money.py"]}, "not a .py"),
        ({"package": "src/payments", "critical": ["src/payments\\money.py"]}, "not a .py path"),
        ({"package": "src/payments", "critical": ["src/payments/domain"]}, "not a .py path"),
        ({"package": "src/payments", "critical": ["tools/smoke.py"]}, "not a .py path"),
        ({"package": "src/payments", "critical": ["src/paymentsx/a.py"]}, "not a .py path"),
        (
            {"package": "src/payments", "critical": [MONEY], "pending_critical": ["x.py"]},
            "pending_critical",
        ),
        (
            {"package": "src/payments", "critical": [MONEY], "pending_critical": [MONEY]},
            "both critical and pending",
        ),
        (
            {"package": "src/payments", "critical": [MONEY], "required_cases": "QA-03"},
            "'required_cases'",
        ),
        (
            {"package": "src/payments", "critical": [MONEY], "required_cases": ["QA-03", ""]},
            "'required_cases'",
        ),
    ],
)
def test_parse_config_rejects_invalid(data: dict[str, Any], message: str) -> None:
    with pytest.raises(GateError, match=message):
        parse_config(data)


def test_load_config_reads_toml(tmp_path: Path) -> None:
    path = tmp_path / "gate.toml"
    path.write_text(
        'package = "src/payments"\ncritical = ["src/payments/domain/money.py"]\n'
        'pending_critical = ["src/payments/worker/publisher.py"]\nrequired_cases = ["QA-03"]\n',
        encoding="utf-8",
    )
    assert load_config(path) == GateConfig("src/payments", (MONEY,), (PENDING,), ("QA-03",))


@pytest.mark.case("QA-04")
@pytest.mark.parametrize("content", [None, "package = ", "package = 'a'\npackage = 'b'\n"])
def test_load_config_rejects_unreadable(tmp_path: Path, content: str | None) -> None:
    path = tmp_path / "gate.toml"
    if content is not None:
        path.write_text(content, encoding="utf-8")
    with pytest.raises(GateError, match="cannot read config"):
        load_config(path)


# --- coverage.json parsing ----------------------------------------------------------------


def _summary(counts: Counts) -> dict[str, Any]:
    return {
        "covered_lines": counts.covered_lines,
        "num_statements": counts.num_statements,
        "percent_covered": 99.99,
        "missing_lines": counts.num_statements - counts.covered_lines,
        "excluded_lines": 0,
        "num_branches": counts.num_branches,
        "num_partial_branches": 0,
        "covered_branches": counts.covered_branches,
        "missing_branches": counts.num_branches - counts.covered_branches,
    }


def _report(files: dict[str, Counts], *, branch: bool = True) -> dict[str, Any]:
    return {
        "meta": {"format": 3, "version": "7.18.0", "branch_coverage": branch},
        "files": {name: {"summary": _summary(counts)} for name, counts in files.items()},
        "totals": {},
    }


def test_parse_coverage_reads_counters(tmp_path: Path) -> None:
    counts = Counts(10, 9, 4, 3)
    assert parse_coverage(_report({MONEY: counts}), tmp_path) == {MONEY: counts}


def test_parse_coverage_normalizes_paths(tmp_path: Path) -> None:
    report = _report(
        {
            str(tmp_path.resolve() / MONEY): _full(),
            "./" + SIGNING: _full(),
            "/elsewhere/src/payments/x.py": _full(),
        }
    )
    assert sorted(parse_coverage(report, tmp_path)) == sorted(
        [MONEY, SIGNING, "/elsewhere/src/payments/x.py"]
    )


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    ("data", "message"),
    [
        ([], "with 'files'"),
        ({"meta": {"branch_coverage": True}}, "with 'files'"),
        ({"meta": {"branch_coverage": True}, "files": []}, "with 'files'"),
        ({"files": {}}, "branch data is missing"),
        ({"meta": [], "files": {}}, "branch data is missing"),
        ({"meta": {}, "files": {}}, "branch data is missing"),
        ({"meta": {"branch_coverage": False}, "files": {}}, "branch data is missing"),
        ({"meta": {"branch_coverage": 1}, "files": {}}, "branch data is missing"),
        ({"meta": {"branch_coverage": True}, "files": {}}, "report is empty"),
        ({"meta": {"branch_coverage": True}, "files": {MONEY: []}}, "no summary"),
        ({"meta": {"branch_coverage": True}, "files": {MONEY: {}}}, "no summary"),
        ({"meta": {"branch_coverage": True}, "files": {MONEY: {"summary": 1}}}, "no summary"),
    ],
)
def test_parse_coverage_rejects_incomplete_report(data: object, message: str) -> None:
    with pytest.raises(GateError, match=message):
        parse_coverage(data, Path())


@pytest.mark.case("QA-04")
def test_report_without_branches_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(GateError, match="branch data is missing"):
        parse_coverage(_report({MONEY: _full()}, branch=False), tmp_path)


@pytest.mark.case("QA-04")
@pytest.mark.parametrize("key", ["num_branches", "covered_branches"])
def test_file_without_branch_counters_is_rejected(tmp_path: Path, key: str) -> None:
    report = _report({MONEY: _full()})
    del report["files"][MONEY]["summary"][key]
    with pytest.raises(GateError, match="no branch data"):
        parse_coverage(report, tmp_path)


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    "key",
    ["num_statements", "covered_lines", "num_branches", "covered_branches", "excluded_lines"],
)
@pytest.mark.parametrize("value", [None, -1, 1.0, "1", True])
def test_invalid_counters_are_rejected(tmp_path: Path, key: str, value: object) -> None:
    report = _report({MONEY: _full()})
    if value is None:
        report["files"][MONEY]["summary"].pop(key)
    else:
        report["files"][MONEY]["summary"][key] = value
    with pytest.raises(GateError, match=r"no branch data|invalid"):
        parse_coverage(report, tmp_path)


@pytest.mark.case("QA-04")
@pytest.mark.parametrize("counts", [Counts(10, 11, 4, 4), Counts(10, 10, 4, 5)])
def test_covered_above_total_is_rejected(tmp_path: Path, counts: Counts) -> None:
    with pytest.raises(GateError, match="covers more than it has"):
        parse_coverage(_report({MONEY: counts}), tmp_path)


@pytest.mark.case("QA-04")
def test_same_file_twice_is_rejected(tmp_path: Path) -> None:
    report = _report({MONEY: _full(), "./" + MONEY: _full()})
    with pytest.raises(GateError, match="appears twice"):
        parse_coverage(report, tmp_path)


@pytest.mark.parametrize("payload", [b"{", b"\xff", b"[1, 2"])
def test_load_coverage_rejects_broken_json(tmp_path: Path, payload: bytes) -> None:
    path = tmp_path / "coverage.json"
    path.write_bytes(payload)
    with pytest.raises(GateError, match="cannot read JSON"):
        load_coverage(path, tmp_path)


def test_load_coverage_requires_file(tmp_path: Path) -> None:
    with pytest.raises(GateError, match="cannot read JSON"):
        load_coverage(tmp_path / "coverage.json", tmp_path)


# --- critical set (P0) --------------------------------------------------------------------


@pytest.mark.case("QA-03")
@pytest.mark.parametrize("tier", ["P0", "P1", "P2"])
def test_complete_coverage_passes(root: Path, tier: str) -> None:
    result = _evaluate(root, _files(), tier)
    assert result.passed, result.problems
    assert result.problems == []
    assert result.pending == [PENDING]
    assert result.required_cases == CASES
    assert _statuses(result, "critical", MONEY) == {"lines": "pass", "branches": "pass"}


@pytest.mark.case("QA-03")
@pytest.mark.parametrize(
    ("counts", "failed"),
    [
        (Counts(50, 49, 20, 20), {"lines": "fail", "branches": "pass"}),
        (Counts(50, 50, 20, 19), {"lines": "pass", "branches": "fail"}),
        (Counts(10000, 9999, 20, 20), {"lines": "fail", "branches": "pass"}),
        (Counts(50, 50, 10000, 9999), {"lines": "pass", "branches": "fail"}),
    ],
)
@pytest.mark.parametrize("tier", ["P0", "P1"])
def test_one_uncovered_element_in_critical_module_fails(
    root: Path, counts: Counts, failed: dict[str, str], tier: str
) -> None:
    result = _evaluate(root, _files({MONEY: counts}), tier)
    assert _statuses(result, "critical", MONEY) == failed
    assert not result.passed


@pytest.mark.case("QA-03")
def test_critical_module_without_branches_is_not_applicable(root: Path) -> None:
    result = _evaluate(root, _files({MONEY: Counts(12, 12, 0, 0)}), "P0")
    assert _statuses(result, "critical", MONEY) == {"lines": "pass", "branches": "n/a"}
    assert result.passed


@pytest.mark.case("QA-04")
def test_critical_module_without_statements_is_a_problem(root: Path) -> None:
    result = _evaluate(root, _files({MONEY: Counts(0, 0, 0, 0)}), "P0")
    assert result.problems == [f"critical module has no statements: {MONEY}"]
    assert not result.passed


@pytest.mark.case("QA-04")
def test_missing_critical_file_fails(tmp_path: Path) -> None:
    _touch(tmp_path, SIGNING)
    result = _evaluate(tmp_path, _files(), "P0")
    assert result.problems == [f"critical module is missing: {MONEY}"]
    assert not result.passed


@pytest.mark.case("QA-04")
def test_critical_file_absent_from_report_fails(root: Path) -> None:
    files = _files()
    del files[SIGNING]
    result = _evaluate(root, files, "P0")
    assert result.problems == [f"critical module is not in the coverage report: {SIGNING}"]
    assert not result.passed


@pytest.mark.case("QA-04")
def test_pending_module_only_fails_in_strict_mode(root: Path) -> None:
    assert _evaluate(root, _files(), "P0").passed
    strict = _evaluate(root, _files(), "P0", strict=True)
    assert strict.pending == [PENDING]
    assert strict.problems == [f"pending critical module is not implemented: {PENDING}"]
    assert not strict.passed


@pytest.mark.case("QA-03")
@pytest.mark.parametrize("strict", [False, True])
def test_implemented_pending_module_is_held_to_critical_thresholds(
    root: Path, strict: bool
) -> None:
    _touch(root, PENDING)
    files = _files({PENDING: _full(30, 10)})
    result = _evaluate(root, files, "P0", strict=strict)
    assert result.pending == []
    assert result.passed
    assert _statuses(result, "critical", PENDING) == {"lines": "pass", "branches": "pass"}

    almost = _evaluate(root, _files({PENDING: Counts(30, 29, 10, 10)}))
    assert _statuses(almost, "critical", PENDING) == {"lines": "fail", "branches": "pass"}
    assert _statuses(almost, "module", PENDING) == {}
    assert not almost.passed

    del files[PENDING]
    unmeasured = _evaluate(root, files, "P0")
    assert unmeasured.problems == [f"critical module is not in the coverage report: {PENDING}"]


@pytest.mark.case("QA-04")
def test_report_without_package_files_fails(root: Path) -> None:
    result = _evaluate(root, {"tests/unit/test_money.py": _full()}, "P1")
    assert result.problems[0] == "no measured files under src/payments"
    assert all(check.scope != "package" for check in result.checks)
    assert not result.passed


def test_files_outside_package_are_ignored(root: Path) -> None:
    files = _files({"tests/unit/test_x.py": Counts(100, 0, 50, 0)})
    files["/usr/lib/python3.14/json/__init__.py"] = Counts(100, 0, 50, 0)
    result = _evaluate(root, files, "P1")
    assert result.passed
    assert {check.target for check in result.checks} == {MONEY, SIGNING, OTHER, "src/payments"}


@pytest.mark.case("QA-04")
@pytest.mark.parametrize("tier", ["P0", "P1"])
def test_unimported_module_is_not_silently_skipped(root: Path, tier: str) -> None:
    _touch(root, OTHER, "src/payments/worker/orphan.py", "src/payments/__init__.py")
    files = _files({"src/payments/__init__.py": Counts(0, 0, 0, 0)})
    result = _evaluate(root, files, tier)
    assert result.problems == ["not measured: src/payments/worker/orphan.py"]
    assert not result.passed


@pytest.mark.case("QA-04")
def test_unmeasured_critical_module_is_reported_once(root: Path) -> None:
    files = _files()
    del files[MONEY]
    result = _evaluate(root, files, "P0")
    assert result.problems == [f"critical module is not in the coverage report: {MONEY}"]


@pytest.mark.case("QA-04")
def test_excluded_lines_in_critical_module_fail(root: Path) -> None:
    result = _evaluate(root, _files({MONEY: Counts(50, 50, 20, 20, 1)}), "P0")
    assert result.problems == [f"critical module has excluded lines: {MONEY}"]
    assert _statuses(result, "critical", MONEY) == {"lines": "pass", "branches": "pass"}
    assert not result.passed


def test_excluded_lines_elsewhere_are_allowed(root: Path) -> None:
    assert _evaluate(root, _files({APP: Counts(30, 30, 4, 4, 3)}), "P1").passed


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    "line",
    [
        "x = 1  # pragma: " + "no cover",
        "if x:  #pragma:" + "no branch",
        "x = 1  # PRAGMA " + "NO COVER",
        "x = 1  # pragma " + "nocover",
    ],
)
def test_coverage_pragma_in_critical_module_fails(root: Path, line: str) -> None:
    (root / SIGNING).write_text(f"x = 0\n{line}\n", encoding="utf-8")
    result = _evaluate(root, _files(), "P0")
    assert result.problems == [f"critical module uses a coverage pragma: {SIGNING}"]
    assert not result.passed


def test_pragma_like_text_without_comment_is_fine(root: Path) -> None:
    (root / SIGNING).write_text('NOTE = "pragma: no cover"\n', encoding="utf-8")
    assert _evaluate(root, _files(), "P0").passed


STUBS = """from __future__ import annotations

import typing
from typing import TYPE_CHECKING, Protocol, overload

if TYPE_CHECKING:
    from collections.abc import Iterator

    ALIAS = int
else:
    ALIAS = str
VALUE = 1
if typing.TYPE_CHECKING:  # comment
    import os


class Port(Protocol):
    def one(self) -> int: ...

    def two(
        self,
        value: int,
    ) -> int: ...

    async def four(self) -> None: ...


class Empty(Protocol):
    ...


@overload
def pick(value: int) -> int: ...
@overload
def pick(value: str) -> str: ...
def pick(value: int | str) -> int | str:
    def inner() -> None: ...

    return value


class Documented(Protocol):
    async def one(self) -> int:
        '''Return one.'''
        ...
"""
# 1-based numbers of the lines above.
STUB_TYPE_CHECKING = {6, 7, 8, 9, 13, 14}
STUB_ELSE = {10, 11}
STUB_BODIES = {18, 20, 21, 22, 23, 25, 28, 29, 32, 33, 34, 35, 37, 43, 44, 45}
STUB_CODE = {1, 3, 4, 12, 17, 36, 39, 42}


def test_default_exclusions_accept_type_checking_and_stubs() -> None:
    allowed = default_exclusions(STUBS)
    assert allowed >= STUB_TYPE_CHECKING | STUB_BODIES
    assert not allowed & (STUB_ELSE | STUB_CODE)
    assert {2, 5, 15, 16} <= allowed  # blank lines


@pytest.mark.parametrize(
    "source",
    [
        "import x\nif x:\n    pass\nelif TYPE_CHECKING:\n    y = 1\n",  # coverage: `^\s*if`
        "if TYPE_CHECKING or x:\n    y = 1\n",
        "if other.TYPE_CHECKING:\n    y = 1\n",
        "if typing.typing.TYPE_CHECKING:\n    y = 1\n",
        "def f():\n    '''Doc.'''\n    return ...\n",
        "def f():\n    '''Doc.'''\n    x = 1\n    ...\n",  # not the sole body
        "def f():\n    ...\n    '''Doc.'''\n",
        "def f():\n    '''Doc.'''\n    ...\n    ...\n",
        "def f(x):\n    x = 1\n    ...\n",
        "if TYPE_CHECKING:\n    y = 1\n",  # TYPE_CHECKING never imported from typing
    ],
)
def test_default_exclusions_reject_lookalikes(source: str) -> None:
    lines = source.splitlines()
    blank = {n for n, text in enumerate(lines, 1) if not text.strip()} | {len(lines) + 1}
    docstring = {2} if lines[1].strip() == "'''Doc.'''" else set()  # harmless on its own
    assert default_exclusions(source) == frozenset(blank | docstring)


TC = "from typing import TYPE_CHECKING\n"


@pytest.mark.parametrize(
    "binding",
    [
        "TYPE_CHECKING = True",
        "from flags import FLAG as TYPE_CHECKING",
        "from typing import TYPE_CHECKING as TC, Final as TYPE_CHECKING",
        "import flags as TYPE_CHECKING",
        "from flags import *",
        "for TYPE_CHECKING in [True]:\n    pass",
        "with open('x') as TYPE_CHECKING:\n    pass",
        "(TYPE_CHECKING := True)",
        "def f(TYPE_CHECKING=True):\n    pass",
        "def f():\n    global TYPE_CHECKING",
        "def TYPE_CHECKING():\n    pass",
        "class TYPE_CHECKING:\n    pass",
        "try:\n    pass\nexcept ValueError as TYPE_CHECKING:\n    pass",
        "del TYPE_CHECKING",
        "lambda TYPE_CHECKING: 1",
        "type TYPE_CHECKING = int",
        "def f[TYPE_CHECKING](): pass",
        "match 1:\n    case TYPE_CHECKING:\n        pass",
        "match 1:\n    case [*TYPE_CHECKING]:\n        pass",
        "match 1:\n    case {**TYPE_CHECKING}:\n        pass",
    ],
)
def test_rebound_type_checking_is_ordinary_code(binding: str) -> None:
    source = f"{TC}{binding}\nVALUE = 0\nif TYPE_CHECKING:\n    x = 1\n"
    line = source.splitlines().index("if TYPE_CHECKING:") + 1
    assert not default_exclusions(source) & {line, line + 1}


def test_genuine_type_checking_import_is_accepted() -> None:
    assert {3, 4} <= default_exclusions(f"{TC}VALUE = 0\nif TYPE_CHECKING:\n    x = 1\n")


@pytest.mark.parametrize(
    "binding",
    [
        "import flags as typing",
        "import typing as t",
        "typing = None",
        "import typing\ntyping.TYPE_CHECKING = True",
        "import typing\nfrom flags import *",
        "import typing\nfrom flags import typing",
        "import typing\nimport flags as typing",
    ],
)
def test_rebound_typing_is_ordinary_code(binding: str) -> None:
    source = f"{binding}\nVALUE = 0\nif typing.TYPE_CHECKING:\n    x = 1\n"
    line = source.splitlines().index("if typing.TYPE_CHECKING:") + 1
    assert not default_exclusions(source) & {line, line + 1}


def _both_flags(extra: str) -> tuple[str, set[int]]:
    source = (
        f"import sys\nimport typing\nfrom typing import TYPE_CHECKING\n{extra}\n"
        "VALUE = 0\nif TYPE_CHECKING:\n    x = 1\nVALUE = 1\nif typing.TYPE_CHECKING:\n    y = 1\n"
    )
    lines = source.splitlines()
    first = lines.index("if TYPE_CHECKING:") + 1
    second = lines.index("if typing.TYPE_CHECKING:") + 1
    return source, {first, first + 1, second, second + 1}


@pytest.mark.parametrize(
    "patch",
    [
        "typing.TYPE_CHECKING = True",
        "del typing.TYPE_CHECKING",
        "import other\nother.TYPE_CHECKING = True",
        "sys.modules['typing'] = object()",
        "del sys.modules['typing']",
        "setattr(typing, 'TYPE_CHECKING', True)",
        "delattr(sys.modules[__name__], 'TYPE_CHECKING')",
        "globals()['TYPE_CHECKING'] = True",
        "vars().update(TYPE_CHECKING=True)",
        "globals().update({'TYPE_CHECKING': True})",
        "import builtins\nbuiltins.__dict__['TYPE_CHECKING'] = 1",
        # A computed name, a namespace handed out, a substitute module by any means.
        "setattr(typing, 'TYPE_' + 'CHECKING', True)",
        "NAME = 'TYPE_CHECKING'\ndelattr(typing, NAME)",
        "globals().update([('TYPE_' + 'CHECKING', True)])",
        "namespace = vars()",
        "locals().update(flags)",
        "sys.modules.update(typing=object())",
        "sys.modules.setdefault('typing', object())",
        "sys.modules.__setitem__('typing', object())",
        "sys.modules |= {'typing': object()}",
        "sys.modules = {}",
        "del sys.modules",
    ],
)
def test_patching_the_flag_distrusts_both_spellings(patch: str) -> None:
    source, blocks = _both_flags(patch)
    assert not default_exclusions(source) & blocks


@pytest.mark.parametrize(
    "harmless",
    [
        "print('TYPE_CHECKING')",
        "CONFIG = {'name': 1, **{}}",
        "CONFIG = {}\nCONFIG['other'] = 1",
        "setattr(sys, 'flag', True)",
        "setattr(sys)",
        "print(end='')",
        "(lambda: 0)()",
        "sys.flags_seen = True",
        "print(sys.modules['typing'])",
        "print(sys.modules.get('typing'))",
        "print(sorted(sys.modules))",
    ],
)
def test_harmless_code_keeps_both_flags(harmless: str) -> None:
    source, blocks = _both_flags(harmless)
    assert blocks <= default_exclusions(source)


def test_genuine_flags_together() -> None:
    source = (
        "import typing\nfrom typing import TYPE_CHECKING as TYPE_CHECKING\n"
        "if TYPE_CHECKING:\n    x = 1\nVALUE = 0\nif typing.TYPE_CHECKING:\n    y = 1\n"
    )
    assert {3, 4, 6, 7} <= default_exclusions(source)


# A line of only ``...`` in a docstring makes coverage exclude the whole string.
DOCSTRINGS = '''\
"""Module doc.

    ...
"""


def f(x):
    """Example.

    ...
    """
    if x:
        return 1
    return 2


class C:
    """Doc
    ...
    """

    value = 1
'''


def test_default_exclusions_accept_docstrings() -> None:
    allowed = default_exclusions(DOCSTRINGS)
    assert {1, 2, 3, 4, 8, 9, 10, 11, 18, 19, 20} <= allowed
    assert not allowed & {7, 12, 13, 14, 17, 22}


@pytest.mark.parametrize(
    "source",
    [
        "def f(x):\n    x = 1\n    '''\n    ...\n    '''\n",  # a string, not the docstring
        "def f(x):\n    if x:\n        '''\n        ...\n        '''\n    return x\n",
        "VALUE = 1\n'''\n...\n'''\n",
    ],
)
def test_default_exclusions_reject_strings_that_are_not_docstrings(source: str) -> None:
    lines = source.splitlines()
    blank = {n for n, text in enumerate(lines, 1) if not text.strip()} | {len(lines) + 1}
    assert default_exclusions(source) == frozenset(blank)


def test_default_exclusions_of_an_empty_module() -> None:
    assert default_exclusions("") == frozenset({1})


def test_default_exclusions_need_valid_source() -> None:
    with pytest.raises(SyntaxError):
        default_exclusions("def broken(:\n")


@pytest.mark.case("QA-04")
def test_type_checking_and_stub_exclusions_in_critical_module_pass(root: Path) -> None:
    (root / MONEY).write_text(STUBS, encoding="utf-8")
    excluded = tuple(sorted(STUB_TYPE_CHECKING | STUB_BODIES | {5}))
    counts = Counts(50, 50, 20, 20, len(excluded), excluded)
    assert _evaluate(root, _files({MONEY: counts}), "P0").passed


@pytest.mark.case("QA-04")
def test_custom_exclusion_in_critical_module_fails_with_lines(root: Path) -> None:
    (root / MONEY).write_text(STUBS, encoding="utf-8")
    excluded = (6, 7, 10, 11, 39)
    result = _evaluate(root, _files({MONEY: Counts(50, 50, 20, 20, 5, excluded)}), "P0")
    assert result.problems == [f"critical module has excluded lines: {MONEY} (lines 10, 11, 39)"]
    assert not result.passed


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    ("source", "excluded"),
    [
        (STUBS, (6, 7)),  # the count says 3, the report lists 2
        ("def broken(:\n", (1,)),  # cannot tell what is excluded
    ],
)
def test_unverifiable_exclusions_in_critical_module_fail(
    root: Path, source: str, excluded: tuple[int, ...]
) -> None:
    (root / MONEY).write_text(source, encoding="utf-8")
    counts = Counts(50, 50, 20, 20, len(excluded) + (source == STUBS), excluded)
    result = _evaluate(root, _files({MONEY: counts}), "P0")
    assert result.problems == [f"critical module has excluded lines: {MONEY}"]


def test_hidden_lines() -> None:
    assert hidden_lines(STUBS, Counts(1, 1, 0, 0, 2, (6, 10))) == [10]
    assert hidden_lines(STUBS, Counts(1, 1, 0, 0, 0)) == []
    assert hidden_lines(STUBS, Counts(1, 1, 0, 0, 1)) is None
    assert hidden_lines("(", Counts(1, 1, 0, 0, 1, (1,))) is None


def test_parse_coverage_reads_excluded_line_numbers(tmp_path: Path) -> None:
    report = _report({MONEY: _full()})
    report["files"][MONEY]["summary"]["excluded_lines"] = 2
    report["files"][MONEY]["excluded_lines"] = [9, 3, 9]
    assert parse_coverage(report, tmp_path)[MONEY].excluded == (3, 9)


@pytest.mark.case("QA-04")
@pytest.mark.parametrize("value", ["1", [0], [-1], [True], ["3"], [1.0], {"1": 1}])
def test_parse_coverage_rejects_bad_excluded_lines(tmp_path: Path, value: object) -> None:
    report = _report({MONEY: _full()})
    report["files"][MONEY]["excluded_lines"] = value
    with pytest.raises(GateError, match="invalid excluded_lines list"):
        parse_coverage(report, tmp_path)


def _real_coverage(
    root: Path, source: str, call: str = "", report_section: str = ""
) -> dict[str, Counts]:
    """Measure ``source`` as ``root/src/payments/domain/money.py`` with coverage.py itself."""
    (root / "pyproject.toml").write_text(
        '[tool.coverage.run]\nsource = ["src/payments"]\nbranch = true\nrelative_files = true\n'
        + report_section,
        encoding="utf-8",
    )
    (root / MONEY).write_text(source, encoding="utf-8")
    (root / "src/payments/__init__.py").write_text("", encoding="utf-8")
    (root / "src/payments/domain/__init__.py").write_text("", encoding="utf-8")
    (root / "src/payments/adapters/__init__.py").write_text("", encoding="utf-8")
    (root / "driver.py").write_text(
        "import sys\nsys.path.insert(0, 'src')\n"
        "import payments.adapters.signing\n"
        f"from payments.domain.money import *\n{call}\n",
        encoding="utf-8",
    )
    env = {k: v for k, v in os.environ.items() if not k.startswith("COVERAGE_")}
    for argv in (
        [sys.executable, "-m", "coverage", "run", "driver.py"],
        [sys.executable, "-m", "coverage", "json", "-q", "-o", "coverage.json"],
    ):
        done = subprocess.run(
            argv, cwd=root, env=env, capture_output=True, text=True, timeout=60, check=False
        )
        assert done.returncode == 0, done.stderr
    return load_coverage(root / "coverage.json", root)


@pytest.mark.case("QA-04")
def test_real_report_with_default_exclusions_passes(root: Path) -> None:
    files = _real_coverage(root, STUBS, "pick(1)")
    excluded = set(files[MONEY].excluded)
    assert len(excluded) == files[MONEY].excluded_lines
    assert {6, 7, 9, 13, 14, 18, 23, 25, 29, 33, 35, 37, 45} <= excluded
    assert not excluded & (STUB_ELSE | STUB_CODE)
    assert excluded <= default_exclusions(STUBS)
    result = evaluate(GateConfig("src/payments", (MONEY,)), files, "P0", root, None)
    assert result.problems == []
    assert _statuses(result, "critical", MONEY) == {"lines": "pass", "branches": "n/a"}
    assert result.passed


@pytest.mark.case("QA-04")
def test_real_report_with_custom_exclusion_fails(root: Path) -> None:
    files = _real_coverage(
        root, STUBS, "pick(1)", '[tool.coverage.report]\nexclude_also = ["return value"]\n'
    )
    result = evaluate(GateConfig("src/payments", (MONEY,)), files, "P0", root, None)
    assert result.problems == [f"critical module has excluded lines: {MONEY} (lines 39)"]


@pytest.mark.case("QA-04")
def test_real_report_with_an_ellipsis_line_in_docstrings_passes(root: Path) -> None:
    files = _real_coverage(root, DOCSTRINGS, "f(1)\nf(0)")
    assert files[MONEY].excluded == (1, 8, 18)
    result = evaluate(GateConfig("src/payments", (MONEY,)), files, "P0", root, None)
    assert result.problems == []
    assert result.passed


# Default exclusions that would delete a branch of the statement before them, or hide code that
# runs: coverage reports 100% lines and branches although one path never ran.
# ``id: (source, call, hidden lines)``.
BRANCH_HIDING = {
    "ellipsis-as-if-body": (
        "def f(x):\n    if x < 0:\n        ...\n    else:\n        x += 1\n    return x\n",
        "f(1)",
        [3],
    ),
    "ellipsis-as-loop-body": (
        "def f(n):\n    for _ in range(n):\n        ...\n    return n\n",
        "f(0)",
        [3],
    ),
    "type-checking-in-function-after-if": (
        f"{TC}\n\ndef f(amount):\n    if amount < 0:\n        amount = 0\n"
        "    if TYPE_CHECKING:\n        reveal_type(amount)\n    return amount\n",
        "f(-1)",
        [7, 8],
    ),
    "bare-ellipsis-after-if": (
        "def f(x):\n    if x:\n        x = 1\n    ...\n    return x\n",
        "f(2)",
        [4],
    ),
    "ellipsis-as-except-body": (
        "def f(x):\n    try:\n        return int(x)\n    except ValueError:\n        ...\n"
        "    return 0\n",
        "f('x')",
        [5],
    ),
    "module-type-checking-after-if": (
        f"{TC}FLAG = True\nif FLAG:\n    VALUE = 1\nif TYPE_CHECKING:\n    import os\n",
        "",
        [5, 6],
    ),
    "stub-after-loop": (
        "for _ in [1]:\n    VALUE = 1\ndef stub() -> None: ...\n",
        "",
        [3],
    ),
    "type-checking-rebound-to-truthy-value": (
        "from os import sep as TYPE_CHECKING\n\nif TYPE_CHECKING:\n    VALUE = 1\n",
        "",
        [3, 4],
    ),
    "type-checking-assigned": (
        "TYPE_CHECKING = True\nif TYPE_CHECKING:\n    VALUE = 1\n",
        "",
        [2, 3],
    ),
}


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    ("source", "call", "hidden"), list(BRANCH_HIDING.values()), ids=list(BRANCH_HIDING)
)
def test_exclusion_that_hides_a_branch_fails(
    root: Path, source: str, call: str, hidden: list[int]
) -> None:
    files = _real_coverage(root, source, call)
    counts = files[MONEY]
    # What coverage itself says: nothing is missing.
    assert counts.covered_lines == counts.num_statements
    assert counts.covered_branches == counts.num_branches
    result = evaluate(GateConfig("src/payments", (MONEY,)), files, "P0", root, None)
    listed = ", ".join(map(str, hidden))
    assert result.problems == [f"critical module has excluded lines: {MONEY} (lines {listed})"]


def test_counts_add_excluded_lines() -> None:
    assert Counts(1, 1, 2, 2, 3) + Counts(4, 3, 2, 1, 1) == Counts(5, 4, 4, 3, 4)


def test_parse_coverage_reads_excluded_lines(tmp_path: Path) -> None:
    report = _report({MONEY: _full()})
    report["files"][MONEY]["summary"]["excluded_lines"] = 2
    assert parse_coverage(report, tmp_path)[MONEY].excluded_lines == 2


# --- whole package and other modules (P1) -------------------------------------------------


def _package_files(lines: tuple[int, int], branches: tuple[int, int]) -> dict[str, Counts]:
    """Two 100% critical modules (50 statements / 20 branches each) and small leftovers."""
    files = _files()
    del files[OTHER]
    rest_statements = lines[1] - 100
    rest_branches = branches[1] - 40
    files["src/payments/settings.py"] = Counts(
        rest_statements, lines[0] - 100, rest_branches, branches[0] - 40
    )
    return files


@pytest.mark.case("QA-03")
@pytest.mark.parametrize(
    ("lines", "branches", "expected"),
    [
        ((9800, 10000), (9500, 10000), {"lines": "pass", "branches": "pass"}),
        ((9799, 10000), (9500, 10000), {"lines": "fail", "branches": "pass"}),
        ((9800, 10000), (9499, 10000), {"lines": "pass", "branches": "fail"}),
        ((979_999, 10**6), (9500, 10000), {"lines": "fail", "branches": "pass"}),
        ((9800, 10000), (949_999, 10**6), {"lines": "pass", "branches": "fail"}),
    ],
)
def test_package_thresholds_on_and_below_boundary(
    root: Path, lines: tuple[int, int], branches: tuple[int, int], expected: dict[str, str]
) -> None:
    files = _package_files(lines, branches)
    result = _evaluate(root, files, "P1")
    assert _statuses(result, "package", "src/payments") == expected
    assert result.passed is (expected == {"lines": "pass", "branches": "pass"})
    assert _statuses(_evaluate(root, files, "P0"), "package", "src/payments") == {}


@pytest.mark.case("QA-03")
def test_package_totals_are_summed_exactly(root: Path) -> None:
    # The package ratio comes from summed counters, not from per-file percentages.
    files = _files()
    del files[OTHER]
    files["src/payments/a.py"] = Counts(4950, 4900, 0, 0)
    files["src/payments/b.py"] = Counts(4950, 4799, 9960, 9960)
    result = _evaluate(root, files, "P1")
    package = next(c for c in result.checks if c.scope == "package" and c.metric == "lines")
    assert (package.covered, package.total, package.status) == (9799, 10000, "fail")


@pytest.mark.case("QA-03")
def test_package_without_branches_is_a_problem(root: Path) -> None:
    files = {MONEY: Counts(50, 50, 0, 0), SIGNING: Counts(50, 50, 0, 0)}
    result = _evaluate(root, files, "P1")
    assert result.problems == ["src/payments has no statements or no branches"]
    assert not result.passed


@pytest.mark.case("QA-03")
@pytest.mark.parametrize(
    ("counts", "expected"),
    [
        (Counts(20, 18, 20, 17), {"lines": "pass", "branches": "pass"}),
        (Counts(20, 17, 20, 17), {"lines": "fail", "branches": "pass"}),
        (Counts(20, 18, 20, 16), {"lines": "pass", "branches": "fail"}),
        (Counts(10000, 8999, 100, 85), {"lines": "fail", "branches": "pass"}),
        (Counts(100, 90, 10000, 8499), {"lines": "pass", "branches": "fail"}),
        (Counts(20, 18, 0, 0), {"lines": "pass", "branches": "n/a"}),
    ],
)
def test_module_thresholds_on_and_below_boundary(
    root: Path, counts: Counts, expected: dict[str, str]
) -> None:
    files = _files({APP: counts})
    result = _evaluate(root, files, "P1")
    assert _statuses(result, "module", "src/payments/api/app.py") == expected
    assert result.passed is ("fail" not in expected.values())


@pytest.mark.case("QA-03")
def test_modules_below_twenty_statements_are_not_checked_alone(root: Path) -> None:
    files = _files({APP: Counts(MODULE_MIN_STATEMENTS - 1, 0, 6, 0)})
    result = _evaluate(root, files, "P1")
    assert _statuses(result, "module", "src/payments/api/app.py") == {}
    package = [c for c in result.checks if c.scope == "package"]
    assert [c.covered for c in package] == [1100, 440]  # still counted in the total
    assert [c.total for c in package] == [1119, 446]


# --- required test groups -----------------------------------------------------------------


@pytest.mark.case("QA-04")
def test_required_case_without_tests_fails(root: Path) -> None:
    result = _evaluate(root, _files(), "P0", cases={"QA-03": 1, "QA-04": 0})
    assert result.problems == ["required case QA-04 has no passed tests"]
    assert result.required_cases == {"QA-03": 1, "QA-04": 0}
    assert not result.passed


@pytest.mark.case("QA-04")
def test_required_case_absent_from_report_fails(root: Path) -> None:
    result = _evaluate(root, _files(), "P0", cases={"QA-03": 3})
    assert result.problems == ["required case QA-04 is not in the cases report"]
    assert not result.passed


@pytest.mark.case("QA-04")
def test_missing_cases_report_fails_when_cases_are_required(root: Path) -> None:
    result = evaluate(CONFIG, _files(), "P0", root, None)
    assert result.problems == ["cases report is missing; required tests cannot be checked"]
    without_required = GateConfig("src/payments", (MONEY, SIGNING))
    assert evaluate(without_required, _files(), "P0", root, None).passed


# --- rendering ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("covered", "total", "text"),
    [
        (9999, 10000, "99.99%"),
        (99999, 100000, "99.99%"),
        (2, 3, "66.66%"),
        (1, 1, "100.00%"),
        (0, 7, "0.00%"),
        (0, 0, "-"),
    ],
)
def test_percent_is_rounded_down(root: Path, covered: int, total: int, text: str) -> None:
    files = _files({APP: Counts(20, 20, total, covered)})
    table = render_table(_evaluate(root, files, "P1"))
    rows = [line.split() for line in table.splitlines() if line.endswith(APP)]
    assert rows[0][:4] == ["module", "lines", "20/20", "100.00%"]
    assert rows[1][:4] == ["module", "branches", f"{covered}/{total}", text]


def test_render_table_lists_checks_problems_and_verdict(root: Path) -> None:
    result = _evaluate(root, _files({MONEY: Counts(50, 49, 0, 0)}), "P1")
    result.problems.append("example problem")
    lines = render_table(result).splitlines()
    assert lines[0].split() == [
        "scope",
        "metric",
        "covered/total",
        "percent",
        "required",
        "result",
        "target",
    ]
    assert lines[1].split() == ["critical", "lines", "49/50", "98.00%", ">=100%", "FAIL", MONEY]
    assert lines[2].split() == ["critical", "branches", "0/0", "-", ">=100%", "N/A", MONEY]
    assert f"pending critical module: {PENDING}" in lines
    assert "problem: example problem" in lines
    assert lines[-1] == "coverage gate P1: FAILED"
    assert render_table(_evaluate(root, _files(), "P0")).endswith("coverage gate P0: PASSED")


def test_to_json_is_machine_readable(root: Path) -> None:
    payload = to_json(_evaluate(root, _files(), "P1"))
    assert json.loads(json.dumps(payload)) == payload
    assert payload["tier"] == "P1"
    assert payload["passed"] is True
    assert payload["strict"] is False
    assert payload["pending_critical"] == [PENDING]
    assert payload["required_cases"] == CASES
    assert payload["checks"][0] == {
        "scope": "critical",
        "target": MONEY,
        "metric": "lines",
        "covered": 50,
        "total": 50,
        "threshold": "100",
        "status": "pass",
    }
    assert {check["scope"] for check in payload["checks"]} == {"critical", "package", "module"}


# --- CLI ----------------------------------------------------------------------------------


def _cli_inputs(root: Path, files: dict[str, Counts], cases: dict[str, int] | None) -> list[str]:
    config = root / "coverage-gate.toml"
    config.write_text(
        f'package = "src/payments"\ncritical = ["{MONEY}", "{SIGNING}"]\n'
        f'pending_critical = ["{PENDING}"]\nrequired_cases = ["QA-03", "QA-04"]\n',
        encoding="utf-8",
    )
    artifacts = root / "artifacts"
    artifacts.mkdir()
    coverage = artifacts / "coverage.json"
    coverage.write_text(
        json.dumps(_report({str(root.resolve() / name): counts for name, counts in files.items()})),
        encoding="utf-8",
    )
    cases_json = artifacts / "cases.json"
    if cases is not None:
        rows = [
            {
                "id": key,
                "tier": "P1",
                "tests": [{"nodeid": f"t::{i}", "outcome": "passed"} for i in range(n)],
                "status": "pass",
            }
            for key, n in cases.items()
        ]
        cases_json.write_text(json.dumps({"cases": rows}), encoding="utf-8")
    return [
        "--coverage-json",
        str(coverage),
        "--config",
        str(config),
        "--cases-json",
        str(cases_json),
        "--out",
        str(artifacts / "gate" / "coverage-gate.json"),
    ]


def _summary_file(root: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(
        (root / "artifacts" / "gate" / "coverage-gate.json").read_text(encoding="utf-8")
    )
    return data


@pytest.mark.case("QA-03")
def test_main_passes_and_writes_summary(root: Path, capsys: pytest.CaptureFixture[str]) -> None:
    args = _cli_inputs(root, _files(), CASES)
    assert main([*args, "--tier", "P1"]) == 0
    assert _summary_file(root)["passed"] is True
    assert "coverage gate P1: PASSED" in capsys.readouterr().out


@pytest.mark.case("QA-03")
def test_main_fails_on_a_single_threshold(root: Path) -> None:
    files = _files({APP: Counts(20, 17, 0, 0)})
    args = _cli_inputs(root, files, CASES)
    assert main([*args, "--tier", "P0"]) == 0
    assert main([*args, "--tier", "P1"]) == 1
    assert _summary_file(root)["passed"] is False


@pytest.mark.case("QA-04")
def test_main_strict_requires_pending_modules(root: Path) -> None:
    args = _cli_inputs(root, _files(), CASES)
    assert main([*args, "--tier", "P0", "--strict"]) == 1
    assert _summary_file(root)["problems"] == [
        f"pending critical module is not implemented: {PENDING}"
    ]


@pytest.mark.case("QA-04")
def test_main_requires_cases_report(root: Path) -> None:
    args = _cli_inputs(root, _files(), None)
    assert main([*args, "--tier", "P0"]) == 1
    assert _summary_file(root)["problems"] == [
        "cases report is missing; required tests cannot be checked"
    ]


@pytest.mark.case("QA-04")
def test_main_rejects_report_without_branches(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    args = _cli_inputs(root, _files(), CASES)
    coverage = Path(args[1])
    coverage.write_text(json.dumps(_report({MONEY: _full()}, branch=False)), encoding="utf-8")
    assert main([*args, "--tier", "P0"]) == 1
    assert "branch data is missing" in capsys.readouterr().err
    summary = _summary_file(root)
    assert summary["passed"] is False
    assert "branch data is missing" in summary["error"]


@pytest.mark.case("QA-04")
def test_main_rejects_malformed_cases_report(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    args = _cli_inputs(root, _files(), CASES)
    Path(args[5]).write_text('{"cases": [{"id": "QA-03"}]}', encoding="utf-8")
    assert main([*args, "--tier", "P0"]) == 1
    assert "'tests' list" in capsys.readouterr().err


def test_main_rejects_broken_config(root: Path, capsys: pytest.CaptureFixture[str]) -> None:
    args = _cli_inputs(root, _files(), CASES)
    Path(args[3]).write_text('package = "src/payments"\n', encoding="utf-8")
    assert main([*args, "--tier", "P0"]) == 1
    assert "at least one module" in capsys.readouterr().err


def test_main_requires_tier(root: Path) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(_cli_inputs(root, _files(), CASES))
    assert exit_info.value.code == 2


def test_module_entry_point(
    root: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    args = _cli_inputs(root, _files(), CASES)
    monkeypatch.setattr(sys, "argv", ["coverage_gate", *args, "--tier", "P0"])
    monkeypatch.delitem(sys.modules, "payments.tools.coverage_gate")
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_module("payments.tools.coverage_gate", run_name="__main__")
    assert exit_info.value.code == 0
    assert "PASSED" in capsys.readouterr().out


def test_repository_coverage_settings_measure_the_whole_package() -> None:
    with (REPO_ROOT / "pyproject.toml").open("rb") as stream:
        coverage = tomllib.load(stream)["tool"]["coverage"]
    run = coverage["run"]
    assert run["source"] == ["src/payments"]
    assert run["branch"] is True
    assert run["parallel"] is True
    assert "omit" not in run
    assert "include" not in run
    assert "omit" not in coverage["report"]
    assert coverage["report"]["skip_empty"] is False


def test_repository_config_parses_as_toml() -> None:
    with (REPO_ROOT / "coverage-gate.toml").open("rb") as stream:
        assert set(tomllib.load(stream)) == {
            "package",
            "critical",
            "pending_critical",
            "required_cases",
        }
