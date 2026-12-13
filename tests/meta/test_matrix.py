"""``tests/matrix.json`` is Appendix A of the test plan, and tests cite only its IDs (§9.3).

The case plugin rejects unknown IDs on collected tests; this check reads the sources, so it
also covers tests that a run did not collect, and it ties the matrix to the document it was
copied from: a scenario edited in the plan but not in the matrix (or the reverse) fails here.
"""

from __future__ import annotations

import ast
import json
import re
from collections import Counter
from pathlib import Path
from typing import Any, Final

import pytest

from payments.tools.cases_report import TIERS
from tests.meta.support import ROOT, calls, dotted, parse, python_files, relative

pytestmark = pytest.mark.unit

PLAN: Final = ROOT / "docs" / "payments-test-plan-v1.2.md"
MATRIX: Final = ROOT / "tests" / "matrix.json"
LEVELS: Final = frozenset(
    {"Unit", "Property", "Contract", "Integration", "Concurrency", "Fault", "E2E", "Mutation"}
)
_ID: Final = re.compile(r"[A-Z]+-\d{2}")
_ROW: Final = re.compile(
    r"^\| (?P<id>[A-Z]+-\d{2}) \| (?P<tier>P\d) \| (?P<level>[^|]+?) \| (?P<what>[^|]+?) "
    r"\| (?P<expected>[^|]+?) \|$"
)
_TOTALS: Final = re.compile(r"всего P0 — (\d+), P1 — (\d+), P2 — (\d+)")
_VERSION: Final = re.compile(r"^\*\*Версия (\d+\.\d+)\*\*", re.MULTILINE)


def plan_rows(text: str) -> list[dict[str, str]]:
    """Rows of Appendix A in document order."""
    appendix = text.split("## Приложение A.", 1)[1]
    return [m.groupdict() for line in appendix.splitlines() if (m := _ROW.match(line))]


def matrix() -> dict[str, Any]:
    data: dict[str, Any] = json.loads(MATRIX.read_text(encoding="utf-8"))
    return data


def cited_ids(path: Path) -> list[tuple[int, object]]:
    """``(line, argument)`` of every ``*.mark.case(...)`` argument in the file."""
    found: list[tuple[int, object]] = []
    for call in calls(parse(path)):
        name = dotted(call.func)
        if name is None or not name.endswith("mark.case"):
            continue
        if not call.args:
            found.append((call.lineno, None))
        for arg in call.args:
            value = arg.value if isinstance(arg, ast.Constant) else ast.unparse(arg)
            found.append((call.lineno, value))
    return found


def test_matrix_is_appendix_a_of_the_plan() -> None:
    text = PLAN.read_text(encoding="utf-8")
    rows = plan_rows(text)

    assert [{k: row[k] for k in ("id", "tier", "level", "what", "expected")} for row in rows] == [
        {k: case[k] for k in ("id", "tier", "level", "what", "expected")}
        for case in matrix()["cases"]
    ]
    version = _VERSION.search(text)
    assert version is not None
    assert matrix()["version"] == version.group(1)


def test_tiers_and_totals_match_the_plan() -> None:
    totals = _TOTALS.search(PLAN.read_text(encoding="utf-8"))
    assert totals is not None
    expected = dict(zip(TIERS, map(int, totals.groups()), strict=True))
    cases = matrix()["cases"]

    assert Counter(case["tier"] for case in cases) == expected
    assert len(cases) == sum(expected.values()) == 141


def test_every_row_is_well_formed() -> None:
    cases = matrix()["cases"]
    ids = [case["id"] for case in cases]

    assert len(ids) == len(set(ids)), [i for i, n in Counter(ids).items() if n > 1]
    for case in cases:
        assert _ID.fullmatch(case["id"]), case
        assert case["tier"] in TIERS, case
        assert case["level"] in LEVELS, case
        assert case["what"].strip() and case["expected"].strip(), case


def test_tests_cite_only_literal_ids_from_the_matrix() -> None:
    known = {case["id"] for case in matrix()["cases"]}
    bad: list[str] = []
    cited = 0
    for path in python_files("tests"):
        for line, value in cited_ids(path):
            cited += 1
            if not isinstance(value, str) or value not in known:
                bad.append(f"{relative(path)}:{line}: {value!r}")

    assert bad == []
    assert cited > 400  # the scan sees the suite, not an empty directory


# IDs a qa step or tool records from its own verdict, never a test: a test citing one would pass
# it in a run where the step was blocked or skipped.
STEP_OWNED: Final = {
    "QA-05": "the mutation gate (payments.tools.mutation_gate gate --cases)",
    "QA-06": "the README run from a clean clone (tools/clean_clone_check.sh --results)",
}


def test_step_owned_ids_are_cited_by_no_test() -> None:
    known = {case["id"] for case in matrix()["cases"]}
    assert set(STEP_OWNED) <= known
    citing = [
        f"{relative(path)}:{line}: {value}"
        for path in python_files("tests")
        for line, value in cited_ids(path)
        if value in STEP_OWNED
    ]
    assert citing == []


def test_scan_finds_bad_citations(tmp_path: Path) -> None:
    sample = tmp_path / "test_sample.py"
    sample.write_text(
        "import pytest\n"
        "ID = 'API-01'\n"
        "@pytest.mark.case('API-01', 'NOPE-01')\n"
        "def test_a(): ...\n"
        "pytestmark = [pytest.mark.case(ID), pytest.mark.case()]\n",
        encoding="utf-8",
    )

    assert cited_ids(sample) == [(3, "API-01"), (3, "NOPE-01"), (5, "ID"), (5, None)]


def test_plan_rows_parser() -> None:
    text = (
        "| QA-01 | P0 | Contract | x | y |\n"
        "## Приложение A. Матрица\n"
        "| ID | Тир | Уровень | Что проверить | Что должно произойти |\n"
        "|---|---|---|---|---|\n"
        "| DB-08 | P2 | Integration | Запись `a` | Тот же момент |\n"
        "| bad row |\n"
    )

    assert plan_rows(text) == [
        {
            "id": "DB-08",
            "tier": "P2",
            "level": "Integration",
            "what": "Запись `a`",
            "expected": "Тот же момент",
        }
    ]
