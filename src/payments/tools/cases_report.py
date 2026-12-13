"""Scenario matrix report ``cases.json`` (test plan §9.3, §9.4).

Merges the partial result files written by ``tests/plugins/cases.py`` (one per pytest
process, possibly from several suites) with ``tests/matrix.json``.

Status of an ID:

* ``pass`` — at least one test and every one of them passed;
* ``fail`` — at least one test failed;
* ``skipped`` — nothing failed, but at least one test was skipped (not a pass);
* ``missing`` — no executed test references the ID.

Only executed results count: a ``case`` marker on a test that never ran leaves the ID
``missing``. Tiers are nested, so ``--tier P1`` blocks on any P0 or P1 ID that is not
``pass``.

Every partial file carries the ``run_id`` of the pytest process that wrote it (``QA_RUN_ID``,
``local`` by default). Files of another run are never merged silently: with ``--run-id`` every
file must match it, without it all files must share one run ID; otherwise the report fails.

Usage::

    python -m payments.tools.cases_report --matrix tests/matrix.json \\
        --results artifacts/cases --out artifacts/cases.json --tier P0 [--run-id ID]
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

TIERS: Final = ("P0", "P1", "P2")
STATUSES: Final = ("pass", "fail", "skipped", "missing")
OUTCOMES: Final = ("passed", "skipped", "failed")  # ordered from best to worst
REPORT_VERSION: Final = 2
DEFAULT_RUN_ID: Final = "local"
_RUN_ID_RE: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")


class ReportError(Exception):
    """An input file is missing, malformed or inconsistent with the matrix."""


@dataclass(frozen=True, slots=True)
class MatrixCase:
    id: str
    tier: str


@dataclass(frozen=True, slots=True)
class NodeResult:
    """Merged result of one pytest node across all partial files."""

    nodeid: str
    cases: frozenset[str]
    outcome: str


def tier_rank(tier: str) -> int:
    """``P0`` → 0, ``P1`` → 1, ``P2`` → 2; anything else is an error."""
    if tier not in TIERS:
        raise ReportError(f"unknown tier {tier!r}, expected one of {', '.join(TIERS)}")
    return TIERS.index(tier)


def validate_run_id(value: object) -> str:
    """A run ID is a short token that is safe in file names and logs."""
    if not isinstance(value, str) or _RUN_ID_RE.fullmatch(value) is None:
        raise ReportError("run ID must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}")
    return value


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise ReportError(f"{path}: cannot read JSON ({exc.__class__.__name__})") from exc


def _non_empty_str(value: object) -> bool:
    return isinstance(value, str) and bool(value) and value == value.strip()


def parse_matrix(data: object, source: str = "matrix") -> list[MatrixCase]:
    """Validate ``{"cases": [{"id", "tier", ...}, ...]}``; IDs must be unique."""
    if not isinstance(data, dict) or not isinstance(data.get("cases"), list):
        raise ReportError(f"{source}: expected an object with a 'cases' list")
    rows: list[MatrixCase] = []
    seen: set[str] = set()
    for index, row in enumerate(data["cases"]):
        if not isinstance(row, dict) or not _non_empty_str(row.get("id")):
            raise ReportError(f"{source}: case #{index} has no valid 'id'")
        case_id: str = row["id"]
        tier = row.get("tier")
        if not isinstance(tier, str):
            raise ReportError(f"{source}: {case_id} has no 'tier'")
        tier_rank(tier)
        if case_id in seen:
            raise ReportError(f"{source}: duplicate case ID {case_id}")
        seen.add(case_id)
        rows.append(MatrixCase(case_id, tier))
    if not rows:
        raise ReportError(f"{source}: the matrix is empty")
    return rows


def parse_partial(data: object, source: str) -> tuple[str, list[NodeResult]]:
    """Validate ``{"run_id", "results": [{"nodeid", "cases": [...], "outcome"}, ...]}``."""
    if not isinstance(data, dict) or not isinstance(data.get("results"), list):
        raise ReportError(f"{source}: expected an object with a 'results' list")
    try:
        run_id = validate_run_id(data.get("run_id"))
    except ReportError as exc:
        raise ReportError(f"{source}: {exc}") from None
    results: list[NodeResult] = []
    for index, entry in enumerate(data["results"]):
        if not isinstance(entry, dict) or not _non_empty_str(entry.get("nodeid")):
            raise ReportError(f"{source}: entry #{index} has no valid 'nodeid'")
        nodeid: str = entry["nodeid"]
        cases = entry.get("cases")
        if (
            not isinstance(cases, list)
            or not cases
            or not all(_non_empty_str(case) for case in cases)
        ):
            raise ReportError(f"{source}: {nodeid} needs a non-empty list of case IDs")
        outcome = entry.get("outcome")
        if outcome not in OUTCOMES:
            raise ReportError(f"{source}: {nodeid} has invalid outcome {outcome!r}")
        results.append(NodeResult(nodeid, frozenset(cases), outcome))
    return run_id, results


def merge_results(partials: Sequence[Sequence[NodeResult]]) -> dict[str, NodeResult]:
    """Combine partial files by node ID: case IDs are united, the worst outcome wins."""
    merged: dict[str, NodeResult] = {}
    for partial in partials:
        for result in partial:
            previous = merged.get(result.nodeid)
            if previous is None:
                merged[result.nodeid] = result
                continue
            outcome = max(previous.outcome, result.outcome, key=OUTCOMES.index)
            merged[result.nodeid] = NodeResult(
                result.nodeid, previous.cases | result.cases, outcome
            )
    return merged


def load_results(
    directory: Path, run_id: str | None = None
) -> tuple[str | None, dict[str, NodeResult]]:
    """Read every ``*.json`` partial file in ``directory`` (an empty directory is fine).

    Returns the run ID of the files (``run_id`` itself when given) and the merged results.
    A file from another run is an error, never silently merged or dropped.
    """
    if not directory.is_dir():
        raise ReportError(f"{directory}: results directory does not exist")
    runs: dict[str, list[str]] = {}
    partials: list[list[NodeResult]] = []
    for path in sorted(directory.glob("*.json")):
        file_run, results = parse_partial(_read_json(path), str(path))
        runs.setdefault(file_run, []).append(path.name)
        partials.append(results)
    if run_id is not None:
        foreign = sorted(name for other, names in runs.items() if other != run_id for name in names)
        if foreign:
            raise ReportError(
                f"partial files from another run (expected {run_id}): {', '.join(foreign)}"
            )
    elif len(runs) > 1:
        raise ReportError(
            f"partial files from several runs ({', '.join(sorted(runs))}); "
            "clean the results directory or pass --run-id"
        )
    else:
        run_id = next(iter(runs), None)
    return run_id, merge_results(partials)


def case_status(outcomes: Sequence[str]) -> str:
    """Status of one ID from the outcomes of its tests (see the module docstring)."""
    if not outcomes:
        return "missing"
    if "failed" in outcomes:
        return "fail"
    if "skipped" in outcomes:
        return "skipped"
    return "pass"


def build_report(
    matrix: Sequence[MatrixCase],
    results: Mapping[str, NodeResult],
    tier: str | None = None,
    *,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Assemble ``cases.json``; result IDs that the matrix does not know are an error."""
    known = {row.id for row in matrix}
    unknown = sorted({case for result in results.values() for case in result.cases} - known)
    if unknown:
        raise ReportError(f"results reference unknown case IDs: {', '.join(unknown)}")
    gate_rank = None if tier is None else tier_rank(tier)

    summary = {name: dict.fromkeys((*STATUSES, "total"), 0) for name in TIERS}
    cases: list[dict[str, Any]] = []
    blocking: list[str] = []
    for row in matrix:
        tests = sorted(
            (result for result in results.values() if row.id in result.cases),
            key=lambda result: result.nodeid,
        )
        status = case_status([test.outcome for test in tests])
        summary[row.tier][status] += 1
        summary[row.tier]["total"] += 1
        if gate_rank is not None and tier_rank(row.tier) <= gate_rank and status != "pass":
            blocking.append(row.id)
        cases.append(
            {
                "id": row.id,
                "tier": row.tier,
                "tests": [{"nodeid": test.nodeid, "outcome": test.outcome} for test in tests],
                "status": status,
            }
        )
    gate = None if tier is None else {"tier": tier, "passed": not blocking, "blocking": blocking}
    return {
        "version": REPORT_VERSION,
        "run_id": run_id,
        "cases": cases,
        "summary": summary,
        "gate": gate,
    }


def _passed_tests(tests: object) -> int | None:
    """Number of ``passed`` entries in a ``tests`` list; ``None`` if the list is malformed."""
    if not isinstance(tests, list):
        return None
    passed = 0
    for test in tests:
        if (
            not isinstance(test, dict)
            or not _non_empty_str(test.get("nodeid"))
            or test.get("outcome") not in OUTCOMES
        ):
            return None
        passed += test["outcome"] == "passed"
    return passed


def read_case_tests(path: Path) -> dict[str, int]:
    """Number of *passed* tests per ID from an existing ``cases.json``.

    Skipped and failed tests are not evidence that a test group is alive.
    """
    data = _read_json(path)
    rows = data.get("cases") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        raise ReportError(f"{path}: expected an object with a 'cases' list")
    counts: dict[str, int] = {}
    for index, row in enumerate(rows):
        passed = _passed_tests(row.get("tests")) if isinstance(row, dict) else None
        if passed is None or not _non_empty_str(row.get("id")):
            raise ReportError(
                f"{path}: case #{index} needs 'id' and a 'tests' list of {{nodeid, outcome}}"
            )
        if row["id"] in counts:
            raise ReportError(f"{path}: duplicate case ID {row['id']}")
        counts[row["id"]] = passed
    return counts


def render_summary(report: Mapping[str, Any]) -> str:
    """Human-readable table of counts per tier plus the gate verdict."""
    header = f"{'tier':<5}" + "".join(f"{name:>9}" for name in (*STATUSES, "total"))
    lines = [header]
    for name in TIERS:
        counts = report["summary"][name]
        lines.append(f"{name:<5}" + "".join(f"{counts[key]:>9}" for key in (*STATUSES, "total")))
    gate = report["gate"]
    if gate is not None:
        verdict = "PASSED" if gate["passed"] else "FAILED"
        lines.append(f"tier {gate['tier']} gate: {verdict}")
        if gate["blocking"]:
            statuses = {row["id"]: row["status"] for row in report["cases"]}
            lines.extend(f"  {case_id}: {statuses[case_id]}" for case_id in gate["blocking"])
    return "\n".join(lines)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m payments.tools.cases_report",
        description="Merge case results with the scenario matrix into cases.json.",
    )
    parser.add_argument("--matrix", type=Path, default=Path("tests/matrix.json"))
    parser.add_argument("--results", type=Path, default=Path("artifacts/cases"))
    parser.add_argument("--out", type=Path, default=Path("artifacts/cases.json"))
    parser.add_argument("--tier", choices=TIERS, help="fail unless every ID up to this tier passes")
    parser.add_argument(
        "--run-id",
        default=os.environ.get("QA_RUN_ID"),
        help="every partial file must come from this run (default: $QA_RUN_ID)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        run_id = None if args.run_id is None else validate_run_id(args.run_id)
        matrix = parse_matrix(_read_json(args.matrix), str(args.matrix))
        run_id, results = load_results(args.results, run_id)
        report = build_report(matrix, results, args.tier, run_id=run_id)
    except ReportError as exc:
        print(f"cases-report: error: {exc}", file=sys.stderr)
        return 1
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(render_summary(report))
    gate = report["gate"]
    return 0 if gate is None or gate["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
