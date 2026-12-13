from __future__ import annotations

import json
import runpy
import sys
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.tools.cases_report import (
    DEFAULT_RUN_ID,
    OUTCOMES,
    MatrixCase,
    NodeResult,
    ReportError,
    build_report,
    case_status,
    load_results,
    main,
    merge_results,
    parse_matrix,
    parse_partial,
    read_case_tests,
    render_summary,
    tier_rank,
    validate_run_id,
)
from tests.plugins import cases as cases_plugin

pytestmark = pytest.mark.unit

REPO_MATRIX = Path(__file__).resolve().parents[1] / "matrix.json"
MATRIX = [
    MatrixCase("A-01", "P0"),
    MatrixCase("A-02", "P0"),
    MatrixCase("B-01", "P1"),
    MatrixCase("C-01", "P2"),
]


def _result(nodeid: str, outcome: str, *cases: str) -> NodeResult:
    return NodeResult(nodeid, frozenset(cases), outcome)


def _merged(*results: NodeResult) -> dict[str, NodeResult]:
    return {result.nodeid: result for result in results}


def _all_pass() -> dict[str, NodeResult]:
    return _merged(
        _result("t::a", "passed", "A-01", "A-02"),
        _result("t::b", "passed", "B-01"),
        _result("t::c", "passed", "C-01"),
    )


def _status(report: dict[str, Any], case_id: str) -> str:
    return str(next(row["status"] for row in report["cases"] if row["id"] == case_id))


@pytest.fixture(autouse=True)
def _no_ambient_run_id(monkeypatch: pytest.MonkeyPatch) -> None:
    # The CLI defaults --run-id to $QA_RUN_ID; a CI value must not leak into these tests.
    monkeypatch.delenv("QA_RUN_ID", raising=False)


def _partial(*entries: object, run_id: str = "run-1") -> dict[str, Any]:
    return {"run_id": run_id, "results": list(entries)}


def _entry(nodeid: str, outcome: str, *cases: object) -> dict[str, Any]:
    return {"nodeid": nodeid, "cases": list(cases), "outcome": outcome}


def _write_json(path: Path, data: object) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


# --- tiers and matrix ---------------------------------------------------------------------


@pytest.mark.parametrize(("tier", "rank"), [("P0", 0), ("P1", 1), ("P2", 2)])
def test_tier_rank(tier: str, rank: int) -> None:
    assert tier_rank(tier) == rank


@pytest.mark.parametrize("tier", ["P3", "p0", "", "P"])
def test_unknown_tier_is_rejected(tier: str) -> None:
    with pytest.raises(ReportError, match="unknown tier"):
        tier_rank(tier)


def test_repository_matrix_is_valid() -> None:
    rows = parse_matrix(json.loads(REPO_MATRIX.read_text(encoding="utf-8")))
    tiers = [row.tier for row in rows]
    assert (len(rows), tiers.count("P0"), tiers.count("P1"), tiers.count("P2")) == (141, 58, 66, 17)


def test_parse_matrix_keeps_order_and_ignores_extra_fields() -> None:
    data = {
        "version": 1,
        "cases": [{"id": "X-02", "tier": "P1", "what": "w"}, {"id": "X-01", "tier": "P0"}],
    }
    assert parse_matrix(data) == [MatrixCase("X-02", "P1"), MatrixCase("X-01", "P0")]


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    ("data", "message"),
    [
        ([], "'cases' list"),
        ({"cases": {}}, "'cases' list"),
        ({"cases": []}, "matrix is empty"),
        ({"cases": ["A-01"]}, "no valid 'id'"),
        ({"cases": [{"tier": "P0"}]}, "no valid 'id'"),
        ({"cases": [{"id": "", "tier": "P0"}]}, "no valid 'id'"),
        ({"cases": [{"id": " A-01", "tier": "P0"}]}, "no valid 'id'"),
        ({"cases": [{"id": 1, "tier": "P0"}]}, "no valid 'id'"),
        ({"cases": [{"id": "A-01"}]}, "no 'tier'"),
        ({"cases": [{"id": "A-01", "tier": 0}]}, "no 'tier'"),
        ({"cases": [{"id": "A-01", "tier": "P9"}]}, "unknown tier"),
        ({"cases": [{"id": "A-01", "tier": "P0"}, {"id": "A-01", "tier": "P1"}]}, "duplicate"),
    ],
)
def test_parse_matrix_rejects_malformed(data: object, message: str) -> None:
    with pytest.raises(ReportError, match=message):
        parse_matrix(data)


# --- partial files and merging ------------------------------------------------------------


def test_parse_partial_reads_plugin_format() -> None:
    data = _partial(
        _entry("tests/unit/test_x.py::test_a", "passed", "A-01", "A-02"),
        _entry("tests/unit/test_x.py::test_b", "skipped", "B-01"),
        run_id="ci-42.1",
    )
    assert parse_partial(data, "f.json") == (
        "ci-42.1",
        [
            _result("tests/unit/test_x.py::test_a", "passed", "A-01", "A-02"),
            _result("tests/unit/test_x.py::test_b", "skipped", "B-01"),
        ],
    )


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    ("data", "message"),
    [
        ([_entry("t", "passed", "A-01")], "'results' list"),
        ({"run_id": "r", "results": {}}, "'results' list"),
        ({"results": []}, "run ID must match"),
        ({"run_id": "", "results": []}, "run ID must match"),
        ({"run_id": "../x", "results": []}, "run ID must match"),
        ({"run_id": 7, "results": []}, "run ID must match"),
        (_partial("t"), "no valid 'nodeid'"),
        (_partial({"cases": ["A-01"], "outcome": "passed"}), "no valid 'nodeid'"),
        (_partial(_entry("", "passed", "A-01")), "no valid 'nodeid'"),
        (_partial({"nodeid": "t", "outcome": "passed"}), "non-empty list of case IDs"),
        (_partial(_entry("t", "passed")), "non-empty list of case IDs"),
        (_partial({**_entry("t", "passed"), "cases": "A-01"}), "non-empty list of case IDs"),
        (_partial(_entry("t", "passed", "A-01", 2)), "non-empty list"),
        (_partial(_entry("t", "passed", "")), "non-empty list of case IDs"),
        (_partial({"nodeid": "t", "cases": ["A-01"]}), "invalid outcome"),
        (_partial(_entry("t", "error", "A-01")), "invalid outcome"),
        (_partial(_entry("t", "xfailed", "A-01")), "invalid outcome"),
    ],
)
def test_parse_partial_rejects_malformed(data: object, message: str) -> None:
    with pytest.raises(ReportError, match=message):
        parse_partial(data, "f.json")


@pytest.mark.parametrize("value", ["local", "1", "ci-123.4_a", "A" * 128])
def test_valid_run_ids(value: str) -> None:
    assert validate_run_id(value) == value


@pytest.mark.parametrize("value", [None, 1, "", "-x", ".x", "a/b", "a b", "a\nb", "A" * 129])
def test_invalid_run_ids(value: object) -> None:
    with pytest.raises(ReportError, match="run ID must match"):
        validate_run_id(value)


@pytest.mark.parametrize(
    ("first", "second", "merged"),
    [
        ("passed", "passed", "passed"),
        ("passed", "skipped", "skipped"),
        ("skipped", "passed", "skipped"),
        ("passed", "failed", "failed"),
        ("failed", "passed", "failed"),
        ("skipped", "failed", "failed"),
        ("failed", "skipped", "failed"),
    ],
)
def test_merge_takes_worst_outcome_and_unites_cases(first: str, second: str, merged: str) -> None:
    result = merge_results([[_result("t::x", first, "A-01")], [_result("t::x", second, "A-02")]])
    assert result == {"t::x": _result("t::x", merged, "A-01", "A-02")}


@given(
    st.lists(
        st.lists(
            st.builds(
                _result,
                st.sampled_from(["t::a", "t::b", "t::c"]),
                st.sampled_from(OUTCOMES),
                st.sampled_from(["A-01", "A-02", "B-01"]),
            ),
            max_size=4,
        ),
        max_size=4,
    )
)
def test_merge_does_not_depend_on_file_order(partials: list[list[NodeResult]]) -> None:
    assert merge_results(partials) == merge_results(partials[::-1])


@pytest.mark.case("QA-04")
def test_load_results_merges_several_suites(tmp_path: Path) -> None:
    results = tmp_path / "cases"
    _write_json(
        results / "unit-1.json",
        _partial(
            _entry("tests/unit/t.py::a", "passed", "A-01"),
            _entry("tests/unit/t.py::b", "passed", "B-01"),
        ),
    )
    _write_json(
        results / "test-2.json", _partial(_entry("tests/integration/t.py::c", "failed", "A-01"))
    )
    (results / "notes.txt").write_text("not a partial file", encoding="utf-8")
    run_id, merged = load_results(results)
    assert run_id == "run-1"
    assert sorted(merged) == [
        "tests/integration/t.py::c",
        "tests/unit/t.py::a",
        "tests/unit/t.py::b",
    ]
    assert load_results(results, "run-1") == (run_id, merged)
    report = build_report(MATRIX, merged, "P1", run_id=run_id)
    assert report["run_id"] == "run-1"
    assert _status(report, "A-01") == "fail"
    assert _status(report, "B-01") == "pass"
    tests = next(row["tests"] for row in report["cases"] if row["id"] == "A-01")
    assert tests == [
        {"nodeid": "tests/integration/t.py::c", "outcome": "failed"},
        {"nodeid": "tests/unit/t.py::a", "outcome": "passed"},
    ]


@pytest.mark.parametrize("run_id", [None, "run-9"])
def test_load_results_accepts_empty_directory(tmp_path: Path, run_id: str | None) -> None:
    assert load_results(tmp_path, run_id) == (run_id, {})


@pytest.mark.case("QA-04")
def test_stale_files_from_another_run_are_rejected(tmp_path: Path) -> None:
    _write_json(tmp_path / "unit-1.json", _partial(_entry("t::a", "passed", "A-01")))
    _write_json(
        tmp_path / "unit-0.json", _partial(_entry("t::a", "failed", "A-01"), run_id="run-0")
    )
    with pytest.raises(ReportError, match=r"several runs \(run-0, run-1\)"):
        load_results(tmp_path)
    with pytest.raises(ReportError, match=r"another run \(expected run-1\): unit-0\.json$"):
        load_results(tmp_path, "run-1")


@pytest.mark.case("QA-04")
def test_files_must_match_the_requested_run(tmp_path: Path) -> None:
    _write_json(tmp_path / "unit-1.json", _partial(_entry("t::a", "passed", "A-01")))
    _write_json(tmp_path / "test-1.json", _partial(_entry("t::b", "passed", "A-02")))
    with pytest.raises(ReportError, match=r"expected run-2\): test-1\.json, unit-1\.json"):
        load_results(tmp_path, "run-2")


@pytest.mark.case("QA-04")
def test_load_results_requires_directory(tmp_path: Path) -> None:
    with pytest.raises(ReportError, match="does not exist"):
        load_results(tmp_path / "absent")


@pytest.mark.case("QA-04")
@pytest.mark.parametrize("payload", [b"{not json", b"\xff\xfe", b""])
def test_load_results_rejects_broken_file(tmp_path: Path, payload: bytes) -> None:
    (tmp_path / "unit-1.json").write_bytes(payload)
    with pytest.raises(ReportError, match="cannot read JSON"):
        load_results(tmp_path)


# --- statuses, tiers and the gate ---------------------------------------------------------


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    ("outcomes", "status"),
    [
        ([], "missing"),
        (["passed"], "pass"),
        (["passed", "passed"], "pass"),
        (["skipped"], "skipped"),
        (["passed", "skipped"], "skipped"),
        (["failed"], "fail"),
        (["passed", "failed"], "fail"),
        (["skipped", "failed", "passed"], "fail"),
    ],
)
def test_case_status(outcomes: list[str], status: str) -> None:
    assert case_status(outcomes) == status


@given(st.lists(st.sampled_from(OUTCOMES)))
def test_pass_only_when_every_test_passed(outcomes: list[str]) -> None:
    assert (case_status(outcomes) == "pass") == (bool(outcomes) and set(outcomes) == {"passed"})


def test_report_shape_and_summary() -> None:
    results = _merged(
        _result("t::a", "passed", "A-01"),
        _result("t::b", "skipped", "B-01"),
        _result("t::c", "failed", "C-01"),
    )
    report = build_report(MATRIX, results)
    assert report["version"] == 2
    assert report["run_id"] is None
    assert report["gate"] is None
    assert report["cases"][0] == {
        "id": "A-01",
        "tier": "P0",
        "tests": [{"nodeid": "t::a", "outcome": "passed"}],
        "status": "pass",
    }
    assert [row["status"] for row in report["cases"]] == ["pass", "missing", "skipped", "fail"]
    assert report["summary"] == {
        "P0": {"pass": 1, "fail": 0, "skipped": 0, "missing": 1, "total": 2},
        "P1": {"pass": 0, "fail": 0, "skipped": 1, "missing": 0, "total": 1},
        "P2": {"pass": 0, "fail": 1, "skipped": 0, "missing": 0, "total": 1},
    }


@pytest.mark.case("QA-04")
@pytest.mark.parametrize("tier", ["P0", "P1", "P2"])
def test_gate_passes_when_everything_passed(tier: str) -> None:
    gate = build_report(MATRIX, _all_pass(), tier)["gate"]
    assert gate == {"tier": tier, "passed": True, "blocking": []}


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    ("broken", "outcome", "blocked_tiers"),
    [
        ("A-01", "failed", ["P0", "P1", "P2"]),
        ("A-01", "skipped", ["P0", "P1", "P2"]),
        ("B-01", "failed", ["P1", "P2"]),
        ("B-01", "skipped", ["P1", "P2"]),
        ("C-01", "failed", ["P2"]),
        ("C-01", "skipped", ["P2"]),
    ],
)
def test_tiers_are_nested(broken: str, outcome: str, blocked_tiers: list[str]) -> None:
    results = _all_pass()
    results["t::broken"] = _result("t::broken", outcome, broken)
    for tier in ("P0", "P1", "P2"):
        gate = build_report(MATRIX, results, tier)["gate"]
        assert gate["passed"] is (tier not in blocked_tiers)
        assert gate["blocking"] == ([broken] if tier in blocked_tiers else [])


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(("tier", "blocking"), [("P0", ["A-02"]), ("P1", ["A-02", "B-01"])])
def test_missing_ids_block_their_tier(tier: str, blocking: list[str]) -> None:
    results = _merged(_result("t::a", "passed", "A-01"))
    assert build_report(MATRIX, results, tier)["gate"]["blocking"] == blocking


@pytest.mark.case("QA-04")
def test_marker_without_executed_test_never_counts() -> None:
    # A marked test that only got as far as being skipped is not evidence of a pass.
    results = _merged(_result("t::a", "skipped", "A-01", "A-02"))
    report = build_report(MATRIX, results, "P0")
    assert report["gate"] == {"tier": "P0", "passed": False, "blocking": ["A-01", "A-02"]}


@pytest.mark.case("QA-04")
def test_unknown_ids_in_results_are_an_error() -> None:
    results = _merged(_result("t::a", "passed", "A-01", "Z-99", "Y-01"))
    with pytest.raises(ReportError, match="unknown case IDs: Y-01, Z-99"):
        build_report(MATRIX, results)


def test_build_report_rejects_unknown_gate_tier() -> None:
    with pytest.raises(ReportError, match="unknown tier"):
        build_report(MATRIX, _all_pass(), "P5")


# --- reading cases.json back --------------------------------------------------------------


def test_read_case_tests_counts_passed_tests(tmp_path: Path) -> None:
    path = _write_json(tmp_path / "cases.json", build_report(MATRIX, _all_pass()))
    assert read_case_tests(path) == {"A-01": 1, "A-02": 1, "B-01": 1, "C-01": 1}


@pytest.mark.case("QA-04")
def test_skipped_and_failed_tests_do_not_count_as_live(tmp_path: Path) -> None:
    results = _merged(
        _result("t::a", "passed", "A-01", "B-01", "C-01"),
        _result("t::b", "passed", "A-01"),
        _result("t::c", "skipped", "A-02", "C-01"),
        _result("t::d", "failed", "B-01"),
    )
    path = _write_json(tmp_path / "cases.json", build_report(MATRIX, results))
    assert read_case_tests(path) == {"A-01": 2, "A-02": 0, "B-01": 1, "C-01": 1}
    failed_only = _merged(_result("t::d", "failed", "A-01"), _result("t::e", "failed", "A-01"))
    path = _write_json(tmp_path / "failed.json", build_report(MATRIX, failed_only))
    assert read_case_tests(path)["A-01"] == 0


@pytest.mark.case("QA-04")
@pytest.mark.parametrize(
    "data",
    [
        [],
        {"cases": {}},
        {"cases": ["A-01"]},
        {"cases": [{"tests": []}]},
        {"cases": [{"id": "", "tests": []}]},
        {"cases": [{"id": "A-01"}]},
        {"cases": [{"id": "A-01", "tests": 1}]},
        {"cases": [{"id": "A-01", "tests": ["t::a"]}]},
        {"cases": [{"id": "A-01", "tests": [{"outcome": "passed"}]}]},
        {"cases": [{"id": "A-01", "tests": [{"nodeid": "", "outcome": "passed"}]}]},
        {"cases": [{"id": "A-01", "tests": [{"nodeid": "t::a"}]}]},
        {"cases": [{"id": "A-01", "tests": [{"nodeid": "t::a", "outcome": "ok"}]}]},
    ],
)
def test_read_case_tests_rejects_malformed(tmp_path: Path, data: object) -> None:
    path = _write_json(tmp_path / "cases.json", data)
    with pytest.raises(ReportError, match=r"'cases' list|'tests' list"):
        read_case_tests(path)


def test_read_case_tests_rejects_duplicates(tmp_path: Path) -> None:
    data = {"cases": [{"id": "A-01", "tests": []}, {"id": "A-01", "tests": []}]}
    with pytest.raises(ReportError, match="duplicate"):
        read_case_tests(_write_json(tmp_path / "cases.json", data))


def test_read_case_tests_requires_file(tmp_path: Path) -> None:
    with pytest.raises(ReportError, match="cannot read JSON"):
        read_case_tests(tmp_path / "cases.json")


# --- rendering and CLI --------------------------------------------------------------------


def test_render_summary_without_gate() -> None:
    text = render_summary(build_report(MATRIX, _all_pass()))
    assert text.splitlines()[0].split() == ["tier", "pass", "fail", "skipped", "missing", "total"]
    assert text.splitlines()[1].split() == ["P0", "2", "0", "0", "0", "2"]
    assert "gate" not in text


def test_render_summary_lists_blocking_ids() -> None:
    results = _merged(_result("t::a", "failed", "A-01"))
    text = render_summary(build_report(MATRIX, results, "P0"))
    assert text.splitlines()[-3:] == ["tier P0 gate: FAILED", "  A-01: fail", "  A-02: missing"]
    passed = render_summary(build_report(MATRIX, _all_pass(), "P0"))
    assert passed.splitlines()[-1] == "tier P0 gate: PASSED"


def _cli_inputs(tmp_path: Path, outcome: str) -> list[str]:
    matrix = _write_json(
        tmp_path / "matrix.json",
        {"cases": [{"id": row.id, "tier": row.tier} for row in MATRIX]},
    )
    results = tmp_path / "artifacts" / "cases"
    _write_json(results / "unit-1.json", _partial(_entry("t::a", outcome, "A-01", "A-02")))
    out = tmp_path / "artifacts" / "out" / "cases.json"
    return ["--matrix", str(matrix), "--results", str(results), "--out", str(out)]


@pytest.mark.case("QA-04")
def test_main_writes_report_and_passes_p0(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    args = _cli_inputs(tmp_path, "passed")
    assert main([*args, "--tier", "P0"]) == 0
    report = json.loads((tmp_path / "artifacts" / "out" / "cases.json").read_text("utf-8"))
    assert report["gate"] == {"tier": "P0", "passed": True, "blocking": []}
    assert report["run_id"] == "run-1"
    assert "tier P0 gate: PASSED" in capsys.readouterr().out


@pytest.mark.case("QA-04")
def test_main_checks_run_id_from_flag_and_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    args = _cli_inputs(tmp_path, "passed")
    assert main([*args, "--run-id", "run-1", "--tier", "P0"]) == 0
    assert main([*args, "--run-id", "run-2"]) == 1
    assert "another run (expected run-2): unit-1.json" in capsys.readouterr().err
    monkeypatch.setenv("QA_RUN_ID", "run-3")
    assert main(args) == 1
    assert "expected run-3" in capsys.readouterr().err
    assert main([*args, "--run-id", "run-1"]) == 0


def test_main_rejects_invalid_run_id(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main([*_cli_inputs(tmp_path, "passed"), "--run-id", "../x"]) == 1
    assert "run ID must match" in capsys.readouterr().err


@pytest.mark.case("QA-04")
def test_main_fails_tier_but_still_writes_report(tmp_path: Path) -> None:
    args = _cli_inputs(tmp_path, "passed")
    assert main([*args, "--tier", "P1"]) == 1
    report = json.loads((tmp_path / "artifacts" / "out" / "cases.json").read_text("utf-8"))
    assert report["gate"]["blocking"] == ["B-01"]


def test_main_without_tier_only_reports(tmp_path: Path) -> None:
    assert main(_cli_inputs(tmp_path, "failed")) == 0


@pytest.mark.case("QA-04")
def test_main_reports_errors_without_writing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    args = _cli_inputs(tmp_path, "passed")
    _write_json(
        tmp_path / "artifacts" / "cases" / "test-2.json",
        _partial(_entry("t::z", "passed", "Z-01")),
    )
    assert main([*args, "--tier", "P0"]) == 1
    assert "unknown case IDs: Z-01" in capsys.readouterr().err
    assert not (tmp_path / "artifacts" / "out").exists()


def test_main_rejects_missing_matrix(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    args = _cli_inputs(tmp_path, "passed")
    args[1] = str(tmp_path / "absent.json")
    assert main(args) == 1
    assert "cannot read JSON" in capsys.readouterr().err


def test_module_entry_point(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    args = _cli_inputs(tmp_path, "passed")
    monkeypatch.setattr(sys, "argv", ["cases_report", *args, "--tier", "P0"])
    monkeypatch.delitem(sys.modules, "payments.tools.cases_report")
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_module("payments.tools.cases_report", run_name="__main__")
    assert exit_info.value.code == 0
    assert "PASSED" in capsys.readouterr().out


# --- the pytest plugin that writes the partial files --------------------------------------


class _Config:
    def __init__(self) -> None:
        self.stash = pytest.Stash()


def test_plugin_tags_results_with_run_id(monkeypatch: pytest.MonkeyPatch) -> None:
    config = _Config()
    cases_plugin.pytest_configure(config)  # type: ignore[arg-type]
    assert config.stash[cases_plugin._RUN_ID_KEY] == DEFAULT_RUN_ID
    monkeypatch.setenv("QA_RUN_ID", "ci-7")
    cases_plugin.pytest_configure(config)  # type: ignore[arg-type]
    assert config.stash[cases_plugin._RUN_ID_KEY] == "ci-7"


def test_plugin_rejects_unsafe_run_id(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_RUN_ID", "../../etc")
    with pytest.raises(pytest.UsageError, match="QA_RUN_ID: run ID must match"):
        cases_plugin.pytest_configure(_Config())  # type: ignore[arg-type]
