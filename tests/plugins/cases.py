"""``@pytest.mark.case("ID", ...)``: links tests to the scenario matrix and records results.

Each pytest process writes ``$ARTIFACTS_DIR/cases/<suite>-<pid>.json`` tagged with
``$QA_RUN_ID`` (``local`` by default); the report tool merges the partial files of one run with
``tests/matrix.json`` into ``cases.json`` and rejects files left over from other runs.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest

from payments.tools.cases_report import DEFAULT_RUN_ID, ReportError, validate_run_id

MATRIX_PATH = Path(__file__).resolve().parent.parent / "matrix.json"
_KNOWN = {row["id"] for row in json.loads(MATRIX_PATH.read_text(encoding="utf-8"))["cases"]}
_RESULTS_KEY = pytest.StashKey[dict[str, dict[str, Any]]]()
_RUN_ID_KEY = pytest.StashKey[str]()


def pytest_configure(config: pytest.Config) -> None:
    try:
        config.stash[_RUN_ID_KEY] = validate_run_id(os.environ.get("QA_RUN_ID", DEFAULT_RUN_ID))
    except ReportError as exc:
        raise pytest.UsageError(f"QA_RUN_ID: {exc}") from None
    config.stash[_RESULTS_KEY] = {}


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    for item in items:
        for marker in item.iter_markers("case"):
            if not marker.args:
                raise pytest.UsageError(f"{item.nodeid}: case() needs at least one ID")
            unknown = [case_id for case_id in marker.args if case_id not in _KNOWN]
            if unknown:
                raise pytest.UsageError(f"{item.nodeid}: unknown case IDs {unknown}")


def _cases(item: pytest.Item) -> list[str]:
    ids: list[str] = []
    for marker in item.iter_markers("case"):
        ids.extend(marker.args)
    return sorted(set(ids))


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[None]) -> Any:
    report = yield
    cases = _cases(item)
    if not cases:
        return report
    results = item.config.stash[_RESULTS_KEY]
    entry = results.setdefault(item.nodeid, {"cases": cases, "outcome": "passed"})
    if report.skipped:
        entry["outcome"] = "skipped"
    elif report.failed:
        entry["outcome"] = "failed"
    return report


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    results = session.config.stash[_RESULTS_KEY]
    if not results or hasattr(session.config, "workerinput"):
        return
    target = Path(os.environ.get("ARTIFACTS_DIR", "artifacts")) / "cases"
    target.mkdir(parents=True, exist_ok=True)
    suite = os.environ.get("QA_SUITE", "local")
    payload = {
        "run_id": session.config.stash[_RUN_ID_KEY],
        "results": [{"nodeid": nodeid, **entry} for nodeid, entry in sorted(results.items())],
    }
    (target / f"{suite}-{os.getpid()}.json").write_text(
        json.dumps(payload, indent=1), encoding="utf-8"
    )
