"""pytest plugin of the mutation gate: the outcome of every test, by node ID.

Loaded with ``-p payments.tools.mutation_outcomes`` into the pytest runs of
:mod:`payments.tools.mutation_gate`. At the end of the session it writes
``{"<node id>": "passed" | "skipped" | "failed"}`` to the file named by
``$MUTATION_GATE_OUTCOMES``; without that variable it records nothing. A test that fails in
setup, call or teardown counts as failed.
"""

from __future__ import annotations

import json
import os
from collections.abc import Generator
from pathlib import Path
from typing import Final

import pytest

OUTCOMES_ENV: Final = "MUTATION_GATE_OUTCOMES"
_RANK: Final = {"passed": 0, "skipped": 1, "failed": 2}
_KEY = pytest.StashKey[dict[str, str]]()


def pytest_configure(config: pytest.Config) -> None:
    config.stash[_KEY] = {}


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(
    item: pytest.Item, call: pytest.CallInfo[None]
) -> Generator[None, pytest.TestReport, pytest.TestReport]:
    report = yield
    outcome = "failed" if report.failed else "skipped" if report.skipped else "passed"
    outcomes = item.config.stash[_KEY]
    previous = outcomes.get(item.nodeid, "passed")
    outcomes[item.nodeid] = max(previous, outcome, key=_RANK.__getitem__)
    return report


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    target = os.environ.get(OUTCOMES_ENV)
    if target:
        payload = dict(sorted(session.config.stash[_KEY].items()))
        Path(target).write_text(json.dumps(payload, indent=1) + "\n", encoding="utf-8")
