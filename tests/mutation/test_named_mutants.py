"""The five named mutants of §9.4 are killed for real on the current code (§9.5).

Each mutant of ``mutation-gate.toml`` is applied to its own copy of this project and the tests
the README cites for it run there; every one of them must fail, and pass on an unmutated copy.

These tests carry the ``mutation`` level and run only in ``qa mutation``: they copy the
project and start a pytest per mutant, and inside a copy they would run themselves again (the
copies run the ``qa unit`` markers, which leave this level out). They carry no case: QA-05
comes only from the gate's verdict, which also needs the score.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from payments.tools.mutation_gate import NamedResult, load_named, run_named
from payments.tools.qa import SUITES

pytestmark = pytest.mark.mutation

ROOT = Path(__file__).resolve().parents[2]
NAMED = load_named(ROOT / "mutation-gate.toml")


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> dict[str, NamedResult]:
    work = tmp_path_factory.mktemp("named")
    done = run_named(ROOT, work, NAMED, SUITES["unit"].markers, jobs=len(NAMED) + 1)
    return {result.id: result for result in done}


def test_the_five_mutants_of_the_plan_are_configured() -> None:
    assert [mutant.id for mutant in NAMED] == [
        "no-request-hash-check",
        "final-status-transition",
        "http-500-is-success",
        "fourth-attempt",
        "basic-return-ignored",
    ]


@pytest.mark.parametrize("mutant_id", [mutant.id for mutant in NAMED])
def test_named_mutant_is_killed(results: dict[str, NamedResult], mutant_id: str) -> None:
    result = results[mutant_id]
    assert result.killed, result.problem
    assert result.exit_code == 1
    assert set(result.tests.values()) == {"failed"}
