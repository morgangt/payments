"""Every test carries exactly one level (test plan §9.2); see ``tests/plugins/levels.py``.

The plugin enforces the rule on each collection, so a green run of the whole tree is the
check itself; these tests pin the rule and prove the plugin is active.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import cast

import pytest

from payments.tools.qa import LEVEL_MARKERS
from tests.plugins import levels
from tests.plugins.levels import BASE_LEVELS, level_problem

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("level", sorted(BASE_LEVELS))
def test_one_base_level_is_enough(level: str) -> None:
    assert level_problem([level, "case", "parametrize", "timeout"]) is None


def test_base_levels_are_the_suites_of_qa() -> None:
    """``mutation`` is a level of its own: only ``qa mutation`` runs the named mutants."""
    assert {"unit", "property", "contract", "integration", "e2e", "mutation"} == BASE_LEVELS
    assert set(LEVEL_MARKERS) >= BASE_LEVELS
    assert level_problem(["mutation", "case"]) is None
    assert level_problem(["mutation", "unit"]) == "several level markers: mutation, unit"


@pytest.mark.parametrize("refinement", ["concurrency", "fault", "docker_host"])
def test_refinements_go_with_integration(refinement: str) -> None:
    assert level_problem(["integration", refinement]) is None
    assert level_problem(["integration", "concurrency", "fault", "docker_host"]) is None
    assert level_problem([refinement]) == "no level marker"
    assert level_problem(["unit", refinement]) == (
        f"{refinement} is only valid together with integration"
    )


@pytest.mark.parametrize(
    ("markers", "problem"),
    [
        ([], "no level marker"),
        (["case", "asyncio"], "no level marker"),
        (["unit", "property"], "several level markers: property, unit"),
        (["contract", "e2e", "integration"], "several level markers: contract, e2e, integration"),
    ],
)
def test_missing_or_several_levels(markers: list[str], problem: str) -> None:
    assert level_problem(markers) == problem


@dataclass
class _Marker:
    name: str


@dataclass
class _Item:
    nodeid: str
    names: tuple[str, ...]

    def iter_markers(self) -> Iterator[_Marker]:
        return iter(_Marker(name) for name in self.names)


def test_collection_stops_on_a_violation(pytestconfig: pytest.Config) -> None:
    good = _Item("t.py::ok", ("unit",))
    items = [good, _Item("t.py::none", ()), _Item("t.py::two", ("unit", "e2e"))]

    with pytest.raises(pytest.UsageError) as exc:
        levels.pytest_collection_modifyitems(pytestconfig, cast(list[pytest.Item], items))

    text = str(exc.value)
    assert "t.py::none: no level marker" in text
    assert "t.py::two: several level markers: e2e, unit" in text
    assert "t.py::ok" not in text
    levels.pytest_collection_modifyitems(pytestconfig, cast(list[pytest.Item], [good]))


def test_long_lists_are_shortened(pytestconfig: pytest.Config) -> None:
    items = [_Item(f"t.py::n{i}", ()) for i in range(25)]

    with pytest.raises(pytest.UsageError, match=r"\.\.\. and 5 more"):
        levels.pytest_collection_modifyitems(pytestconfig, cast(list[pytest.Item], items))


def test_plugin_is_active(pytestconfig: pytest.Config, request: pytest.FixtureRequest) -> None:
    assert pytestconfig.pluginmanager.has_plugin("tests.plugins.levels")
    assert request.node.get_closest_marker("unit") is not None
