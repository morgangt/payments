"""Every test declares the level of the check it performs (test plan §9.2).

The level decides which ``qa`` command runs a test and which infrastructure it may use, so a
test without one would silently fall out of every suite, and a test with two would run where
it does not belong. The rule, checked on every collection before ``-m`` deselects anything:

* exactly one base level: ``unit``, ``property``, ``contract``, ``integration``, ``e2e`` or
  ``mutation`` (the named mutants killed for real, run only by ``qa mutation``);
* ``concurrency`` and ``fault`` refine ``integration`` (they run in ``qa test`` against the
  same real PostgreSQL and RabbitMQ), so they are allowed only next to it;
* ``docker_host`` refines it too: the test stops, alarms or inspects the broker or database
  container itself, so it runs only on a Docker host (``pytest -m docker_host``, the CI step
  of spec §8.4) and ``qa test`` deselects it (scripts in ``qa`` do not manage Docker, §8.3).

A violation stops the run with a usage error that names the offending tests.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Final

import pytest

BASE_LEVELS: Final = frozenset({"unit", "property", "contract", "integration", "e2e", "mutation"})
REFINEMENTS: Final = frozenset({"concurrency", "fault", "docker_host"})
LEVELS: Final = BASE_LEVELS | REFINEMENTS
_REFINED_BASE: Final = "integration"


def level_problem(markers: Iterable[str]) -> str | None:
    """Why a test with these marker names breaks the rule, or ``None`` if it does not."""
    names = set(markers)
    base = sorted(names & BASE_LEVELS)
    refinements = sorted(names & REFINEMENTS)
    if not base:
        return "no level marker"
    if len(base) > 1:
        return f"several level markers: {', '.join(base)}"
    if refinements and base != [_REFINED_BASE]:
        return f"{', '.join(refinements)} is only valid together with {_REFINED_BASE}"
    return None


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    problems = []
    for item in items:
        problem = level_problem(marker.name for marker in item.iter_markers())
        if problem is not None:
            problems.append(f"{item.nodeid}: {problem}")
    if problems:
        shown = "\n".join(problems[:20])
        more = f"\n... and {len(problems) - 20} more" if len(problems) > 20 else ""
        raise pytest.UsageError(f"tests without exactly one level (§9.2):\n{shown}{more}")
