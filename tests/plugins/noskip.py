"""A run with a skipped or xfailed test fails (test plan §9.1, §9.3).

The static check in ``tests/meta/test_hygiene.py`` forbids the usual spellings; this plugin
catches every other way a test can end up not run — a fixture that skips, a plugin, a dynamic
marker, a module skipped while it is collected — by looking at the test and collection
reports themselves. The test keeps its own outcome (the case report already counts a skipped
ID as not passed); the session exits with ``TESTS_FAILED``, the summary lists each one, and a
red line after pytest's own final line (``N passed, M skipped``, which pytest does not colour
red for skips) states that the run failed.
"""

from __future__ import annotations

from typing import Final

import pytest

_SKIPPED: Final[list[str]] = []


def offence(report: pytest.TestReport) -> str | None:
    """Why this report must fail the run, or ``None``."""
    if hasattr(report, "wasxfail"):
        return f"{report.nodeid} ({report.when}): xfail"
    if report.skipped:
        return f"{report.nodeid} ({report.when}): skipped"
    return None


def pytest_configure(config: pytest.Config) -> None:
    _SKIPPED.clear()


def pytest_runtest_logreport(report: pytest.TestReport) -> None:
    found = offence(report)
    if found is not None:
        _SKIPPED.append(found)


def pytest_collectreport(report: pytest.CollectReport) -> None:
    # pytest.skip(..., allow_module_level=True) and a collector that skips never produce a
    # test report: the whole module is gone before any test of it exists.
    if report.skipped:
        _SKIPPED.append(f"{report.nodeid} (collect): skipped")


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    if _SKIPPED and exitstatus == pytest.ExitCode.OK:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


def pytest_terminal_summary(terminalreporter: pytest.TerminalReporter) -> None:
    if _SKIPPED:
        terminalreporter.section("skipped or xfailed tests are not allowed (§9.1)", red=True)
        for line in _SKIPPED:
            terminalreporter.line(line)


def pytest_unconfigure(config: pytest.Config) -> None:
    reporter = config.pluginmanager.get_plugin("terminalreporter")
    if _SKIPPED and reporter is not None:
        reporter.write_sep(
            "=", f"FAILED: {len(_SKIPPED)} skipped or xfailed (§9.1)", red=True, bold=True
        )


def offences() -> list[str]:
    return list(_SKIPPED)
