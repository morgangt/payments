"""``tests/plugins/noskip.py``: any skipped or xfailed report fails the run (§9.1, §9.3)."""

from __future__ import annotations

from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any, Literal, cast

import pytest

from tests.plugins import noskip

pytestmark = pytest.mark.unit


def _report(
    outcome: Literal["passed", "failed", "skipped"],
    when: Literal["setup", "call", "teardown"] = "call",
    **extra: Any,
) -> pytest.TestReport:
    report = pytest.TestReport("t.py::x", ("t.py", 1, "x"), {}, outcome, None, when)
    for name, value in extra.items():
        setattr(report, name, value)
    return report


@pytest.fixture
def isolated() -> Iterator[None]:
    """Keep the offences of the real run out of reach of these synthetic reports."""
    saved = noskip.offences()
    noskip._SKIPPED.clear()
    yield
    noskip._SKIPPED[:] = saved


@pytest.mark.parametrize(
    ("report", "expected"),
    [
        (_report("passed"), None),
        (_report("failed"), None),
        (_report("passed", "setup"), None),
        (_report("skipped", "setup"), "t.py::x (setup): skipped"),
        (_report("skipped"), "t.py::x (call): skipped"),
        (_report("skipped", wasxfail="flaky"), "t.py::x (call): xfail"),
        (_report("passed", wasxfail=""), "t.py::x (call): xfail"),
    ],
    ids=["passed", "failed", "setup", "skip-setup", "skip-call", "xfailed", "xpassed"],
)
def test_offence(report: pytest.TestReport, expected: str | None) -> None:
    assert noskip.offence(report) == expected


@pytest.mark.usefixtures("isolated")
@pytest.mark.parametrize(
    ("exitstatus", "expected"),
    [
        (pytest.ExitCode.OK, pytest.ExitCode.TESTS_FAILED),
        (pytest.ExitCode.TESTS_FAILED, pytest.ExitCode.TESTS_FAILED),
        (pytest.ExitCode.INTERRUPTED, pytest.ExitCode.INTERRUPTED),
    ],
)
def test_a_skip_fails_the_session(exitstatus: pytest.ExitCode, expected: pytest.ExitCode) -> None:
    noskip.pytest_runtest_logreport(_report("passed"))
    noskip.pytest_runtest_logreport(_report("skipped", "setup"))
    session = SimpleNamespace(exitstatus=exitstatus)

    noskip.pytest_sessionfinish(cast(pytest.Session, session), exitstatus)

    assert session.exitstatus == expected
    assert noskip.offences() == ["t.py::x (setup): skipped"]


@pytest.mark.usefixtures("isolated")
@pytest.mark.parametrize(
    ("outcome", "expected"),
    [("skipped", ["tests/t_mod.py (collect): skipped"]), ("passed", []), ("failed", [])],
)
def test_a_module_skipped_at_collection_fails_the_session(
    outcome: Literal["passed", "failed", "skipped"], expected: list[str]
) -> None:
    longrepr = ("tests/t_mod.py", 3, "Skipped: later") if outcome == "skipped" else None
    report = pytest.CollectReport("tests/t_mod.py", outcome, longrepr, [])
    session = SimpleNamespace(exitstatus=pytest.ExitCode.OK)

    noskip.pytest_collectreport(report)
    noskip.pytest_sessionfinish(cast(pytest.Session, session), pytest.ExitCode.OK)

    assert noskip.offences() == expected
    assert session.exitstatus == (pytest.ExitCode.TESTS_FAILED if expected else pytest.ExitCode.OK)


@pytest.mark.usefixtures("isolated")
def test_a_clean_run_keeps_its_status() -> None:
    noskip.pytest_runtest_logreport(_report("passed"))
    session = SimpleNamespace(exitstatus=pytest.ExitCode.OK)

    noskip.pytest_sessionfinish(cast(pytest.Session, session), pytest.ExitCode.OK)

    assert session.exitstatus == pytest.ExitCode.OK
    assert noskip.offences() == []


@pytest.mark.usefixtures("isolated")
def test_summary_lists_each_offence() -> None:
    lines: list[str] = []
    sections: list[str] = []
    reporter = SimpleNamespace(section=lambda title, **_: sections.append(title), line=lines.append)
    noskip.pytest_terminal_summary(cast(pytest.TerminalReporter, reporter))
    assert sections == []

    noskip.pytest_runtest_logreport(_report("skipped"))
    noskip.pytest_terminal_summary(cast(pytest.TerminalReporter, reporter))

    assert sections == ["skipped or xfailed tests are not allowed (§9.1)"]
    assert lines == ["t.py::x (call): skipped"]


@pytest.mark.usefixtures("isolated")
def test_a_red_verdict_follows_the_final_line() -> None:
    written: list[tuple[str, str, dict[str, bool]]] = []
    reporter = SimpleNamespace(
        write_sep=lambda sep, title, **markup: written.append((sep, title, markup))
    )
    plugins = {"terminalreporter": reporter}
    config = SimpleNamespace(pluginmanager=SimpleNamespace(get_plugin=plugins.get))

    noskip.pytest_unconfigure(cast(pytest.Config, config))
    assert written == []  # a clean run adds nothing

    noskip.pytest_runtest_logreport(_report("skipped"))
    noskip.pytest_runtest_logreport(_report("passed", wasxfail=""))
    noskip.pytest_unconfigure(cast(pytest.Config, config))
    assert written == [("=", "FAILED: 2 skipped or xfailed (§9.1)", {"red": True, "bold": True})]

    plugins.clear()  # -p no:terminal: nowhere to write, nothing breaks
    noskip.pytest_unconfigure(cast(pytest.Config, config))
    assert len(written) == 1


def test_plugin_is_active(pytestconfig: pytest.Config) -> None:
    assert pytestconfig.pluginmanager.has_plugin("tests.plugins.noskip")
