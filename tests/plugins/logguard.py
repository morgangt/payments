"""SEC-08 guard: what the service logs in-process during the suite stays inside spec §7.3.

Every in-process structured log call (:class:`payments.observability.Logger`) is observed for
the whole run, at every level, whether or not a handler would emit it. Child processes (the
service started as a subprocess) are outside its reach; the static scan in
``tests/meta/test_log_fields.py`` covers their code. After each test the calls made from the
service code (``src/payments`` and the webhook mock) during that test are checked:

* every field name is in :data:`payments.observability.ALLOWED_FIELDS` — a field outside the
  allowlist is dropped by the formatter, so passing one is either lost diagnostics or an
  attempt to log something §7.3 forbids;
* the action name survives the formatter unchanged (a fixed, safe token);
* none of the suite's control values — the API keys of the test helpers, the payment
  description and the webhook URL of the standard request body — appears in a field value or
  in the formatted line. Raw values are checked too: a secret scrubbed by the formatter was
  still handed to the logger.

A violation fails the test it happened in (at teardown), with the call site and action.
Calls made after the last test's teardown — session fixtures shutting the service down, tasks
still running — are checked when the session ends: a violation there fails the run (exit code
and a summary section). A call from a task that outlives its test is checked with the next
test and fails that one; the message still names the call site. Calls made by the tests
themselves (e.g. deliberately logging a forbidden field to check the formatter) are not the
service's and are ignored.
"""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import pytest

import payments
from payments.observability import ALLOWED_FIELDS, JsonFormatter, Logger
from tests import api_support
from tests.integration import support as integration_support

_ROOT: Final = Path(__file__).resolve().parents[2]
SERVICE_ROOTS: Final = (Path(payments.__file__).resolve().parent, _ROOT / "mock" / "webhook_mock")
SENTINELS: Final = (
    api_support.API_KEY,
    integration_support.API_KEY,
    api_support.BODY["description"],
    api_support.BODY["webhook_url"],
)


@dataclass(frozen=True, slots=True)
class LogCall:
    logger: str
    level: int
    action: str
    fields: Mapping[str, Any]
    caller: str


_calls: list[LogCall] = []
_late: list[str] = []  # problems of the calls made after the last test
_patch = pytest.MonkeyPatch()


def _observe(original: Any) -> Any:
    def observed(self: Logger, level: int, action: str, exc: bool, fields: dict[str, Any]) -> None:
        # Frames: observed <- Logger.info/... <- the caller (the same depth as stacklevel=3).
        caller = sys._getframe(2).f_code.co_filename
        _calls.append(LogCall(self._logger.name, level, action, dict(fields), caller))
        original(self, level, action, exc, fields)

    return observed


def pytest_configure(config: pytest.Config) -> None:
    _late.clear()
    _patch.setattr(Logger, "_log", _observe(Logger._log))


def pytest_unconfigure(config: pytest.Config) -> None:
    _patch.undo()


def drain() -> list[LogCall]:
    """The calls observed since the last drain (other threads may still be appending)."""
    taken = _calls[:]
    del _calls[: len(taken)]
    return taken


def from_service(call: LogCall) -> bool:
    path = Path(call.caller).resolve()
    return any(path.is_relative_to(root) for root in SERVICE_ROOTS)


def render(call: LogCall) -> str:
    """The line :class:`JsonFormatter` would write for this call."""
    record = logging.LogRecord(call.logger, call.level, call.caller, 0, call.action, None, None)
    record.fields = call.fields
    return JsonFormatter("sec08").format(record)


def _strings(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, bytes):
        yield value.decode("utf-8", "replace")
    elif isinstance(value, Mapping):
        for key, item in value.items():
            yield from _strings(key)
            yield from _strings(item)
    elif isinstance(value, list | tuple | set | frozenset):
        for item in value:
            yield from _strings(item)


def call_problems(call: LogCall, sentinels: Iterable[str] = SENTINELS) -> list[str]:
    """What is wrong with one log call under spec §7.3; empty if nothing."""
    where = f"{Path(call.caller).name} {call.action!r}"
    problems: list[str] = []
    unknown = sorted(set(call.fields) - ALLOWED_FIELDS)
    if unknown:
        problems.append(f"{where}: fields outside the allowlist {unknown}")
    line = render(call)
    if json.loads(line)["action"] != call.action:
        problems.append(f"{where}: action is not a safe token")
    raw = list(_strings(dict(call.fields)))
    for number, sentinel in enumerate(sentinels, 1):
        if sentinel in line or any(sentinel in text for text in raw):
            problems.append(f"{where}: logs control value #{number}")
    return problems


def drained_problems() -> list[str]:
    """Problems of the service's calls observed since the last drain, sorted and unique."""
    return sorted(
        {problem for call in drain() if from_service(call) for problem in call_problems(call)}
    )


@pytest.fixture(autouse=True)
def sec08_log_guard() -> Iterator[None]:
    yield
    problems = drained_problems()
    if problems:
        pytest.fail("log calls break spec §7.3:\n" + "\n".join(problems), pytrace=False)


# Last: the runner tears the session fixtures down in its own pytest_sessionfinish.
@pytest.hookimpl(trylast=True)
def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    _late[:] = drained_problems()
    if _late and session.exitstatus == pytest.ExitCode.OK:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


def pytest_terminal_summary(terminalreporter: pytest.TerminalReporter) -> None:
    if _late:
        terminalreporter.section("log calls after the last test break spec §7.3", red=True)
        for line in _late:
            terminalreporter.line(line)


def late_problems() -> list[str]:
    return list(_late)
