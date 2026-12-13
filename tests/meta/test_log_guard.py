"""SEC-08 at run time: the log guard (``tests/plugins/logguard.py``) sees and judges calls.

The static half of SEC-08, the scan of every log call in the sources, is
``tests/meta/test_log_fields.py``. The two are apart because mutmut's run leaves that scan
out (it reads the sources, which in mutmut's copy hold every mutant at once), while the
checks here run the service code like any other test.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

from tests import api_support
from tests.plugins import logguard
from tests.plugins.logguard import LogCall, call_problems, drain, from_service

pytestmark = pytest.mark.unit


def _call(
    fields: dict[str, object] | None = None,
    *,
    caller: str = __file__,
    action: str = "payment.created",
) -> LogCall:
    return LogCall("payments.test", 20, action, fields or {}, caller)


@pytest.mark.case("SEC-08")
def test_guard_accepts_a_clean_call() -> None:
    assert (
        call_problems(_call({"payment_id": "019b1a2c-0000-7000-8000-000000000000", "attempt": 1}))
        == []
    )


@pytest.mark.case("SEC-08")
def test_guard_flags_unknown_fields_and_unsafe_actions() -> None:
    assert call_problems(_call({"description": "x", "attempt": 1})) == [
        "test_log_guard.py 'payment.created': fields outside the allowlist ['description']"
    ]
    assert call_problems(_call(action="GET /api?token=1")) == [
        "test_log_guard.py 'GET /api?token=1': action is not a safe token"
    ]


@pytest.mark.case("SEC-08")
@pytest.mark.parametrize(
    "fields",
    [
        {"error_code": "k" * 64},  # a 64-character token passes the formatter as is
        {"reason": "see Заказ 1042"},  # dropped as [invalid], but it was handed to the log
        {"by_status": {api_support.BODY["webhook_url"]: 1}},
        {"unknown": ["x", ("y", "k" * 64)]},
    ],
    ids=["formatted", "raw", "nested-key", "nested-sequence"],
)
def test_guard_flags_control_values(fields: dict[str, object]) -> None:
    problems = call_problems(_call(fields))

    assert any("control value" in problem for problem in problems)


@pytest.mark.case("SEC-08")
async def test_guard_observes_service_calls_at_every_level(request: pytest.FixtureRequest) -> None:
    assert "sec08_log_guard" in request.fixturenames
    drain()
    app, _repo = api_support.build()
    async with api_support.client(app) as c:
        response = await api_support.post(c)
    assert response.status_code == 202

    observed = drain()
    # payment.created is INFO; the root logger of the suite does not emit INFO, the guard
    # still sees it.
    [created] = [call for call in observed if call.action == "payment.created"]
    assert from_service(created)
    assert Path(created.caller).name == "create_payment.py"
    assert set(created.fields) == {"payment_id", "message_id"}
    assert all(call_problems(call) == [] for call in observed)


def test_calls_from_tests_are_not_the_services() -> None:
    assert not from_service(_call())
    assert from_service(_call(caller=str(logguard.SERVICE_ROOTS[0] / "api" / "routes.py")))
    assert from_service(_call(caller=str(logguard.SERVICE_ROOTS[1] / "app.py")))


@pytest.fixture
def isolated_calls() -> Iterator[None]:
    """Keep this test's synthetic calls and verdicts apart from the real ones of the run."""
    saved, late = drain(), logguard.late_problems()
    yield
    drain()
    logguard._late[:] = late
    logguard._calls.extend(saved)


@pytest.mark.case("SEC-08")
@pytest.mark.usefixtures("isolated_calls")
@pytest.mark.parametrize(
    ("exitstatus", "expected"),
    [
        (pytest.ExitCode.OK, pytest.ExitCode.TESTS_FAILED),
        (pytest.ExitCode.INTERRUPTED, pytest.ExitCode.INTERRUPTED),
    ],
)
def test_calls_after_the_last_test_fail_the_session(
    exitstatus: pytest.ExitCode, expected: pytest.ExitCode
) -> None:
    """Session fixtures shut the service down after every test's guard has run."""
    service = str(logguard.SERVICE_ROOTS[0] / "worker" / "main.py")
    logguard._calls.append(_call({"webhook_url": "x"}, caller=service))
    logguard._calls.append(_call({"webhook_url": "x"}))  # a test's own call: not checked
    session = SimpleNamespace(exitstatus=exitstatus)

    logguard.pytest_sessionfinish(cast(pytest.Session, session), exitstatus)

    assert session.exitstatus == expected
    assert logguard.late_problems() == [
        "main.py 'payment.created': fields outside the allowlist ['webhook_url']"
    ]
    lines: list[str] = []
    sections: list[str] = []
    reporter = SimpleNamespace(section=lambda title, **_: sections.append(title), line=lines.append)
    logguard.pytest_terminal_summary(cast(pytest.TerminalReporter, reporter))
    assert sections == ["log calls after the last test break spec §7.3"]
    assert lines == logguard.late_problems()


@pytest.mark.usefixtures("isolated_calls")
def test_a_clean_session_end_keeps_its_status() -> None:
    service = str(logguard.SERVICE_ROOTS[0] / "worker" / "main.py")
    payment_id = "019b1a2c-0000-7000-8000-000000000000"
    logguard._calls.append(_call({"payment_id": payment_id}, caller=service))
    session = SimpleNamespace(exitstatus=pytest.ExitCode.OK)

    logguard.pytest_sessionfinish(cast(pytest.Session, session), pytest.ExitCode.OK)

    assert session.exitstatus == pytest.ExitCode.OK
    assert logguard.late_problems() == []
    sections: list[str] = []
    reporter = SimpleNamespace(section=lambda title, **_: sections.append(title), line=print)
    logguard.pytest_terminal_summary(cast(pytest.TerminalReporter, reporter))
    assert sections == []
