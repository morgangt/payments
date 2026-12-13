"""SEC-08 over the whole code base: log calls name only §7.3 fields, and the guard is on.

Two complementary checks. The static one reads every log call of the service and the mock,
including branches no test reaches; the runtime guard (``tests/plugins/logguard.py``) sees
the values and the ``**fields`` the static scan cannot, on every test of every suite.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Final

import pytest

from payments.observability import ALLOWED_FIELDS
from tests import api_support
from tests.meta.support import calls, dotted, parse, python_files, relative
from tests.plugins import logguard
from tests.plugins.logguard import LogCall, call_problems, drain, from_service

pytestmark = pytest.mark.unit

_LEVELS: Final = frozenset({"debug", "info", "warning", "error"})
_LOGGERS: Final = frozenset({"log", "logger"})
_ACTION: Final = re.compile(r"[a-z0-9_.]{1,64}")
_NOT_FIELDS: Final = frozenset({"exc"})  # Logger.error(exc=True) attaches the traceback


def log_calls(tree: ast.AST) -> list[ast.Call]:
    found: list[ast.Call] = []
    for call in calls(tree):
        name = dotted(call.func)
        if name is not None and "." in name:
            owner, level = name.rsplit(".", 1)
            if owner in _LOGGERS and level in _LEVELS:
                found.append(call)
    return found


def call_problems_static(call: ast.Call) -> list[str]:
    problems: list[str] = []
    if not call.args:
        problems.append("no action")
    elif isinstance(call.args[0], ast.Constant):
        action = call.args[0].value
        if not isinstance(action, str) or not _ACTION.fullmatch(action):
            problems.append(f"action {action!r} is not a safe token")
    names = {kw.arg for kw in call.keywords if kw.arg is not None} - _NOT_FIELDS
    unknown = sorted(names - ALLOWED_FIELDS)
    if unknown:
        problems.append(f"fields outside the allowlist {unknown}")
    return problems


def service_files() -> list[Path]:
    observability = Path(logguard.SERVICE_ROOTS[0]) / "observability.py"
    files = python_files("src", "mock")
    return [path for path in files if path != observability and "tests" not in path.parts]


@pytest.mark.case("SEC-08")
def test_service_log_calls_use_allowed_fields_only() -> None:
    problems: list[str] = []
    seen = 0
    for path in service_files():
        for call in log_calls(parse(path)):
            seen += 1
            problems.extend(
                f"{relative(path)}:{call.lineno}: {problem}"
                for problem in call_problems_static(call)
            )

    assert problems == []
    assert seen > 30  # the scan sees the service, not an empty directory


@pytest.mark.case("SEC-08")
@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("log.info('payment.created', payment_id=p, attempt=1)", []),
        ("log.error('x.failed', exc=True, error_code='e')", []),
        ("log.info('x', **fields)", []),
        ("log.warning(name, reason='r')", []),
        ("log.info('x', webhook_url=u)", ["fields outside the allowlist ['webhook_url']"]),
        (
            "logger.debug('x', body=b, headers=h)",
            ["fields outside the allowlist ['body', 'headers']"],
        ),
        ("log.info('Payment created!')", ["action 'Payment created!' is not a safe token"]),
        ("log.info()", ["no action"]),
    ],
)
def test_static_check(source: str, expected: list[str]) -> None:
    [call] = log_calls(ast.parse(source))

    assert call_problems_static(call) == expected


def test_only_logger_calls_are_scanned() -> None:
    source = "logging.info('x', a=1)\nself.log.info('x', a=1)\nlog.critical('x')\nlog.info('x')"

    assert [call.lineno for call in log_calls(ast.parse(source))] == [4]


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
        "test_log_fields.py 'payment.created': fields outside the allowlist ['description']"
    ]
    assert call_problems(_call(action="GET /api?token=1")) == [
        "test_log_fields.py 'GET /api?token=1': action is not a safe token"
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
