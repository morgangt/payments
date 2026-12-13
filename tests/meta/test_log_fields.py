"""SEC-08 over the whole code base: log calls name only §7.3 fields, and the guard is on.

Two complementary checks. The static one reads every log call of the service and the mock,
including branches no test reaches; the runtime guard (``tests/plugins/logguard.py``) sees
the values and the ``**fields`` the static scan cannot, for in-process calls on every test of
every suite.

The static scan first finds every expression of a module that holds a payments ``Logger``
(``log``, ``self._log``, a parameter, ``get_logger(...)`` in place) and checks each call on
it. A ``debug``/``info``/``warning`` call on anything else means a logger the scan does not
recognise and is flagged too; ``error``, ``exception``, ``critical`` and ``log`` are left
alone on other receivers, because ``task.exception()``, ``parser.error()`` and ``math.log()``
are not logging. The service logs only through :mod:`payments.observability`; the standard
library's ``logging`` would bypass the field allowlist and is not used anywhere else.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Final, cast

import pytest

from payments.observability import ALLOWED_FIELDS
from tests import api_support
from tests.meta.support import calls, dotted, parse, python_files, relative
from tests.plugins import logguard
from tests.plugins.logguard import LogCall, call_problems, drain, from_service

pytestmark = pytest.mark.unit

_LOGGER_API: Final = frozenset({"debug", "info", "warning", "error"})  # payments Logger
# Names that mean logging whatever the receiver; error/exception/critical/log do not.
_UNAMBIGUOUS: Final = frozenset({"debug", "info", "warning"})
_STDLIB: Final = frozenset(
    {
        "logging.getLogger",
        "logging.shutdown",
        *(f"logging.{m}" for m in ("debug", "info", "warning", "error", "exception", "critical")),
        "logging.log",
    }
)
_ACTION: Final = re.compile(r"[a-z0-9_.]{1,64}")
_NOT_FIELDS: Final = frozenset({"exc"})  # Logger.error(exc=True) attaches the traceback
_OBSERVABILITY: Final = "payments.observability"


def _receiver(call: ast.Call) -> str | None:
    return ast.unparse(call.func.value) if isinstance(call.func, ast.Attribute) else None


def _methods(node: ast.expr, receivers: set[str]) -> list[ast.Attribute]:
    """``log.info`` itself, or both branches of ``(log.warning if c else log.info)``."""
    if isinstance(node, ast.Attribute) and ast.unparse(node.value) in receivers:
        return [node]
    if isinstance(node, ast.IfExp):
        body, orelse = _methods(node.body, receivers), _methods(node.orelse, receivers)
        if body and orelse:
            return body + orelse
    return []


def _local_functions(tree: ast.AST) -> set[str]:
    return {
        node.name
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    }


def _as_call(method: ast.Attribute, site: ast.Call, args: list[ast.expr]) -> ast.Call:
    call = ast.Call(func=method, args=args, keywords=site.keywords)
    return ast.copy_location(call, site)


def log_calls(tree: ast.AST, receivers: set[str]) -> list[ast.Call]:
    """Every method call on an expression that holds a payments ``Logger``.

    Two indirect forms are read as the calls they make: a conditional choice of the method,
    ``(log.warning if c else log.info)(action, ...)`` (one call per branch), and a method handed
    to a function of the same module first, ``_emit(log.info, action, ...)``, the arguments
    after it being the call's. Any other way to take a method out is
    :func:`escaped_methods`.
    """
    local = _local_functions(tree)
    found: list[ast.Call] = []
    for call in calls(tree):
        chosen = _methods(call.func, receivers)
        if chosen:
            found.extend(_as_call(method, call, call.args) for method in chosen)
        elif dotted(call.func) in local and call.args:
            forwarded = _methods(call.args[0], receivers)
            found.extend(_as_call(method, call, call.args[1:]) for method in forwarded)
    return found


def unrecognised_calls(tree: ast.AST, receivers: set[str]) -> list[ast.Call]:
    """``x.info(...)`` and the like on something not known to be a payments ``Logger``."""
    return [
        call
        for call in calls(tree)
        if isinstance(call.func, ast.Attribute)
        and call.func.attr in _UNAMBIGUOUS
        and _receiver(call) not in receivers
    ]


def call_problems_static(call: ast.Call) -> list[str]:
    problems: list[str] = []
    if not call.args:
        problems.append("no action")
    elif isinstance(call.args[0], ast.Constant):
        action = call.args[0].value
        if not isinstance(action, str) or not _ACTION.fullmatch(action):
            problems.append(f"action {action!r} is not a safe token")
    method = call.func.attr if isinstance(call.func, ast.Attribute) else ""
    if method not in _LOGGER_API:
        problems.append(f"{method}() is not part of payments.observability.Logger")
    names = {kw.arg for kw in call.keywords if kw.arg is not None} - _NOT_FIELDS
    unknown = sorted(names - ALLOWED_FIELDS)
    if unknown:
        problems.append(f"fields outside the allowlist {unknown}")
    return problems


def _is_logger_factory(node: ast.AST) -> bool:
    return isinstance(node, ast.Call) and (dotted(node.func) or "").endswith("get_logger")


def _is_logger_type(annotation: ast.expr | None) -> bool:
    return annotation is not None and ast.unparse(annotation).split(".")[-1] == "Logger"


def logger_receivers(tree: ast.AST) -> set[str]:
    """Every expression of the module that holds a :class:`payments.observability.Logger`.

    ``log = get_logger(...)``, ``get_logger(...)`` used in place, a parameter or attribute
    annotated ``Logger``, and anything assigned from one of those (``self._log = logger``).
    """
    found: set[str] = set()
    assignments: list[ast.Assign] = []
    for node in ast.walk(tree):
        if _is_logger_factory(node):
            found.add(ast.unparse(node))
        if isinstance(node, ast.arg) and _is_logger_type(node.annotation):
            found.add(node.arg)
        elif isinstance(node, ast.AnnAssign) and (
            _is_logger_type(node.annotation)
            or (node.value is not None and _is_logger_factory(node.value))
        ):
            found.add(ast.unparse(node.target))
        elif isinstance(node, ast.Assign):
            assignments.append(node)
    grown = True
    while grown:
        grown = False
        for node in assignments:
            if _is_logger_factory(node.value) or ast.unparse(node.value) in found:
                for target in map(ast.unparse, node.targets):
                    grown |= target not in found
                    found.add(target)
    return found


def imports_logger(tree: ast.AST) -> bool:
    return any(
        isinstance(node, ast.ImportFrom)
        and node.module == _OBSERVABILITY
        and any(alias.name in {"get_logger", "Logger"} for alias in node.names)
        for node in ast.walk(tree)
    )


def coverage_problems(tree: ast.AST) -> list[str]:
    """Where the scan would be blind: a logger it does not know or does not see used.

    * a module that imports the logger from observability holds it somewhere visible;
    * a module that holds a logger calls it at least once;
    * no ``debug``/``info``/``warning`` call goes to a receiver the scan does not know;
    * no method of a logger leaves the call it belongs to (see :func:`escaped_methods`).
    """
    receivers = logger_receivers(tree)
    problems: list[str] = []
    if imports_logger(tree) and not receivers:
        problems.append("imports the logger but no receiver of it is recognised")
    if receivers and not log_calls(tree, receivers):
        problems.append(f"holds a logger ({', '.join(sorted(receivers))}) but never calls it")
    problems.extend(
        f"line {call.lineno}: {ast.unparse(call.func)}() goes to something not recognised "
        "as a payments Logger"
        for call in unrecognised_calls(tree, receivers)
    )
    problems.extend(
        f"line {line}: {what} hides log calls from the scan"
        for line, what in escaped_methods(tree, receivers)
    )
    return problems


def escaped_methods(tree: ast.AST, receivers: set[str]) -> list[tuple[int, str]]:
    """Logger methods taken anywhere but as the function of a call.

    ``fn = log.info; fn(...)``, ``functools.partial(log.info, ...)``, ``getattr(log, name)``
    and ``log._logger`` all reach the logging machinery through a name the scan cannot follow,
    so the fields of those calls would go unchecked.
    """
    local = _local_functions(tree)
    called = {
        id(method)
        for call in calls(tree)
        for method in [
            *_methods(call.func, receivers),
            *(
                _methods(call.args[0], receivers)
                if dotted(call.func) in local and call.args
                else []
            ),
        ]
    }

    def escapes(node: ast.AST) -> bool:
        if isinstance(node, ast.Attribute):
            return id(node) not in called and ast.unparse(node.value) in receivers
        return (
            isinstance(node, ast.Call)
            and dotted(node.func) in {"getattr", "vars"}
            and bool(node.args)
            and ast.unparse(node.args[0]) in receivers
        )

    found = {
        (node.lineno, ast.unparse(node))
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute | ast.Call) and escapes(node)
    }
    return sorted(found)


def stdlib_logging(tree: ast.AST) -> list[tuple[int, str]]:
    """Places that would log around :mod:`payments.observability`."""
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend(
                (node.lineno, f"import {alias.name}")
                for alias in node.names
                if alias.name.split(".")[0] == "logging"
            )
        elif isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "logging":
            found.append((node.lineno, f"from {node.module} import"))
        elif isinstance(node, ast.Attribute) and (name := dotted(node)) in _STDLIB:
            found.append((node.lineno, str(name)))
    return sorted(found)


def service_files() -> list[Path]:
    observability = Path(logguard.SERVICE_ROOTS[0]) / "observability.py"
    files = python_files("src", "mock")
    return [path for path in files if path != observability and "tests" not in path.parts]


@pytest.mark.case("SEC-08")
def test_service_log_calls_use_allowed_fields_only() -> None:
    problems: list[str] = []
    seen = 0
    for path in service_files():
        tree = parse(path)
        for call in log_calls(tree, logger_receivers(tree)):
            seen += 1
            problems.extend(
                f"{relative(path)}:{call.lineno}: {problem}"
                for problem in call_problems_static(call)
            )

    assert problems == []
    assert seen  # the coverage test below proves no logger is missing


@pytest.mark.case("SEC-08")
def test_the_scan_sees_every_logger_of_the_service() -> None:
    problems = [
        f"{relative(path)}: {problem}"
        for path in service_files()
        for problem in coverage_problems(parse(path))
    ]
    importing = [path for path in service_files() if imports_logger(parse(path))]

    assert problems == []
    assert importing  # the check above ran over real modules


@pytest.mark.case("SEC-08")
def test_service_logs_only_through_observability() -> None:
    found = [
        f"{relative(path)}:{line}: {what}"
        for path in service_files()
        for line, what in stdlib_logging(parse(path))
    ]

    assert found == []


_RECEIVERS: Final = {"log", "logger", "self._log"}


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
        ("self._log.info('outbox.listen_connected', component='listen')", []),
        ("self._log.warning('x', url=u)", ["fields outside the allowlist ['url']"]),
        ("logger.exception('x')", ["exception() is not part of payments.observability.Logger"]),
        ("log.critical('x')", ["critical() is not part of payments.observability.Logger"]),
        ("log.msg('x')", ["msg() is not part of payments.observability.Logger"]),
        (
            "log.log(20, 'x', body=b)",
            [
                "action 20 is not a safe token",
                "log() is not part of payments.observability.Logger",
                "fields outside the allowlist ['body']",
            ],
        ),
    ],
)
def test_static_check(source: str, expected: list[str]) -> None:
    [call] = log_calls(ast.parse(source), _RECEIVERS)

    assert call_problems_static(call) == expected


def test_indirect_calls_are_checked_like_direct_ones() -> None:
    source = (
        "def _emit(method, action, **fields): ...\n"
        "(log.warning if bad else log.info)('x.y', body=b)\n"
        "_emit(log.info, 'x.z', webhook_url=u, count=1)\n"
        "functools.partial(log.info, 'x.w', body=b)\n"
    )
    found = [
        (call.lineno, problem)
        for call in log_calls(ast.parse(source), _RECEIVERS)
        for problem in call_problems_static(call)
    ]

    assert found == [
        (2, "fields outside the allowlist ['body']"),
        (2, "fields outside the allowlist ['body']"),
        (3, "fields outside the allowlist ['webhook_url']"),
    ]


def test_only_logger_receivers_are_checked() -> None:
    source = (
        "task.exception()\n"
        "future.exception()\n"
        "math.log(2)\n"
        "parser.error('bad option')\n"
        "self._log.info('x')\n"
        "self.sinks[0].warning('x')\n"
        "console.info('x')\n"
        "log.error('x')\n"
        "items.log\n"
        "print('x')\n"
    )
    tree = ast.parse(source)

    assert [call.lineno for call in log_calls(tree, _RECEIVERS)] == [5, 8]
    assert [call.lineno for call in unrecognised_calls(tree, _RECEIVERS)] == [6, 7]


def test_logger_receivers() -> None:
    source = (
        "log = get_logger('a')\n"
        "class C:\n"
        "    _other: observability.Logger\n"
        "    def __init__(self, logger: Logger = log) -> None:\n"
        "        self._log = logger\n"
        "        self.copy = self._log\n"
        "        self.name = 'x'\n"
        "get_logger('x').error('y')\n"
        "typed: Logger = get_logger('b')\n"
    )

    assert logger_receivers(ast.parse(source)) == {
        "log",
        "logger",
        "self._log",
        "self.copy",
        "_other",
        "get_logger('a')",
        "get_logger('b')",
        "get_logger('x')",
        "typed",
    }


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (
            "from payments.observability import Logger, get_logger\n"
            "log = get_logger('a')\n"
            "class C:\n"
            "    def __init__(self, logger: Logger = log) -> None:\n"
            "        self._log = logger\n"
            "    def f(self) -> None:\n"
            "        self._log.info('x')\n",
            [],
        ),
        (
            "from payments.observability import get_logger\n",
            ["imports the logger but no receiver of it is recognised"],
        ),
        (
            "from payments.observability import get_logger\nlog = get_logger('a')\n",
            ["holds a logger (get_logger('a'), log) but never calls it"],
        ),
        (
            "log = get_logger('a')\nlog.info('x')\nconsole.info('y')\n",
            ["line 3: console.info() goes to something not recognised as a payments Logger"],
        ),
        (
            "import math\nimport argparse\nparser = argparse.ArgumentParser()\n"
            "parser.error('x')\ntask.exception()\nfuture.exception()\nmath.log(2)\n",
            [],
        ),
        (
            "log = get_logger('a')\nlog.info('x')\nfn = log.info\nfn('y', body=b)\n",
            ["line 3: log.info hides log calls from the scan"],
        ),
        (
            "log = get_logger('a')\nlog.info('x')\nemit = functools.partial(log.warning, 'x')\n",
            ["line 3: log.warning hides log calls from the scan"],
        ),
        (
            "log = get_logger('a')\nlog.info('x')\ngetattr(log, 'info')('y', body=b)\n",
            ["line 3: getattr(log, 'info') hides log calls from the scan"],
        ),
        (
            "log = get_logger('a')\nlog.info('x')\nlog._logger.info('y', extra={'body': b})\n",
            [
                "line 3: log._logger.info() goes to something not recognised as a payments Logger",
                "line 3: log._logger hides log calls from the scan",
            ],
        ),
        (
            "class C:\n    def __init__(self, logger: Logger) -> None:\n"
            "        self._log = logger\n        self._log.info('x')\n"
            "        handlers = [self._log.error]\n",
            ["line 5: self._log.error hides log calls from the scan"],
        ),
        (
            "log = get_logger('a')\n"
            "def _emit(method, action, **fields): ...\n"
            "(log.warning if bad else log.info)('x', count=1)\n"
            "_emit(log.info, 'y', count=2)\n",
            [],
        ),
    ],
    ids=[
        "clean",
        "unrecognised",
        "never-called",
        "unknown-receiver",
        "no-logger",
        "alias",
        "partial",
        "getattr",
        "inner-logger",
        "bound-method-in-a-list",
        "conditional-and-forwarded",
    ],
)
def test_scan_blind_spots(source: str, expected: list[str]) -> None:
    assert coverage_problems(ast.parse(source)) == expected


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import logging\n", [(1, "import logging")]),
        ("import logging.handlers as h\n", [(1, "import logging.handlers")]),
        ("from logging import getLogger\n", [(1, "from logging import")]),
        ("x = logging.getLogger(__name__)\n", [(1, "logging.getLogger")]),
        ("logging.warning('x')\n", [(1, "logging.warning")]),
        ("logging.shutdown()\n", [(1, "logging.shutdown")]),
        ("from payments.observability import get_logger\nlog = get_logger('a')\n", []),
        ("logging_level = 1\n", []),
    ],
)
def test_stdlib_logging_scanner(source: str, expected: list[tuple[int, str]]) -> None:
    assert stdlib_logging(ast.parse(source)) == expected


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
