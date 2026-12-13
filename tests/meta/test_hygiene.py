"""Nothing in the code base hides a failing or uncovered branch (test plan §9.1, §9.3).

* no skip or xfail of any kind: a mandatory scenario that does not run is a missing scenario;
* no coverage pragmas and no exclusions in the coverage configuration;
* no automatic re-run of failed tests, ``xfail`` would be strict anyway, markers are strict.

The checks read the syntax tree and the comment tokens, so the names quoted in this file do
not trip them. The one exception is the code coverage measures: coverage matches its pragma
patterns against raw lines, a string included, so those files are read the same way.

mutmut's run leaves this module out (``[tool.mutmut]``): in its copy a critical module holds
every mutant side by side, so a scan of ``src/`` there would judge all of them at once.
"""

from __future__ import annotations

import ast
import io
import os
import re
import shlex
import tokenize
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final

import pytest
from coverage.config import DEFAULT_EXCLUDE, DEFAULT_PARTIAL

from payments.tools.mutation_gate import SELECTION_ENV, ignored_modules
from tests import barriers
from tests.meta.support import ROOT, dotted, parse, python_files, relative

pytestmark = pytest.mark.unit

SKIP_NAMES: Final = frozenset(
    {
        "pytest.skip",
        "pytest.xfail",
        "pytest.importorskip",
        "pytest.mark.skip",
        "pytest.mark.skipif",
        "pytest.mark.xfail",
        "mark.skip",
        "mark.skipif",
        "mark.xfail",
        "unittest.skip",
        "unittest.skipIf",
        "unittest.skipUnless",
        "unittest.expectedFailure",
        "unittest.SkipTest",
        "SkipTest",
    }
)
_SKIP_IMPORTS: Final = frozenset(
    {"skip", "xfail", "importorskip", "skipIf", "skipUnless", "expectedFailure", "SkipTest"}
)
# Coverage's own default patterns: the colon is optional and "nocover" counts too. Matched
# without regard to case, which only widens what is forbidden.
PRAGMAS: Final = tuple(
    re.compile(pattern, re.IGNORECASE)
    for pattern in (*DEFAULT_EXCLUDE, *DEFAULT_PARTIAL)
    if "pragma" in pattern.lower()
)
_RERUN: Final = ("rerun", "flaky", "pytest-retry")
# Ways to keep a test from being collected at all, which no skip report would ever show.
HIDING_NAMES: Final = frozenset({"__test__", "collect_ignore", "collect_ignore_glob"})
_HIDING_OPTIONS: Final = ("--ignore", "--deselect", "--continue-on-collection-errors")
_COLLECTION_SETTINGS: Final = (
    "norecursedirs",
    "python_files",
    "python_classes",
    "python_functions",
)


def skips(tree: ast.AST) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute | ast.Name):
            name = dotted(node)
            if name in SKIP_NAMES:
                found.append((node.lineno, name))
        elif isinstance(node, ast.ImportFrom) and node.module in {"pytest", "unittest"}:
            found.extend(
                (node.lineno, f"{node.module}.{alias.name}")
                for alias in node.names
                if alias.name in _SKIP_IMPORTS
            )
    # `pytest.mark.skip` also contains the chain `pytest.mark`; report each place once.
    return sorted(set(found))


def hiding_names(tree: ast.AST) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in HIDING_NAMES:
            found.append((node.lineno, node.id))
        elif isinstance(node, ast.Attribute) and node.attr in HIDING_NAMES:
            found.append((node.lineno, node.attr))
        elif isinstance(node, ast.Call) and dotted(node.func) == "setattr" and len(node.args) > 1:
            name = node.args[1]
            if isinstance(name, ast.Constant) and name.value in HIDING_NAMES:
                found.append((node.lineno, str(name.value)))
    return sorted(found)


def _pragma(text: str) -> bool:
    return any(pattern.search(text) for pattern in PRAGMAS)


def pragmas(source: str, *, measured: bool) -> list[int]:
    """Lines carrying a coverage pragma.

    In a ``measured`` file (under the coverage source) every raw line counts, exactly as
    coverage reads it: ``y = "# pragma: no cover"`` excludes its line too. Elsewhere only
    comments count, so tests may quote the pragmas in strings.
    """
    if measured:
        return [number for number, line in enumerate(source.split("\n"), 1) if _pragma(line)]
    tokens = tokenize.generate_tokens(io.StringIO(source).readline)
    return [
        token.start[0]
        for token in tokens
        if token.type == tokenize.COMMENT and _pragma(token.string)
    ]


def is_measured(path: Path) -> bool:
    sources = pyproject()["tool"]["coverage"]["run"]["source"]
    return any(path.is_relative_to(ROOT / source) for source in sources)


def pyproject() -> dict[str, Any]:
    with (ROOT / "pyproject.toml").open("rb") as file:
        return tomllib.load(file)


def test_no_skip_or_xfail_anywhere() -> None:
    files = python_files()
    found = [
        f"{relative(path)}:{line}: {name}" for path in files for line, name in skips(parse(path))
    ]

    assert found == []
    assert len(files) > 100


def test_no_coverage_pragmas_anywhere() -> None:
    files = python_files()
    found = [
        f"{relative(path)}:{line}"
        for path in files
        for line in pragmas(path.read_text(encoding="utf-8"), measured=is_measured(path))
    ]

    assert found == []
    assert len([path for path in files if is_measured(path)]) > 30


def test_no_test_is_hidden_from_collection() -> None:
    options = pyproject()["tool"]["pytest"]["ini_options"]
    found = [
        f"{relative(path)}:{line}: {name}"
        for path in python_files("tests")
        for line, name in hiding_names(parse(path))
    ]

    assert found == []
    assert options["testpaths"] == ["tests"]
    assert not [opt for opt in options["addopts"] if opt.startswith(_HIDING_OPTIONS)]
    assert not [key for key in _COLLECTION_SETTINGS if key in options]


# pytest's own defaults of the collection settings, which nothing may override.
_DEFAULT_COLLECTION: Final = {
    "python_files": ["test_*.py", "*_test.py"],
    "python_classes": ["Test"],
    "python_functions": ["test"],
    "norecursedirs": [
        "*.egg",
        ".*",
        "_darcs",
        "build",
        "CVS",
        "dist",
        "node_modules",
        "venv",
        "{arch}",
    ],
}


def _allowed_ignores(env: Mapping[str, str]) -> list[list[str] | None]:
    """``--ignore`` values a run may have: none, or in mutmut's run exactly its own.

    mutmut runs the ``qa unit`` selection of ``[tool.mutmut]``, which leaves a few test modules
    out by name (the mutation gate checks they are only test modules); ``qa mutation`` marks
    those runs with ``MUTATION_GATE_SELECTION=1``. Any other ignore, or one in a normal run,
    still fails.
    """
    allowed: list[list[str] | None] = [None, []]
    if env.get(SELECTION_ENV) == "1":
        selection = pyproject()["tool"]["mutmut"]["pytest_add_cli_args_test_selection"]
        allowed.append(ignored_modules(selection))
    return allowed


@pytest.mark.parametrize(
    ("env", "ignore", "accepted"),
    [
        ({}, None, True),
        ({}, ["tests/unit/test_mutation_gate.py"], False),
        ({SELECTION_ENV: "0"}, ["tests/unit/test_mutation_gate.py"], False),
        ({SELECTION_ENV: "1"}, ["tests/unit/test_mutation_gate.py"], False),
        ({SELECTION_ENV: "1"}, ["tests/unit/test_hygiene_other.py"], False),
        ({SELECTION_ENV: "1"}, None, True),
    ],
)
def test_only_mutmut_runs_may_leave_out_its_own_modules(
    env: dict[str, str], ignore: list[str] | None, accepted: bool
) -> None:
    assert (ignore in _allowed_ignores(env)) is accepted


def test_mutmut_run_accepts_exactly_the_configured_ignores() -> None:
    selection = pyproject()["tool"]["mutmut"]["pytest_add_cli_args_test_selection"]
    configured = ignored_modules(selection)
    assert configured
    assert configured in _allowed_ignores({SELECTION_ENV: "1"})
    assert configured not in _allowed_ignores({})
    assert configured[:-1] not in _allowed_ignores({SELECTION_ENV: "1"})


def test_this_run_collects_with_the_checked_configuration(pytestconfig: pytest.Config) -> None:
    """The checks above read pyproject.toml; this one reads what the running pytest uses.

    pytest takes the first of pytest.ini, .pytest.ini, pyproject.toml, tox.ini and setup.cfg
    it finds, and ``-o``, ``-c``, ``--ignore`` and the like may come from the command line or
    ``PYTEST_ADDOPTS``: any of them would bypass what pyproject.toml is checked for.
    """
    assert pytestconfig.inipath == ROOT / "pyproject.toml"
    assert pytestconfig.rootpath == ROOT
    for name in ("pytest.ini", ".pytest.ini"):
        assert not (ROOT / name).exists(), name
    for name, section in (("tox.ini", "[pytest]"), ("setup.cfg", "[tool:pytest]")):
        path = ROOT / name
        assert not path.exists() or section not in path.read_text(encoding="utf-8"), name
    for key, default in _DEFAULT_COLLECTION.items():
        assert pytestconfig.getini(key) == default, key
    assert pytestconfig.getoption("ignore") in _allowed_ignores(os.environ)
    assert not pytestconfig.getoption("ignore_glob")
    assert not pytestconfig.getoption("deselect")
    assert not pytestconfig.getoption("continue_on_collection_errors")


# Options that run a subset of the collected tests; from PYTEST_ADDOPTS nobody sees them.
_SELECTING_LONG: Final = (
    "--deselect",
    "--ignore",
    "--ignore-glob",
    "--lf",
    "--last-failed",
    "--ff",
    "--failed-first",
    "--sw",
    "--stepwise",
    "--sw-skip",
    "--stepwise-skip",
)
_SELECTING_SHORT: Final = frozenset("km")
_VALUE_SHORT: Final = frozenset("kmpcorW")  # the rest of the cluster is the option's value


def selecting_options(addopts: str) -> list[str]:
    """Options in a PYTEST_ADDOPTS value that narrow which tests run.

    ``-k``/``-m`` also inside a cluster (``-xk expr``, ``-mfast``) but not as the value of
    another short option (``-p mod``); long options also as ``--opt=value``.
    """
    found: list[str] = []
    for token in shlex.split(addopts):
        if token.startswith("--"):
            name = token.split("=", 1)[0]
            if name in _SELECTING_LONG:
                found.append(name)
        elif token.startswith("-"):
            for letter in token[1:]:
                if letter in _SELECTING_SHORT:
                    found.append(f"-{letter}")
                if letter in _VALUE_SHORT:
                    break
    return found


@pytest.mark.parametrize(
    ("addopts", "expected"),
    [
        ("", []),
        ("-x -q --tb=short -p no:randomly", []),
        ("-k 'not slow'", ["-k"]),
        ("-xk smoke", ["-k"]),
        ("-mfast", ["-m"]),
        ("-m unit --deselect tests/a.py::t", ["-m", "--deselect"]),
        ("--lf", ["--lf"]),
        ("--last-failed --sw", ["--last-failed", "--sw"]),
        (
            "--stepwise-skip --ignore=tests/unit --ignore-glob='*x*'",
            [
                "--stepwise-skip",
                "--ignore",
                "--ignore-glob",
            ],
        ),
        ("-p kafka -o markers=x", []),
        ("--keep-duplicates --last-failed-no-failures none", []),
    ],
)
def test_selecting_options(addopts: str, expected: list[str]) -> None:
    assert selecting_options(addopts) == expected


def test_this_run_is_not_narrowed_behind_the_scenes(pytestconfig: pytest.Config) -> None:
    """Selections from PYTEST_ADDOPTS are invisible in the command; --lf/--sw do nothing here.

    qa drops PYTEST_ADDOPTS from every step it runs; this catches a local run that would
    otherwise look complete (when this test is among the selected ones at all). ``--lf``,
    ``--ff`` and ``--sw`` need the cache, which pyproject.toml turns off (``-p
    no:cacheprovider``), so they cannot narrow a run wherever they come from.

    Limits: a test cannot catch what keeps it from running. ``-k``/``--deselect`` that drop
    this test, ``--co``/``--collect-only``, ``--setup-plan``/``--setup-only`` (no test body
    runs) and ``-x``/``--maxfail`` (stops before it) pass unnoticed here. Against those from
    the environment, qa drops PYTEST_ADDOPTS; on the command line they are in plain sight.
    """
    assert selecting_options(os.environ.get("PYTEST_ADDOPTS", "")) == []
    assert not pytestconfig.pluginmanager.has_plugin("cacheprovider")
    assert pytestconfig.pluginmanager.is_blocked("stepwise")
    assert getattr(pytestconfig, "cache", None) is None


def test_coverage_measures_everything() -> None:
    coverage = pyproject()["tool"]["coverage"]

    assert coverage["run"]["source"] == ["src/payments"]
    assert coverage["run"]["branch"] is True
    assert "omit" not in coverage["run"]
    assert "include" not in coverage["run"]
    for key in ("exclude_lines", "exclude_also", "partial_branches", "omit"):
        assert key not in coverage.get("report", {}), key
    # No second configuration file that coverage would read instead of pyproject.toml.
    assert not (ROOT / ".coveragerc").exists()
    for name in ("setup.cfg", "tox.ini"):
        path = ROOT / name
        assert not path.exists() or "coverage:" not in path.read_text(encoding="utf-8")


_IMPORT_CALLS = frozenset({"import_module", "__import__"})


def _imported_by_call(node: ast.Call) -> list[str]:
    """``importlib.import_module("x")`` / ``import_module("x")`` / ``__import__("x")``."""
    func = node.func
    name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
    if name not in _IMPORT_CALLS or not node.args:
        return []
    first = node.args[0]
    if isinstance(first, ast.Constant) and isinstance(first.value, str):
        return [first.value]
    return []


def imports_from_tests(tree: ast.Module) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            modules = [node.module or ""]
        elif isinstance(node, ast.Call):
            modules = _imported_by_call(node)
        else:
            continue
        found += [(node.lineno, name) for name in modules if name.split(".")[0] == "tests"]
    return found


def test_runtime_has_no_test_barriers() -> None:
    """Barriers and doubles exist only in test processes (test plan §9.2): the service and
    the mock never import from ``tests`` and never read the barrier variables."""
    names = (barriers.ADDRESS_ENV, barriers.ARMED_ENV, barriers.GATEWAY_MODE_ENV)
    files = python_files("src", "mock")
    found = [
        f"{relative(path)}:{line}: {name}"
        for path in files
        for line, name in imports_from_tests(parse(path))
    ]
    found += [
        f"{relative(path)}: {name}"
        for path in files
        for name in names
        if name in path.read_text(encoding="utf-8")
    ]

    assert found == []
    assert len(files) > 30
    sample = (
        "from tests.barriers import Point\n"
        "import tests\n"
        "importlib.import_module('tests.barriers')\n"
        "__import__('tests')\n"
        "import_module('testsuite')\n"
        "importlib.import_module(name)\n"
    )
    assert imports_from_tests(ast.parse(sample)) == [
        (1, "tests.barriers"),
        (2, "tests"),
        (3, "tests.barriers"),
        (4, "tests"),
    ]


def test_failed_tests_are_not_retried_and_markers_are_strict() -> None:
    data = pyproject()
    options = data["tool"]["pytest"]["ini_options"]
    addopts = " ".join(options["addopts"])
    dependencies = [
        *data["project"]["dependencies"],
        *(dep for group in data["dependency-groups"].values() for dep in group),
    ]

    assert options["xfail_strict"] is True
    assert "--strict-markers" in options["addopts"]
    assert not any(word in addopts for word in _RERUN)
    assert not [dep for dep in dependencies if any(word in dep for word in _RERUN)]


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import pytest\n@pytest.mark.skip\ndef test_a(): ...\n", [(2, "pytest.mark.skip")]),
        (
            "import pytest\n@pytest.mark.skipif(True, reason='x')\ndef t(): ...\n",
            [(2, "pytest.mark.skipif")],
        ),
        (
            "import pytest\npytestmark = pytest.mark.xfail(strict=True)\n",
            [(2, "pytest.mark.xfail")],
        ),
        ("import pytest\ndef t():\n    pytest.skip('later')\n", [(3, "pytest.skip")]),
        ("import pytest\nx = pytest.importorskip('aiohttp')\n", [(2, "pytest.importorskip")]),
        ("from pytest import mark\n@mark.xfail\ndef t(): ...\n", [(2, "mark.xfail")]),
        ("from pytest import skip as later\n", [(1, "pytest.skip")]),
        ("import unittest\n@unittest.skipIf(1, '')\ndef t(): ...\n", [(2, "unittest.skipIf")]),
        ("from unittest import SkipTest\n", [(1, "unittest.SkipTest")]),
        ("s = 'pytest.mark.skip'\n# pytest.skip()\n", []),
        ("import pytest\n@pytest.mark.slow\ndef t(): ...\n", []),
    ],
)
def test_skip_scanner(source: str, expected: list[tuple[int, str]]) -> None:
    assert skips(ast.parse(source)) == expected


@pytest.mark.parametrize(
    "comment",
    [
        "# pragma: no cover",
        "# pragma no cover",
        "#pragma nocover",
        "# pragma:no cover",
        "# PRAGMA: NO COVER",
        "# pragma: no branch",
        "# pragma no branch",
        "#PRAGMA NOBRANCH",
        "# x = 1  # pragma: no cover",
    ],
)
@pytest.mark.parametrize("measured", [True, False])
def test_pragma_scanner_matches_every_spelling_coverage_accepts(
    comment: str, measured: bool
) -> None:
    assert pragmas(f"x = 1\nif x:  {comment}\n    y = 2\n", measured=measured) == [2]


@pytest.mark.parametrize(
    "line",
    [
        'y = "# pragma: no cover"',
        'f"{x}#pragma no cover"',
        'def g(): "# pragma: no cover"; return 1',
        "z = '#PRAGMA NO BRANCH'",
    ],
)
def test_measured_code_is_read_like_coverage_reads_it(line: str) -> None:
    source = f"x = 1\n{line}\n"

    # Coverage excludes these lines although the pragma sits in a string.
    assert pragmas(source, measured=True) == [2]
    # Tests are not measured and may quote it.
    assert pragmas(source, measured=False) == []


@pytest.mark.parametrize("measured", [True, False])
def test_pragma_scanner_ignores_other_pragmas(measured: bool) -> None:
    source = (
        "y = 'pragma: no cover'\n"  # no "#": coverage does not match it either
        "# a pragma for something else\n"
        "z = 1  # pragma: no mutate\n"
    )

    assert pragmas(source, measured=measured) == []
    assert len(PRAGMAS) == 2  # coverage still ships both patterns


def test_only_the_coverage_source_is_measured() -> None:
    assert is_measured(ROOT / "src" / "payments" / "observability.py")
    assert not is_measured(Path(__file__).resolve())
    assert not is_measured(ROOT / "mock" / "webhook_mock" / "app.py")


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("class Helper:\n    __test__ = False\n", [(2, "__test__")]),
        ("def test_a(): ...\ntest_a.__test__ = False\n", [(2, "__test__")]),
        (
            "collect_ignore = ['x.py']\ncollect_ignore_glob = ['*']\n",
            [(1, "collect_ignore"), (2, "collect_ignore_glob")],
        ),
        ("setattr(Helper, '__test__', False)\n", [(1, "__test__")]),
        ("ignored = 1\nsetattr(a, 'b', 1)\n", []),
    ],
)
def test_hiding_scanner(source: str, expected: list[tuple[int, str]]) -> None:
    assert hiding_names(ast.parse(source)) == expected


def test_scanners_see_the_real_files() -> None:
    # The file lists start at the repository root and contain this very module.
    assert Path(__file__).resolve() in python_files("tests")
    assert (ROOT / "src" / "payments" / "observability.py") in python_files("src")
    assert all(".venv" not in path.parts for path in python_files())
