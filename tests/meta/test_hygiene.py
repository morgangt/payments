"""Nothing in the code base hides a failing or uncovered branch (test plan §9.1, §9.3).

* no skip or xfail of any kind: a mandatory scenario that does not run is a missing scenario;
* no coverage pragmas and no exclusions in the coverage configuration;
* no automatic re-run of failed tests, ``xfail`` would be strict anyway, markers are strict.

The checks read the syntax tree and the comment tokens, not raw text, so the names quoted in
this file do not trip them.
"""

from __future__ import annotations

import ast
import io
import re
import tokenize
import tomllib
from pathlib import Path
from typing import Any, Final

import pytest
from coverage.config import DEFAULT_EXCLUDE, DEFAULT_PARTIAL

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


def pragmas(source: str) -> list[int]:
    tokens = tokenize.generate_tokens(io.StringIO(source).readline)
    return [
        token.start[0]
        for token in tokens
        if token.type == tokenize.COMMENT
        and any(pattern.search(token.string) for pattern in PRAGMAS)
    ]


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
    found = [
        f"{relative(path)}:{line}"
        for path in python_files()
        for line in pragmas(path.read_text(encoding="utf-8"))
    ]

    assert found == []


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
def test_pragma_scanner_matches_every_spelling_coverage_accepts(comment: str) -> None:
    assert pragmas(f"x = 1\nif x:  {comment}\n    y = 2\n") == [2]


def test_pragma_scanner_ignores_strings_and_other_pragmas() -> None:
    source = "y = 'pragma: no cover'\n# a pragma for something else\nz = 1  # pragma: no mutate\n"

    assert pragmas(source) == []
    assert len(PRAGMAS) == 2  # coverage still ships both patterns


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
