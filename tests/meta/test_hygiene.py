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
_PRAGMA: Final = re.compile(r"pragma:\s*no\s*(cover|branch)", re.IGNORECASE)
_RERUN: Final = ("rerun", "flaky", "pytest-retry")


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


def pragmas(source: str) -> list[int]:
    tokens = tokenize.generate_tokens(io.StringIO(source).readline)
    return [
        token.start[0]
        for token in tokens
        if token.type == tokenize.COMMENT and _PRAGMA.search(token.string)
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


def test_pragma_scanner() -> None:
    source = (
        "x = 1  # pragma: no cover\n"
        "if x:  # PRAGMA:  no branch\n"
        "    y = 'pragma: no cover'\n"
        "# a pragma for something else\n"
    )

    assert pragmas(source) == [1, 2]


def test_scanners_see_the_real_files() -> None:
    # The file lists start at the repository root and contain this very module.
    assert Path(__file__).resolve() in python_files("tests")
    assert (ROOT / "src" / "payments" / "observability.py") in python_files("src")
    assert all(".venv" not in path.parts for path in python_files())
