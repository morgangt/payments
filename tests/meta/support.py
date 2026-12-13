"""Source scanning shared by the meta-checks of the test suite itself (test plan §9.0, P2)."""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path
from typing import Final

ROOT: Final = Path(__file__).resolve().parents[2]
# Everything that is ours and written in Python: the service, its tests, the mock, the tools
# and the migrations.
SOURCE_DIRS: Final = ("src", "tests", "mock", "tools", "migrations")


def python_files(*dirs: str) -> list[Path]:
    files = [
        path
        for name in dirs or SOURCE_DIRS
        for path in (ROOT / name).rglob("*.py")
        if ".venv" not in path.parts and "__pycache__" not in path.parts
    ]
    return sorted(files)


def parse(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def dotted(node: ast.expr) -> str | None:
    """``pytest.mark.skip`` for the attribute chain of that name, ``None`` for anything else."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    parts.append(node.id)
    return ".".join(reversed(parts))


def calls(tree: ast.AST) -> Iterator[ast.Call]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            yield node


def relative(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()
