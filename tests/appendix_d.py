"""Appendix D of the spec, read from ``docs/payments-spec-v1.2.md`` itself.

The one parser of the appendix: the DB-04 case list (``tests/unit/test_check_cases.py``) and
the migration check (``tests/unit/test_migrations.py``) both read the CHECKs from here, so a
row added to or changed in the spec reaches both at once and no copy can drift.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Final, NamedTuple

SPEC: Final = Path(__file__).resolve().parent.parent / "docs" / "payments-spec-v1.2.md"
APPENDIX_HEADING: Final = "## Приложение D. CHECK-ограничения"
_TABLE_RE: Final = re.compile(r"^\*\*`(\w+)`\*\*$")
_CHECK_RE: Final = re.compile(r"^(ck_\w+)\s+CHECK\b(.*)$")


class Check(NamedTuple):
    table: str
    name: str
    expression: str


def _logical_lines(section: str) -> list[str]:
    """Lines of the section with indented continuation lines joined to the line above."""
    lines: list[str] = []
    for line in section.splitlines():
        if lines and line[:1].isspace() and line.strip():
            lines[-1] = f"{lines[-1]} {line.strip()}"
        else:
            lines.append(line)
    return lines


def parse(text: str) -> list[Check]:
    """Every CHECK of Appendix D, in the order written; the expression without ``CHECK (…)``."""
    _, found, rest = text.partition(f"\n{APPENDIX_HEADING}\n")
    assert found, "Appendix D is missing from the spec"
    section = rest.split("\n## ", 1)[0]
    rows: list[Check] = []
    table: str | None = None
    for line in _logical_lines(section):
        if heading := _TABLE_RE.match(line.strip()):
            table = heading.group(1)
        elif check := _CHECK_RE.match(line):
            name, body = check.group(1), check.group(2).strip()
            assert table is not None, f"{name} before a table heading"
            assert body.startswith("(") and body.endswith(")"), f"{name}: CHECK without (…)"
            rows.append(Check(table, name, body[1:-1].strip()))
    seen = [(row.table, row.name) for row in rows]
    assert len(set(seen)) == len(seen), "a CHECK is listed twice"
    return rows


def spec_checks() -> list[Check]:
    return parse(SPEC.read_text(encoding="utf-8"))
