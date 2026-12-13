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
    """Lines of the section with indented continuation lines joined to the line above.

    An indented line that is itself a CHECK row is an error, not a continuation: joined, it
    would hide inside the expression of the row above.
    """
    lines: list[str] = []
    for line in section.splitlines():
        if lines and line[:1].isspace() and line.strip():
            assert not _CHECK_RE.match(line.strip()), f"indented CHECK row: {line.strip()}"
            lines[-1] = f"{lines[-1]} {line.strip()}"
        else:
            lines.append(line)
    return lines


def _escape_prefix(body: str, quote: int) -> bool:
    """The ``'`` at ``quote`` opens an ``E'…'`` literal: an ``E`` that is a word of its own."""
    before = body[max(quote - 2, 0) : quote]
    return before[-1:] in {"e", "E"} and not (before[:-1].isalnum() or before[:-1] == "_")


def _expression(name: str, body: str) -> str:
    """The inside of ``(…)`` when the parenthesis opening ``body`` closes at its very end.

    A depth scan, quotes skipped: ``(x) OR (y)`` starts and ends with a parenthesis, but the
    first one closes after ``x``. Only plain ``'…'`` literals are understood; the quoting
    the scan cannot follow (``E'…'`` escapes, ``$$…$$``, ``"…"`` identifiers) is an error
    rather than a miscount.
    """
    message = f"{name}: CHECK without (…) around all of it"
    assert body.startswith("("), message
    depth = 0
    quoted = False
    for i, char in enumerate(body):
        if not quoted and (char in '"$' or (char == "'" and _escape_prefix(body, i))):
            raise AssertionError(f"{name}: unsupported quoting at {body[max(i - 1, 0) :]!r}")
        if char == "'":
            quoted = not quoted
        elif not quoted and char in "()":
            depth += 1 if char == "(" else -1
            if depth == 0:
                assert i == len(body) - 1, message
                return body[1:-1].strip()
    raise AssertionError(message)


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
            rows.append(Check(table, name, _expression(name, body)))
    seen = [(row.table, row.name) for row in rows]
    assert len(set(seen)) == len(seen), "a CHECK is listed twice"
    return rows


def spec_checks() -> list[Check]:
    return parse(SPEC.read_text(encoding="utf-8"))
