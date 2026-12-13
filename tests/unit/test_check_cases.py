"""The DB-04 cases cover every row of Appendix D as the spec states it, no more, no less.

The appendix is parsed from ``docs/payments-spec-v1.2.md`` itself, so a CHECK added to the
spec without a case fails here before anyone runs the integration suite. The live catalog is
compared with the same list in ``tests/integration/test_db_checks.py``.
"""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

import pytest

from tests.integration.check_cases import (
    CHECK_CASES,
    TYPE_CASES,
    VALID_STATES,
    Envelope,
    Fresh,
    pending_payment,
    process_task,
    resolve,
)
from tests.integration.pg import API_ROLE, WORKER_ROLE

pytestmark = [pytest.mark.unit, pytest.mark.case("DB-04")]

SPEC = Path(__file__).resolve().parents[2] / "docs" / "payments-spec-v1.2.md"
APPENDIX_HEADING = "## Приложение D. CHECK-ограничения"
_TABLE_RE = re.compile(r"^\*\*`(\w+)`\*\*$")
_CHECK_RE = re.compile(r"^(ck_\w+)\s+CHECK\b")


def appendix_d(text: str) -> list[tuple[str, str]]:
    """``(table, constraint)`` for every CHECK line of Appendix D, in the order written."""
    _, found, rest = text.partition(f"\n{APPENDIX_HEADING}\n")
    assert found, "Appendix D is missing from the spec"
    section = rest.split("\n## ", 1)[0]
    rows: list[tuple[str, str]] = []
    table: str | None = None
    for line in section.splitlines():
        if heading := _TABLE_RE.match(line.strip()):
            table = heading.group(1)
        elif check := _CHECK_RE.match(line):
            assert table is not None, f"{check.group(1)} before a table heading"
            rows.append((table, check.group(1)))
    return rows


@pytest.fixture(scope="module")
def spec_rows() -> list[tuple[str, str]]:
    return appendix_d(SPEC.read_text(encoding="utf-8"))


def test_appendix_is_parsed(spec_rows: list[tuple[str, str]]) -> None:
    tables = Counter(table for table, _ in spec_rows)
    assert tables == {"payments": 21, "outbox": 8}
    assert len(set(spec_rows)) == len(spec_rows)


def test_every_appendix_row_has_a_case(spec_rows: list[tuple[str, str]]) -> None:
    covered = {(case.table, case.constraint) for case in CHECK_CASES}
    assert sorted(set(spec_rows) - covered) == []
    assert sorted(covered - set(spec_rows)) == []


def test_case_ids_are_unique() -> None:
    ids = [case.id for case in CHECK_CASES] + [case.id for case in TYPE_CASES]
    assert [i for i, n in Counter(ids).items() if n > 1] == []


def test_every_writer_role_is_exercised() -> None:
    """T1 rows come from the API, transitions and later tasks from the worker (§2.2)."""
    writers = {(case.table, case.op, case.writer) for case in CHECK_CASES}
    assert {(table, writer) for table, _, writer in writers} == {
        ("payments", API_ROLE),
        ("payments", WORKER_ROLE),
        ("outbox", API_ROLE),
        ("outbox", WORKER_ROLE),
    }
    # The API holds no UPDATE privilege: an UPDATE case as the API would test the privilege.
    assert all(case.writer == WORKER_ROLE for case in CHECK_CASES if case.op == "update")


def test_parser_reads_tables_and_ignores_prose() -> None:
    text = (
        "intro\n"
        f"{APPENDIX_HEADING}\n\n"
        "ck_x CHECK in prose is not a row\n"
        "**`a`**\n\n```sql\nck_one CHECK (x > 0)\nck_two   CHECK (y)\n```\n"
        "**`b`**\n```sql\nck_three CHECK (z)\n                ck_cont AND more\n```\n"
        "## Next\nck_after CHECK (w)\n"
    )
    with pytest.raises(AssertionError, match="before a table heading"):
        appendix_d(text)
    assert appendix_d(text.replace("ck_x CHECK", "ck_x is")) == [
        ("a", "ck_one"),
        ("a", "ck_two"),
        ("b", "ck_three"),
    ]


def test_parser_requires_the_appendix() -> None:
    with pytest.raises(AssertionError, match="missing"):
        appendix_d("## Приложение C\n")


def test_resolve_draws_fresh_ids_and_builds_envelopes() -> None:
    row = resolve({**process_task("m", "p"), "kind": "webhook.send", "lease_token": Fresh()})
    assert row["payload"] == (
        '{"message_id": "m", "payment_id": "p", "kind": "webhook.send", "attempt": 1}'
    )
    assert row["lease_token"] is not None
    assert len(row["lease_token"]) == 36
    update = resolve(
        {"payload": Envelope({"attempt": 2})},
        {"id": "m", "payment_id": "p", "kind": "payment.process", "attempt": "1"},
    )
    assert update == {
        "payload": '{"message_id": "m", "payment_id": "p", "kind": "payment.process", "attempt": 2}'
    }


def test_valid_states_and_t1_rows_have_no_placeholders_left() -> None:
    for state in (pending_payment("p"), process_task("m", "p"), *VALID_STATES.values()):
        resolved = resolve(state)
        assert all(value is None or isinstance(value, str) for value in resolved.values())
