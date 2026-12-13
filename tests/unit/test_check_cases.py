"""The DB-04 cases cover every row of Appendix D as the spec states it, no more, no less.

The appendix is parsed from ``docs/payments-spec-v1.2.md`` itself, so a CHECK added to the
spec without a case fails here before anyone runs the integration suite. The live catalog is
compared with the same list in ``tests/integration/test_db_checks.py``.
"""

from __future__ import annotations

from collections import Counter

import pytest

from tests.appendix_d import APPENDIX_HEADING, Check, parse, spec_checks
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


def appendix_d(text: str) -> list[tuple[str, str]]:
    """``(table, constraint)`` for every CHECK line of Appendix D, in the order written."""
    return [(row.table, row.name) for row in parse(text)]


@pytest.fixture(scope="module")
def spec_rows() -> list[tuple[str, str]]:
    return [(row.table, row.name) for row in spec_checks()]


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


def test_parser_reads_every_check_line_up_to_the_next_section() -> None:
    """Table headings and CHECK lines count wherever they stand, in a fence or not: a CHECK
    line in prose is a row too (before any table heading it is an error), never skipped.
    Other lines and everything after the next ``##`` heading are ignored."""
    text = (
        "intro\n"
        f"{APPENDIX_HEADING}\n\n"
        "ck_x CHECK (in prose)\n"
        "**`a`**\n\n```sql\nck_one CHECK (x > 0)\nck_two   CHECK (y)\n```\n"
        "**`b`**\n```sql\nck_three CHECK ((z = 1)\n                AND w IN (2,3))\n```\n"
        "## Next\nck_after CHECK (w)\n"
    )
    with pytest.raises(AssertionError, match="before a table heading"):
        appendix_d(text)
    assert parse(text.replace("ck_x CHECK", "ck_x is")) == [
        Check("a", "ck_one", "x > 0"),
        Check("a", "ck_two", "y"),
        Check("b", "ck_three", "(z = 1) AND w IN (2,3)"),
    ]


def test_parser_joins_the_spec_rows_written_on_two_lines() -> None:
    """``ck_payload_ids`` spans two lines in the spec: one row, the whole expression."""
    (row,) = [row for row in spec_checks() if row.name == "ck_payload_ids"]
    assert row.table == "outbox"
    assert row.expression.startswith("(payload->>'message_id')::uuid = id AND")
    assert row.expression.endswith("AND (payload->>'attempt')::int = attempt")


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ("ck_one CHECK (x)\nck_one CHECK (y)\n", "listed twice"),
        ("ck_one CHECK x > 0\n", "without"),
        ("ck_one CHECK (x) OR y\n", "without"),
        ("ck_one CHECK (x) OR (y)\n", "without"),
        ("ck_one CHECK ((x) OR (y)\n", "without"),
        ("ck_one CHECK (x)\n  ck_two CHECK (y)\n", "indented CHECK row: ck_two CHECK"),
        ("ck_one CHECK (x\n  ck_two CHECK (y))\n", "indented CHECK row"),
        ("ck_one CHECK (x = E'\\'(')\n", "unsupported quoting at \"E'"),
        ("ck_one CHECK (x = e'(')\n", "unsupported quoting"),
        ("ck_one CHECK (x = $$)$$)\n", "unsupported quoting"),
        ("ck_one CHECK (x = $q$($q$)\n", "unsupported quoting"),
        ('ck_one CHECK ("a(b" > 0)\n', "unsupported quoting"),
    ],
    ids=[
        "duplicate",
        "no-parentheses",
        "unclosed",
        "two-groups",
        "unbalanced",
        "indented-row",
        "indented-row-inside",
        "escape-string",
        "escape-string-lowercase",
        "dollar-quoted",
        "dollar-quoted-tag",
        "quoted-identifier",
    ],
)
def test_parser_rejects_malformed_rows(rows: str, message: str) -> None:
    with pytest.raises(AssertionError, match=message):
        parse(f"\n{APPENDIX_HEADING}\n**`a`**\n{rows}")


@pytest.mark.parametrize(
    "expression",
    ["x ~ '^[(]' AND y = ')'", "code IN ('fee','E') AND name ~ '^\\$\"'", "type = 'e'"],
)
def test_parser_skips_parentheses_and_quotes_in_string_literals(expression: str) -> None:
    text = f"\n{APPENDIX_HEADING}\n**`a`**\nck_one CHECK ({expression})\n"
    assert parse(text) == [Check("a", "ck_one", expression)]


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
