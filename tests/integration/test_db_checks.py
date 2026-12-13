"""Appendix D on a real PostgreSQL: every CHECK rejects bad data (test plan DB-04).

Each case of :data:`CHECK_CASES` is written twice by direct SQL: as the role that performs
such a write in the running system (``SET ROLE payments_api`` / ``payments_worker``) and as
the table owner, so the rejection cannot be a missing privilege. Both must fail with
``check_violation`` naming the expected constraint and leave the table as it was. As the owner
the same write is then repeated in a rolled-back transaction with only that constraint
dropped: it succeeds, so the case breaks this constraint and nothing else.

The session is the test account's, which has no ``lock_timeout`` of its own (``SET ROLE``
does not apply the role's settings either): the fixture sets one for the whole session, and a
lock held elsewhere fails the case in seconds instead of hanging the run. The writes also
carry asyncpg's own ``timeout``: should a statement still hang, asyncpg cancels it on the
server and the rollback after it runs on a usable connection.
"""

from __future__ import annotations

import time
from collections.abc import AsyncIterator, Mapping
from typing import Any

import asyncpg
import pytest

from tests.integration import pg
from tests.integration.check_cases import (
    CHECK_CASES,
    TYPE_CASES,
    VALID_STATES,
    Cell,
    Change,
    CheckCase,
    Op,
    TypeCase,
    new_ids,
    pending_payment,
    process_task,
    resolve,
)

pytestmark = [pytest.mark.integration, pytest.mark.case("DB-04")]

CHECK_VIOLATION = "23514"
OWNER = pg.MIGRATOR_ROLE
LEGS = ("writer", "owner")
TABLES = frozenset({"payments", "outbox"})
LOCK_TIMEOUT = "2s"
STATEMENT_SECONDS = 10.0


@pytest.fixture
async def admin_conn(pg_server: pg.PgServer) -> AsyncIterator[asyncpg.Connection]:
    """Test account session that switches to the writing role inside each transaction."""
    conn = await pg_server.connect()
    try:
        await conn.execute(f"SET lock_timeout = '{LOCK_TIMEOUT}'")
        yield conn
    finally:
        await conn.close()


async def _base_types(conn: asyncpg.Connection, table: str) -> dict[str, str]:
    """Column -> type without typmod: the assignment to the column then applies it."""
    rows = await conn.fetch(
        """
        SELECT attname, format_type(atttypid, NULL) AS type FROM pg_attribute
        WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped
        """,
        table,
    )
    return {row["attname"]: row["type"] for row in rows}


def _table(name: str) -> str:
    """Only the two tables of 0001 are ever named in generated SQL."""
    assert name in TABLES, name
    return name


def _param(types: Mapping[str, str], column: str, n: int) -> str:
    """``$n`` as text, cast to the column's type; a column not in the catalog is a KeyError."""
    return f"${n}::text::{types[column]}"


def _insert(
    table: str, types: Mapping[str, str], row: Mapping[str, Cell]
) -> tuple[str, list[Cell]]:
    columns = list(row)
    names = ", ".join(f'"{c}"' for c in columns)
    params = ", ".join(_param(types, c, n) for n, c in enumerate(columns, 1))
    sql = f"INSERT INTO {_table(table)} ({names}) VALUES ({params})"  # noqa: S608
    return sql, [row[c] for c in columns]


def _update(
    table: str, types: Mapping[str, str], row_id: str, values: Mapping[str, Cell]
) -> tuple[str, list[Cell]]:
    columns = list(values)
    sets = ", ".join(f'"{c}" = {_param(types, c, n)}' for n, c in enumerate(columns, 1))
    where = _param(types, "id", len(columns) + 1)
    sql = f"UPDATE {_table(table)} SET {sets} WHERE id = {where}"  # noqa: S608
    return sql, [*(values[c] for c in columns), row_id]


async def _commit(conn: asyncpg.Connection, table: str, row: Mapping[str, Change]) -> None:
    sql, args = _insert(table, await _base_types(conn, table), resolve(row))
    async with conn.transaction():
        await conn.execute(f"SET LOCAL ROLE {OWNER}")
        await conn.execute(sql, *args)


async def _snapshot(conn: asyncpg.Connection, table: str, row_id: str) -> Any:
    sql = f"SELECT to_jsonb(t) FROM {_table(table)} t WHERE id = $1::uuid"  # noqa: S608
    return await conn.fetchval(sql, row_id)


async def _committed_text(conn: asyncpg.Connection, table: str, row_id: str) -> dict[str, Cell]:
    """The committed row as text, the form :func:`resolve` builds envelopes from."""
    snapshot = await _snapshot(conn, table, row_id)
    assert snapshot is not None, (table, row_id)
    rows = await conn.fetch("SELECT key, value FROM jsonb_each_text($1::jsonb)", snapshot)
    return {row["key"]: row["value"] for row in rows}


async def _write_as(conn: asyncpg.Connection, role: str, sql: str, args: list[Cell]) -> Any:
    """Run the write as ``role``; it must fail. Nothing of the transaction survives."""
    tx = conn.transaction()
    await tx.start()
    try:
        await conn.execute(f"SET LOCAL ROLE {role}")
        # A hang is no rejection: asyncpg's TimeoutError is not a PostgresError, so it leaves
        # pytest.raises on purpose and fails the case as a timeout.
        with pytest.raises(asyncpg.PostgresError) as caught:
            await conn.execute(sql, *args, timeout=STATEMENT_SECONDS)
    finally:
        await tx.rollback()
    return caught.value


async def _passes_without(
    conn: asyncpg.Connection, table: str, constraint: str, sql: str, args: list[Cell]
) -> str:
    """Run the write with only ``constraint`` dropped, then roll everything back."""
    tx = conn.transaction()
    await tx.start()
    try:
        await conn.execute(f"SET LOCAL ROLE {OWNER}")
        await conn.execute(
            f"ALTER TABLE {table} DROP CONSTRAINT {constraint}", timeout=STATEMENT_SECONDS
        )
        status: str = await conn.execute(sql, *args, timeout=STATEMENT_SECONDS)
    finally:
        await tx.rollback()
    return status


async def _prepare(conn: asyncpg.Connection, case: CheckCase) -> tuple[str, str, list[Cell]]:
    """Commit what the case builds on; return the row id and the violating statement."""
    payment_id, message_id = new_ids()
    types = await _base_types(conn, case.table)
    if case.table == "payments":
        if case.op is Op.INSERT:
            row = resolve({**pending_payment(payment_id), **case.state, **case.changes})
            return (payment_id, *_insert(case.table, types, row))
        await _commit(conn, "payments", pending_payment(payment_id))
        context = await _committed_text(conn, "payments", payment_id)
        values = resolve({**case.state, **case.changes}, context)
        return (payment_id, *_update(case.table, types, payment_id, values))
    await _commit(conn, "payments", pending_payment(payment_id))
    task = process_task(message_id, payment_id)
    if case.op is Op.INSERT:
        row = resolve({**task, **case.state, **case.changes})
        return (message_id, *_insert(case.table, types, row))
    await _commit(conn, "outbox", task)
    context = await _committed_text(conn, "outbox", message_id)
    values = resolve({**case.state, **case.changes}, context)
    return (message_id, *_update(case.table, types, message_id, values))


@pytest.mark.parametrize("leg", LEGS)
@pytest.mark.parametrize("case", CHECK_CASES, ids=[case.id for case in CHECK_CASES])
async def test_check_rejects_the_write(
    admin_conn: asyncpg.Connection, case: CheckCase, leg: str
) -> None:
    row_id, sql, args = await _prepare(admin_conn, case)
    before = await _snapshot(admin_conn, case.table, row_id)
    role = case.writer if leg == "writer" else OWNER

    error = await _write_as(admin_conn, role, sql, args)

    assert isinstance(error, asyncpg.PostgresError)
    assert (error.sqlstate, error.table_name, error.constraint_name) == (
        CHECK_VIOLATION,
        case.table,
        case.constraint,
    ), error
    assert await _snapshot(admin_conn, case.table, row_id) == before
    if leg == "owner":
        status = await _passes_without(admin_conn, case.table, case.constraint, sql, args)
        assert status == ("INSERT 0 1" if case.op is Op.INSERT else "UPDATE 1")
        assert await _snapshot(admin_conn, case.table, row_id) == before


@pytest.mark.parametrize("leg", LEGS)
@pytest.mark.parametrize("case", TYPE_CASES, ids=[case.id for case in TYPE_CASES])
async def test_column_type_rejects_the_value(
    admin_conn: asyncpg.Connection, case: TypeCase, leg: str
) -> None:
    payment_id, message_id = new_ids()
    if case.table == "payments":
        row_id, base = payment_id, pending_payment(payment_id)
    else:
        await _commit(admin_conn, "payments", pending_payment(payment_id))
        row_id, base = message_id, process_task(message_id, payment_id)
    types = await _base_types(admin_conn, case.table)
    sql, args = _insert(case.table, types, resolve({**base, case.column: case.value}))
    role = pg.API_ROLE if leg == "writer" else OWNER

    error = await _write_as(admin_conn, role, sql, args)

    assert isinstance(error, asyncpg.PostgresError)
    assert error.sqlstate == case.sqlstate, error
    assert await _snapshot(admin_conn, case.table, row_id) is None


@pytest.mark.parametrize("role", [pg.API_ROLE, pg.WORKER_ROLE, OWNER])
async def test_t1_rows_are_accepted(admin_conn: asyncpg.Connection, role: str) -> None:
    """Control: the T1 rows the cases start from pass every CHECK for every writer."""
    payment_id, message_id = new_ids()
    tx = admin_conn.transaction()
    await tx.start()
    try:
        await admin_conn.execute(f"SET LOCAL ROLE {role}")
        for table, row in (
            ("payments", pending_payment(payment_id)),
            ("outbox", process_task(message_id, payment_id)),
        ):
            sql, args = _insert(table, await _base_types(admin_conn, table), resolve(row))
            assert await admin_conn.execute(sql, *args) == "INSERT 0 1"
    finally:
        await tx.rollback()


@pytest.mark.parametrize("state", VALID_STATES.values(), ids=list(VALID_STATES))
async def test_worker_transitions_are_accepted(
    admin_conn: asyncpg.Connection, state: Mapping[str, Change]
) -> None:
    """Control: the final shapes the payment cases start from pass every CHECK."""
    payment_id, _ = new_ids()
    await _commit(admin_conn, "payments", pending_payment(payment_id))
    types = await _base_types(admin_conn, "payments")
    sql, args = _update("payments", types, payment_id, resolve(state))
    async with admin_conn.transaction():
        await admin_conn.execute(f"SET LOCAL ROLE {pg.WORKER_ROLE}")
        assert await admin_conn.execute(sql, *args) == "UPDATE 1"


@pytest.mark.parametrize("step", ["write", "drop_constraint"])
async def test_a_lock_held_elsewhere_fails_the_case_fast(
    pg_server: pg.PgServer, admin_conn: asyncpg.Connection, step: str
) -> None:
    """An idle transaction holding a lock on the table fails the case fast, never hangs it:
    both the write as a role and the write with a constraint dropped give up on it."""
    payment_id, _ = new_ids()
    sql, args = _insert(
        "payments", await _base_types(admin_conn, "payments"), resolve(pending_payment(payment_id))
    )
    other = await pg_server.connect()
    try:
        async with other.transaction():
            # SHARE conflicts with the INSERT's ROW EXCLUSIVE and with ALTER TABLE.
            await other.execute("LOCK TABLE payments IN SHARE MODE")
            started = time.monotonic()
            if step == "write":
                error = await _write_as(admin_conn, pg.API_ROLE, sql, args)
                assert isinstance(error, asyncpg.LockNotAvailableError), error
            else:
                with pytest.raises(asyncpg.LockNotAvailableError):
                    await _passes_without(admin_conn, "payments", "ck_amount", sql, args)
            assert time.monotonic() - started < 5
    finally:
        await other.close()
    assert await admin_conn.fetchval("SHOW lock_timeout") == LOCK_TIMEOUT
    assert await _snapshot(admin_conn, "payments", payment_id) is None


async def test_cases_cover_every_check_in_the_database(admin_conn: asyncpg.Connection) -> None:
    """The live catalog and the case list name the same CHECKs: none added untested."""
    rows = await admin_conn.fetch(
        """
        SELECT conrelid::regclass::text AS table_name, conname FROM pg_constraint
        WHERE contype = 'c' AND connamespace = 'public'::regnamespace
        """
    )
    assert {(row["table_name"], row["conname"]) for row in rows} == {
        (case.table, case.constraint) for case in CHECK_CASES
    }
