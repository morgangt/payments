"""A row the Publisher refuses as stored, seen by the store's log and by diag (§5.3, §6.4, §7.3).

PostgreSQL 17 with migration 0001 and the worker role from ``tests.integration.outbox_pg``.
The spec has no terminal state for such a row: it is claimed again after every backoff. What
is checked here is that the alarm is raised once and that ``diag`` lists the row from the
existing columns (``last_publish_error``, ``published_at``, ``handled_at``) as unpublishable.
"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import UUID

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from payments.db.outbox import CorruptTask, OutboxStore
from payments.domain.constants import TaskKind
from payments.domain.messages import build_envelope
from payments.tools import diag
from tests.integration.outbox_pg import (
    OutboxDatabase,
    insert_payment,
    insert_task,
    outbox_database,
    postgres_server,
)

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]


@pytest.fixture(scope="module")
async def database() -> AsyncIterator[OutboxDatabase]:
    async with postgres_server() as server, outbox_database(server) as db:
        yield db


@pytest.fixture
async def admin(database: OutboxDatabase) -> AsyncIterator[asyncpg.Connection]:
    connection = await database.admin()
    await connection.execute("TRUNCATE outbox, payments")
    try:
        yield connection
    finally:
        await connection.close()


@pytest.fixture
async def engine(database: OutboxDatabase) -> AsyncIterator[AsyncEngine]:
    created = database.worker_engine()
    try:
        yield created
    finally:
        await created.dispose()


def _diag(engine: AsyncEngine, database: OutboxDatabase) -> diag.PostgresDatabase:
    return diag.PostgresDatabase(engine, worker_role=database.worker)


async def _corrupt_task(admin: asyncpg.Connection, payment_id: UUID) -> UUID:
    """Passes ``ck_payload_ids`` but carries a key the envelope does not have."""
    task_id = await insert_task(admin, payment_id=payment_id, available_in=timedelta(seconds=-1))
    payload = build_envelope(
        kind=TaskKind.PAYMENT_PROCESS,
        message_id=str(task_id),
        payment_id=str(payment_id),
        attempt=1,
    ).model_dump(mode="json") | {"webhook_url": "https://attacker.example/"}
    await admin.execute(
        "UPDATE outbox SET payload = $2::jsonb WHERE id = $1", task_id, json.dumps(payload)
    )
    return task_id


async def _failed(
    admin: asyncpg.Connection, error: str, *, available_ago: float, handled: bool = False
) -> UUID:
    task_id = await insert_task(admin, available_in=timedelta(seconds=-available_ago))
    await admin.execute(
        """
        UPDATE outbox SET last_publish_error = $2, publish_attempts = 3,
            publish_after = now() + interval '30 seconds',
            handled_at = CASE WHEN $3 THEN now() END
         WHERE id = $1
        """,
        task_id,
        error,
        handled,
    )
    return task_id


async def test_corrupt_row_alarms_once_and_diag_lists_it(
    database: OutboxDatabase,
    admin: asyncpg.Connection,
    engine: AsyncEngine,
    caplog: pytest.LogCaptureFixture,
) -> None:
    payment_id = await insert_payment(admin)
    task_id = await _corrupt_task(admin, payment_id)
    store = OutboxStore(engine, lease_seconds=30, jitter_ms=lambda: 0)
    caplog.set_level(logging.INFO, logger="payments.db.outbox")

    for _ in range(2):
        with pytest.raises(CorruptTask):
            await store.claim_next()
        # due again at once instead of after the backoff
        await admin.execute("UPDATE outbox SET publish_after = available_at WHERE id = $1", task_id)

    levels = [r.levelno for r in caplog.records if r.getMessage() == "outbox.invalid_task"]
    assert levels == [logging.ERROR, logging.WARNING]
    assert "attacker" not in caplog.text

    summary = await _diag(engine, database).summary(stuck_limit=20, window_seconds=3600)
    assert summary.unpublishable_count == 1
    [row] = summary.unpublishable_rows
    assert (row.message_id, row.payment_id, row.kind, row.attempt) == (
        task_id,
        payment_id,
        "payment.process",
        1,
    )
    assert (row.error, row.publish_attempts) == ("invalid_task", 2)
    assert summary.stuck_count == 0  # never published: not a stuck row of §7.3
    verdicts = {c.name: c.verdict for c in diag.evaluate(summary, diag.BrokerReport("skipped"))}
    assert verdicts["unpublishable_rows"] is diag.Verdict.FAIL

    matches = await _diag(engine, database).payments(task_id)
    [report] = matches.reports
    [chain_row] = report.rows
    assert diag.row_state(chain_row, report.now) is diag.RowState.UNPUBLISHABLE
    assert diag.payment_exit_code(report) == diag.EXIT_ATTENTION


async def test_only_refused_open_rows_are_unpublishable_and_the_list_is_limited(
    database: OutboxDatabase, admin: asyncpg.Connection, engine: AsyncEngine
) -> None:
    oldest = await _failed(admin, "invalid_task", available_ago=300)
    unroutable = await _failed(admin, "unroutable_kind", available_ago=120)
    await _failed(admin, "publish_nack", available_ago=600)  # transport: heals by itself
    await _failed(admin, "broker_unavailable", available_ago=600)
    await _failed(admin, "invalid_task", available_ago=900, handled=True)  # consumer was first

    full = await _diag(engine, database).summary(stuck_limit=20, window_seconds=3600)
    assert full.unpublishable_count == 2
    assert [row.message_id for row in full.unpublishable_rows] == [oldest, unroutable]
    assert [row.error for row in full.unpublishable_rows] == ["invalid_task", "unroutable_kind"]

    limited = await _diag(engine, database).summary(stuck_limit=1, window_seconds=3600)
    assert limited.unpublishable_count == 2
    assert [row.message_id for row in limited.unpublishable_rows] == [oldest]


async def test_empty_outbox_has_no_unpublishable_rows(
    database: OutboxDatabase, admin: asyncpg.Connection, engine: AsyncEngine
) -> None:
    summary = await _diag(engine, database).summary(stuck_limit=20, window_seconds=3600)
    assert (summary.unpublishable_count, summary.unpublishable_rows) == (0, ())
