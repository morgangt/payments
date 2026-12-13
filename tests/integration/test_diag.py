"""``payments.tools.diag`` against PostgreSQL 17 and RabbitMQ 4 (spec §6.4, §7.3).

The database comes from ``tests.integration.outbox_pg``: migration 0001 applied by the schema
owner, the worker role with SELECT/INSERT/UPDATE through default privileges, as in the init
script (§8.1). The CLI connects as that worker role, named with ``DIAG_DB_USER``: its default,
``payments_diag``, exists only in the compose stack. Each test starts from empty
tables and arranges rows as the test account. Payments carry sentinel client data that must
never reach any output. The broker is the session RabbitMQ of ``conftest.py`` with a fresh
vhost per test.
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import logging
import secrets
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import aio_pika
import asyncpg
import pytest
from aio_pika.abc import AbstractIncomingMessage, AbstractRobustConnection
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from payments.adapters import rabbit
from payments.db import listen
from payments.settings import DiagSettings, WorkerSettings
from payments.tools import diag
from tests.integration.outbox_pg import OutboxDatabase, outbox_database, postgres_server
from tests.integration.rabbit_support import RabbitServer
from tests.integration.services import create_login_role

pytestmark = [pytest.mark.integration, pytest.mark.timeout(120)]

SENTINELS = (
    "SENTINEL-DESCRIPTION",
    "SENTINEL-METADATA",
    "sentinel.example",
    "SENTINEL-TOKEN",
    "sentinel-idempotency",
)


@pytest.fixture(scope="module")
async def database() -> AsyncIterator[OutboxDatabase]:
    async with postgres_server() as server, outbox_database(server) as db:
        yield db


@dataclass(slots=True)
class Db:
    database: OutboxDatabase
    admin: asyncpg.Connection
    secrets_dir: Path

    def settings(self, **overrides: Any) -> DiagSettings:
        values: dict[str, Any] = {
            "secrets_dir": self.secrets_dir,
            "db_host": self.database.server.host,
            "db_port": self.database.server.port,
            "db_name": self.database.name,
            "diag_db_user": self.database.worker,
            "diag_db_password_secret": "db_worker_password",
        }
        return DiagSettings(**(values | overrides))

    def engine(self, **overrides: Any) -> AsyncEngine:
        settings = self.settings(**overrides)
        return diag.diag_engine(settings, settings.load_db_password())

    async def now(self) -> datetime:
        value: datetime = await self.admin.fetchval("SELECT now()")
        return value

    @contextlib.asynccontextmanager
    async def select_only_role(self) -> AsyncIterator[str]:
        """A dedicated diagnostic role with SELECT only; its password in ``db_diag_password``."""
        role = f"diag_it_{secrets.token_hex(4)}"
        password = secrets.token_hex(32)
        await create_login_role(self.admin, role, password)
        try:
            await self.admin.execute(f"GRANT CONNECT ON DATABASE {self.database.name} TO {role}")
            await self.admin.execute(f"GRANT USAGE ON SCHEMA public TO {role}")
            await self.admin.execute(f"GRANT SELECT ON payments, outbox TO {role}")
            (self.secrets_dir / "db_diag_password").write_text(password, encoding="utf-8")
            yield role
        finally:
            await self.admin.execute(f"DROP OWNED BY {role}")
            await self.admin.execute(f"DROP ROLE {role}")


@pytest.fixture
async def db(database: OutboxDatabase, tmp_path: Path) -> AsyncIterator[Db]:
    admin = await database.admin()
    await admin.execute("TRUNCATE outbox, payments")
    password = database.worker_password.get_secret_value()
    (tmp_path / "db_worker_password").write_text(password, encoding="utf-8")
    try:
        yield Db(database, admin, tmp_path)
    finally:
        await admin.close()


async def summarize(db: Db, *, stuck_limit: int = 20, window_seconds: int = 3600) -> diag.DbSummary:
    engine = db.engine()
    try:
        return await diag.PostgresDatabase(engine, worker_role=db.database.worker).summary(
            stuck_limit=stuck_limit, window_seconds=window_seconds
        )
    finally:
        await engine.dispose()


# --- seeding -------------------------------------------------------------------------------


async def add_payment(
    db: Db,
    now: datetime,
    status: str,
    webhook: str,
    *,
    failure: str | None = None,
    process_attempts: int | None = None,
    webhook_attempts: int = 0,
    created_ago: float = 60.0,
    updated_ago: float | None = None,
    delivered_in: float = 2.0,
) -> tuple[UUID, UUID | None]:
    """A payment consistent with every CHECK of Appendix D; returns its ID and event ID."""
    payment_id = uuid.uuid7()
    final = status != "pending"
    created = now - timedelta(seconds=created_ago)
    event_id = uuid.uuid7() if final else None
    await db.admin.execute(
        """
        INSERT INTO payments (id, idempotency_key, request_hash, amount, currency, description,
            metadata, webhook_url, status, simulate_decline, process_attempts, failure_code,
            created_at, updated_at, processed_at, event_id, webhook_status, webhook_attempts,
            next_attempt_at, delivered_at, last_webhook_error)
        VALUES ($1, $2, $3, 100.00, 'RUB', 'SENTINEL-DESCRIPTION', '{"note": "SENTINEL-METADATA"}',
            'https://sentinel.example/hook?token=SENTINEL-TOKEN', $4, false, $5, $6,
            $7, $15, $8, $9, $10, $11, $12, $13, $14)
        """,
        payment_id,
        f"sentinel-idempotency-{payment_id.hex}",
        secrets.token_bytes(32),
        status,
        process_attempts if process_attempts is not None else (1 if final else 0),
        failure,
        created,
        created + timedelta(seconds=1) if final else None,
        event_id,
        webhook,
        webhook_attempts,
        now + timedelta(seconds=5) if webhook in {"scheduled", "retry"} else None,
        created + timedelta(seconds=delivered_in) if webhook == "delivered" else None,
        "http_5xx" if webhook in {"retry", "dead_letter"} else None,
        created if updated_ago is None else now - timedelta(seconds=updated_ago),
    )
    return payment_id, event_id


async def add_row(
    db: Db,
    now: datetime,
    payment_id: UUID,
    kind: str,
    attempt: int = 1,
    *,
    available_ago: float = 60.0,
    published_ago: float | None = None,
    handled_ago: float | None = None,
    leased_for: float | None = None,
    backoff_for: float | None = None,
    publish_attempts: int = 0,
    error: str | None = None,
    extra: dict[str, Any] | None = None,
    request_id: UUID | None = None,
) -> UUID:
    row_id = uuid.uuid7()
    available = now - timedelta(seconds=available_ago)
    payload = {
        "version": 1,
        "message_id": str(row_id),
        "payment_id": str(payment_id),
        "kind": kind,
        "attempt": attempt,
        **(extra or {}),
    }
    await db.admin.execute(
        """
        INSERT INTO outbox (id, payment_id, kind, attempt, payload, request_id, created_at,
            available_at, lease_token, lease_until, publish_attempts, publish_after,
            last_publish_error, published_at, handled_at)
        VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $7, $8, $9, $10, $11, $12, $13, $14)
        """,
        row_id,
        payment_id,
        kind,
        attempt,
        json.dumps(payload),
        request_id or uuid.uuid4(),
        available,
        None if leased_for is None else uuid.uuid4(),
        None if leased_for is None else now + timedelta(seconds=leased_for),
        publish_attempts,
        available if backoff_for is None else now + timedelta(seconds=backoff_for),
        error,
        None if published_ago is None else now - timedelta(seconds=published_ago),
        None if handled_ago is None else now - timedelta(seconds=handled_ago),
    )
    return row_id


@dataclass(slots=True)
class Seeded:
    stuck_row: UUID
    dead_payment: UUID
    dead_event: UUID
    dead_rows: tuple[UUID, UUID]


async def seed_mixed(db: Db) -> Seeded:
    """Payments in every state with outbox chains, one stuck row, old rows, five deliveries."""
    now = await db.now()
    # pending, just accepted: the first task is due 5 s ago
    pending, _ = await add_payment(db, now, "pending", "not_ready", created_ago=5)
    await add_row(db, now, pending, "payment.process", available_ago=5)
    # pending, published 2 minutes ago and not handled yet: not stuck
    slow, _ = await add_payment(db, now, "pending", "not_ready", created_ago=120)
    await add_row(db, now, slow, "payment.process", available_ago=120, published_ago=119)
    # pending after one technical failure: retry #2 scheduled in the future
    retried, _ = await add_payment(
        db, now, "pending", "not_ready", process_attempts=1, created_ago=10
    )
    await add_row(db, now, retried, "payment.process", 1, published_ago=9, handled_ago=8)
    await add_row(db, now, retried, "payment.process", 2, available_ago=-30)
    # five delivered payments, 1, 2, 3, 4 and 10 s from creation to delivery
    for index, seconds in enumerate((1.0, 2.0, 3.0, 4.0, 10.0)):
        status, failure = ("failed", "declined") if index == 0 else ("succeeded", None)
        done, _ = await add_payment(
            db,
            now,
            status,
            "delivered",
            failure=failure,
            webhook_attempts=1,
            created_ago=600,
            delivered_in=seconds,
        )
        await add_row(db, now, done, "payment.process", published_ago=599, handled_ago=598)
        await add_row(db, now, done, "webhook.send", published_ago=597, handled_ago=596)
    # succeeded, the notification was published 11 minutes ago and never handled: stuck
    stuck, _ = await add_payment(db, now, "succeeded", "scheduled", created_ago=700)
    await add_row(db, now, stuck, "payment.process", published_ago=699, handled_ago=698)
    stuck_row = await add_row(db, now, stuck, "webhook.send", available_ago=697, published_ago=660)
    # processing exhausted, delivery exhausted: two dead rows published into the DLQ
    dead, dead_event = await add_payment(
        db,
        now,
        "failed",
        "dead_letter",
        failure="processing_exhausted",
        process_attempts=3,
        webhook_attempts=3,
        created_ago=1800,
    )
    process = [
        await add_row(db, now, dead, "payment.process", n, published_ago=1700, handled_ago=1700)
        for n in (1, 2, 3)
    ]
    dead_process = await add_row(
        db,
        now,
        dead,
        "payment.dead",
        3,
        published_ago=1650,
        extra={"reason": "processing_exhausted", "source_message_id": str(process[-1])},
    )
    sends = [
        await add_row(db, now, dead, "webhook.send", n, published_ago=1300, handled_ago=1300)
        for n in (1, 2, 3)
    ]
    assert dead_event is not None
    dead_send = await add_row(
        db,
        now,
        dead,
        "webhook.dead",
        3,
        published_ago=1250,
        extra={
            "reason": "delivery_exhausted",
            "source_message_id": str(sends[-1]),
            "event_id": str(dead_event),
        },
    )
    # a payment from 40 days ago: both rows are archive candidates (§4.4)
    old, _ = await add_payment(
        db, now, "succeeded", "delivered", webhook_attempts=1, created_ago=40 * 86400
    )
    await add_row(
        db,
        now,
        old,
        "payment.process",
        available_ago=40 * 86400,
        published_ago=40 * 86400,
        handled_ago=40 * 86400,
    )
    await add_row(
        db,
        now,
        old,
        "webhook.send",
        available_ago=40 * 86400,
        published_ago=40 * 86400,
        handled_ago=40 * 86400,
    )
    return Seeded(stuck_row, dead, dead_event, (dead_process, dead_send))


def _assert_no_client_data(output: str) -> None:
    for sentinel in SENTINELS:
        assert sentinel not in output


# --- summary -------------------------------------------------------------------------------


async def test_summary_of_a_mixed_database(db: Db) -> None:
    seeded = await seed_mixed(db)
    summary = await summarize(db)

    assert summary.payments.total == 11
    assert summary.payments.by_status == {"pending": 3, "succeeded": 6, "failed": 2}
    assert summary.payments.by_failure_code == {"declined": 1, "processing_exhausted": 1}
    assert summary.payments.by_webhook_status == {
        "not_ready": 3,
        "scheduled": 1,
        "retry": 0,
        "delivered": 6,
        "dead_letter": 1,
    }
    assert summary.outbox.by_kind == {
        "payment.process": 14,
        "webhook.send": 10,
        "payment.dead": 1,
        "webhook.dead": 1,
    }
    assert summary.outbox.retries == {"payment.process": 3, "webhook.send": 2}
    assert summary.outbox.dead_rows == 2
    # unpublished: the fresh task (due) and retry #2 (in 30 s)
    assert (summary.backlog.depth, summary.backlog.due) == (2, 1)
    assert 4 < summary.lag_seconds < 30
    # only the notification published 11 minutes ago; dead rows are never handled
    assert summary.stuck_count == 1
    assert [row.message_id for row in summary.stuck_rows] == [seeded.stuck_row]
    assert summary.stuck_rows[0].kind == "webhook.send"
    assert summary.old_rows == 2
    # the 40-day-old delivery is outside the window
    assert summary.delivery.count == 5
    assert summary.delivery.p50_seconds == pytest.approx(3.0)
    assert summary.delivery.p95_seconds == pytest.approx(8.8)  # 4 + 0.8 * (10 - 4)

    checks = {c.name: c for c in diag.evaluate(summary, diag.BrokerReport("skipped"))}
    assert checks["stuck_rows"].verdict is diag.Verdict.FAIL
    assert checks["unpublishable_rows"].verdict is diag.Verdict.OK
    assert checks["publish_lag_seconds"].verdict is diag.Verdict.OK
    assert checks["orphaned_payments"].verdict is diag.Verdict.OK


async def test_empty_database_is_healthy(db: Db) -> None:
    summary = await summarize(db, stuck_limit=5, window_seconds=60)
    assert summary.payments.total == summary.outbox.total == 0
    assert summary.backlog == diag.Backlog(0, 0, 0, 0, None)
    assert (summary.stuck_count, summary.stuck_rows, summary.old_rows) == (0, (), 0)
    assert (summary.unpublishable_count, summary.unpublishable_rows) == (0, ())
    assert summary.delivery == diag.Delivery(60, 0, None, None)
    assert summary.orphaned == {"payment.process": 0, "webhook.send": 0}
    assert diag.exit_code(diag.evaluate(summary, diag.BrokerReport("skipped"))) == 0


@pytest.mark.parametrize(("available_ago", "verdict"), [(30.0, "ok"), (90.0, "fail")])
async def test_publication_lag_threshold(db: Db, available_ago: float, verdict: str) -> None:
    now = await db.now()
    payment, _ = await add_payment(db, now, "pending", "not_ready", created_ago=available_ago)
    # a row backing off after transport errors still counts: it has been due that long
    await add_row(
        db,
        now,
        payment,
        "payment.process",
        available_ago=available_ago,
        backoff_for=5,
        publish_attempts=3,
        error="broker_unavailable",
    )
    summary = await summarize(db)
    assert summary.backlog.backing_off == 1
    lag = {c.name: c for c in diag.evaluate(summary, diag.BrokerReport("skipped"))}
    assert lag["publish_lag_seconds"].verdict.value == verdict


async def test_stuck_list_is_limited_but_the_count_is_not(db: Db) -> None:
    now = await db.now()
    expected = []
    for minutes in (30, 20, 15, 12):
        payment, _ = await add_payment(db, now, "pending", "not_ready", created_ago=minutes * 60)
        expected.append(
            await add_row(
                db,
                now,
                payment,
                "payment.process",
                available_ago=minutes * 60,
                published_ago=minutes * 60 - 1,
            )
        )
    summary = await summarize(db, stuck_limit=2)
    assert summary.stuck_count == 4
    assert [row.message_id for row in summary.stuck_rows] == expected[:2]  # oldest first
    assert summary.oldest_stuck_at is not None
    assert diag.age_seconds(now, summary.oldest_stuck_at) == pytest.approx(30 * 60 - 1, abs=1)


async def test_leased_rows_are_counted(db: Db) -> None:
    now = await db.now()
    payment, _ = await add_payment(db, now, "pending", "not_ready", created_ago=2)
    await add_row(db, now, payment, "payment.process", available_ago=2, leased_for=30)
    summary = await summarize(db)
    assert (summary.backlog.depth, summary.backlog.due, summary.backlog.leased) == (1, 1, 1)


async def _listen_statements(db: Db) -> list[str]:
    rows = await db.admin.fetch(
        "SELECT query FROM pg_stat_activity WHERE application_name = $1",
        listen.APPLICATION_NAME,
    )
    return [row["query"] for row in rows]


async def _until(condition: Callable[[], Awaitable[bool]], what: str) -> None:
    try:
        async with asyncio.timeout(10):
            while not await condition():
                await asyncio.sleep(0.02)
    except TimeoutError:
        raise AssertionError(f"timed out waiting for {what}") from None


async def test_the_publisher_listener_is_counted_between_probes(db: Db) -> None:
    """The real listener: after ``LISTEN`` its session runs ``SELECT 1`` every few seconds."""
    settings = WorkerSettings(
        db_host=db.database.server.host,
        db_port=db.database.server.port,
        db_name=db.database.name,
        db_user=db.database.worker,
    )
    listener = listen.OutboxListener(
        listen.listen_connector(settings, db.database.worker_password),
        listen.Wakeup(3600.0),
        probe_interval=0.05,
    )
    task = asyncio.ensure_future(listener.run())
    try:

        async def probed() -> bool:
            return listener.connected and await _listen_statements(db) == ["SELECT 1"]

        # the test account, acting for the worker, sees the statement: the probe has replaced
        # LISTEN as the last one
        await _until(probed, "the listener probe")
        as_worker = await summarize(db)
        async with db.select_only_role() as role:
            engine = db.engine(diag_db_user=role, diag_db_password_secret="db_diag_password")
            try:
                as_other_role = await diag.PostgresDatabase(
                    engine, worker_role=db.database.worker
                ).summary(stuck_limit=1, window_seconds=60)
            finally:
                await engine.dispose()
        still_probing = await _listen_statements(db)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    assert still_probing == ["SELECT 1"]
    assert as_worker.connections.listening == 1
    assert as_worker.connections.total >= 2  # the listener and the test account's connection
    # another role sees neither the statement nor the backend type, but the application name
    assert as_other_role.connections.listening == 1
    assert as_other_role.connections.total >= 2


async def test_no_listener(db: Db) -> None:
    worker = await asyncpg.connect(
        host=db.database.server.host,
        port=db.database.server.port,
        user=db.database.worker,
        password=db.database.worker_password.get_secret_value(),
        database=db.database.name,
    )
    try:
        await worker.add_listener(listen.CHANNEL, lambda *_: None)  # not the Publisher's session
        summary = await summarize(db)
    finally:
        await worker.close()
    assert summary.connections.listening == 0
    assert summary.connections.total >= 2


async def test_the_listener_name_from_another_role_is_not_counted(db: Db) -> None:
    """Any client may call itself the Publisher's listener; only the worker's role counts."""
    impostor = await db.database.admin()
    try:
        await impostor.execute(f"SET application_name = '{listen.APPLICATION_NAME}'")
        await impostor.add_listener(listen.CHANNEL, lambda *_: None)
        summary = await summarize(db)
    finally:
        await impostor.close()
    assert summary.connections.listening == 0
    assert summary.connections.total >= 2


def _table_scans(node: dict[str, Any]) -> Iterator[tuple[str, bool]]:
    """``(table, selective)`` for every scan of a table in an ``EXPLAIN (FORMAT JSON)`` plan.

    A scan is selective when an index condition picks its rows; a sequential scan, or an
    index walked whole with only a filter, reads the entire table.
    """
    if "Relation Name" in node:
        yield node["Relation Name"], "Index Cond" in node or "Recheck Cond" in node
    for child in node.get("Plans", []):
        yield from _table_scans(child)


async def test_lookups_by_indexed_ids_never_scan_a_whole_table(db: Db) -> None:
    """Only a request_id, which has no index, reads the whole outbox; the other IDs do not.

    Sequential scans are priced out, so the planner uses an index wherever one applies; the
    small test tables would otherwise be read whole whatever the query.
    """
    ident = uuid.uuid4()
    engine = db.engine()
    try:
        async with engine.connect() as connection:
            await connection.execute(text("SET enable_seqscan = off"))

            async def scans(statement: Any) -> set[tuple[str, bool]]:
                explained = await connection.execute(
                    text(f"EXPLAIN (FORMAT JSON) {statement.text}"),
                    {"ident": ident, "limit": diag.MAX_MATCHES + 1},
                )
                [document] = explained.scalar_one()
                return set(_table_scans(document["Plan"]))

            indexed = await scans(diag._FIND_PAYMENTS)
            by_request = await scans(diag._FIND_BY_REQUEST)
    finally:
        await engine.dispose()
    assert indexed == {("payments", True), ("outbox", True)}
    assert by_request == {("outbox", False)}


# --- read-only session ---------------------------------------------------------------------


async def test_session_is_read_only_and_bounded(db: Db) -> None:
    engine = db.engine()  # the worker role: it has INSERT and UPDATE, yet cannot write here
    try:
        async with diag.read_only(engine) as connection:
            show = {
                name: (await connection.execute(text(f"SHOW {name}"))).scalar_one()
                for name in (
                    "transaction_read_only",
                    "transaction_isolation",
                    "statement_timeout",
                    "application_name",
                    "TimeZone",
                )
            }
        # statement_timeout of the session overrides the role default of 10 s
        assert show == {
            "transaction_read_only": "on",
            "transaction_isolation": "repeatable read",
            "statement_timeout": "5s",
            "application_name": "payments-diag",
            "TimeZone": "UTC",
        }
        with pytest.raises(DBAPIError) as caught:
            async with diag.read_only(engine) as connection:
                await connection.execute(text("UPDATE outbox SET publish_attempts = 0"))
        assert diag.db_error(caught.value).detail.endswith("(SQLSTATE 25006)")
    finally:
        await engine.dispose()


# --- one payment ---------------------------------------------------------------------------


async def test_payment_found_by_any_of_its_ids(db: Db) -> None:
    seeded = await seed_mixed(db)
    request_id = await db.admin.fetchval(
        "SELECT request_id FROM outbox WHERE id = $1", seeded.dead_rows[0]
    )
    engine = db.engine()
    try:
        database = diag.PostgresDatabase(engine)
        found = [
            (await database.payments(ident)).reports
            for ident in (seeded.dead_payment, seeded.dead_event, seeded.dead_rows[1], request_id)
        ]
        missing = await database.payments(uuid.uuid4())
    finally:
        await engine.dispose()
    assert missing == diag.Matches((), truncated=False)
    assert [len(reports) for reports in found] == [1, 1, 1, 1]
    report = found[0][0]
    for (other,) in found[1:]:  # a separate transaction each: only now() differs
        assert (other.payment, other.rows) == (report.payment, report.rows)
    info = report.payment
    assert (info.payment_id, info.event_id) == (seeded.dead_payment, seeded.dead_event)
    assert (info.status, info.failure_code, info.webhook_status) == (
        "failed",
        "processing_exhausted",
        "dead_letter",
    )
    assert info.last_webhook_error == "http_5xx"
    kinds = [(row.kind, row.attempt) for row in report.rows]
    assert sorted(kinds) == sorted(
        [("payment.process", n) for n in (1, 2, 3)]
        + [("webhook.send", n) for n in (1, 2, 3)]
        + [("payment.dead", 3), ("webhook.dead", 3)]
    )
    states = {(row.kind, row.attempt): diag.row_state(row, report.now) for row in report.rows}
    assert states[("payment.dead", 3)] is diag.RowState.DEAD_LETTERED
    assert states[("payment.process", 1)] is diag.RowState.HANDLED
    dead = next(row for row in report.rows if row.kind == "webhook.dead")
    assert dead.message_id == seeded.dead_rows[1]
    assert dead.reason == "delivery_exhausted"
    assert dead.source_message_id is not None
    assert diag.payment_exit_code(report) == 0


async def test_a_request_id_shared_by_several_payments(db: Db) -> None:
    now = await db.now()
    request_id = uuid.uuid4()
    payments = []
    for _ in range(diag.MAX_MATCHES + 2):
        payment, _ = await add_payment(db, now, "pending", "not_ready", created_ago=5)
        # two rows of one payment with the request ID: the payment is listed once
        await add_row(db, now, payment, "payment.process", 1, request_id=request_id)
        await add_row(db, now, payment, "payment.process", 2, request_id=request_id)
        payments.append(payment)
    engine = db.engine()
    try:
        database = diag.PostgresDatabase(engine)
        matches = await database.payments(request_id)
        # exactly MAX_MATCHES payments: everything is shown, nothing was cut
        for other in payments[:2]:
            await db.admin.execute(
                "UPDATE outbox SET request_id = $1 WHERE payment_id = $2", uuid.uuid4(), other
            )
        full = await database.payments(request_id)
    finally:
        await engine.dispose()
    reports = matches.reports
    assert [report.payment.payment_id for report in reports] == sorted(payments)[: diag.MAX_MATCHES]
    assert all(len(report.rows) == 2 for report in reports)
    assert matches.truncated
    assert len(full.reports) == diag.MAX_MATCHES
    assert not full.truncated


# --- orphaned payments ---------------------------------------------------------------------


async def test_orphaned_payments(db: Db) -> None:
    now = await db.now()
    # pending for 10 minutes with only a handled attempt: nothing will ever process it
    lost, _ = await add_payment(db, now, "pending", "not_ready", created_ago=600)
    await add_row(db, now, lost, "payment.process", published_ago=590, handled_ago=580)
    # the same but changed a minute ago: not counted yet
    await add_payment(db, now, "pending", "not_ready", created_ago=600, updated_ago=60)
    # notification scheduled, no row at all
    unsent, _ = await add_payment(db, now, "succeeded", "scheduled", created_ago=900)
    await add_row(db, now, unsent, "payment.process", published_ago=899, handled_ago=898)
    # notification retry whose only send is handled
    retry, _ = await add_payment(
        db, now, "failed", "retry", failure="declined", webhook_attempts=1, created_ago=900
    )
    await add_row(db, now, retry, "webhook.send", published_ago=800, handled_ago=799)
    # healthy: an open row of the right kind, even a stuck one
    waiting, _ = await add_payment(
        db, now, "succeeded", "retry", webhook_attempts=1, created_ago=900
    )
    await add_row(db, now, waiting, "webhook.send", 2, available_ago=-30)
    stuck, _ = await add_payment(db, now, "pending", "not_ready", created_ago=900)
    await add_row(db, now, stuck, "payment.process", available_ago=900, published_ago=899)
    # final states never wait for anything
    await add_payment(db, now, "succeeded", "delivered", webhook_attempts=1, created_ago=900)
    await add_payment(
        db, now, "failed", "dead_letter", failure="declined", webhook_attempts=3, created_ago=900
    )

    summary = await summarize(db)
    assert summary.orphaned == {"payment.process": 1, "webhook.send": 2}
    checks = {c.name: c for c in diag.evaluate(summary, diag.BrokerReport("skipped"))}
    assert checks["orphaned_payments"].verdict is diag.Verdict.FAIL
    assert checks["orphaned_payments"].value == 3

    engine = db.engine()
    try:
        database = diag.PostgresDatabase(engine)
        missing = {
            payment: diag.missing_tasks((await database.payments(payment)).reports[0])
            for payment in (lost, unsent, retry, waiting, stuck)
        }
    finally:
        await engine.dispose()
    assert missing == {
        lost: ("payment.process",),
        unsent: ("webhook.send",),
        retry: ("webhook.send",),
        waiting: (),
        stuck: (),
    }


# --- the CLI end to end --------------------------------------------------------------------


@pytest.fixture
def env(db: Db, monkeypatch: pytest.MonkeyPatch) -> Db:
    for name, value in {
        "SECRETS_DIR": str(db.secrets_dir),
        "DB_HOST": db.database.server.host,
        "DB_PORT": str(db.database.server.port),
        "DB_NAME": db.database.name,
        # The read-only role is the default; this database has none, so the worker's is named.
        "DIAG_DB_USER": db.database.worker,
        "DIAG_DB_PASSWORD_SECRET": "db_worker_password",
    }.items():
        monkeypatch.setenv(name, value)
    for name in (
        "DB_USER",
        "DB_PASSWORD_SECRET",
        "AMQP_HOST",
        "AMQP_PORT",
        "AMQP_USER",
        "AMQP_VHOST",
    ):
        monkeypatch.delenv(name, raising=False)
    return db


@pytest.fixture
def restore_logging() -> Iterator[None]:
    root = logging.getLogger()
    handlers, level, raise_exceptions = root.handlers[:], root.level, logging.raiseExceptions
    yield
    root.handlers[:] = handlers
    root.setLevel(level)
    logging.raiseExceptions = raise_exceptions


def _run_cli(*argv: str) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    code = diag.main(list(argv), out=out, err=err)
    return code, out.getvalue(), err.getvalue()


async def cli(*argv: str) -> tuple[int, str, str]:
    # main() runs its own event loop; the loop of the test is already running.
    return await asyncio.to_thread(_run_cli, *argv)


async def test_cli_summary_table_and_json(env: Db) -> None:
    seeded = await seed_mixed(env)
    code, table, err = await cli("--no-broker")
    assert (code, err) == (1, "")  # the stuck row
    assert "FAIL  stuck_rows" in table
    assert str(seeded.stuck_row) in table
    _assert_no_client_data(table)

    code, out, _ = await cli("--json", "--no-broker", "--limit", "1")
    assert code == 1
    document = json.loads(out)
    assert document["outbox"]["stuck"] == 1
    assert document["stuck_rows"][0]["message_id"] == str(seeded.stuck_row)
    assert document["broker"]["state"] == "skipped"
    assert document["exit_code"] == 1
    _assert_no_client_data(out)


async def test_cli_log_records(
    env: Db, capsys: pytest.CaptureFixture[str], restore_logging: None
) -> None:
    await seed_mixed(env)
    code, out, err = await cli("--log", "--no-broker")
    assert (code, out, err) == (1, "", "")
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    summary = next(line for line in lines if line["action"] == "diag.summary")
    assert summary["stuck"] == 1
    assert summary["old_rows"] == 2
    assert summary["level"] == "WARNING"
    assert "[invalid]" not in json.dumps(lines)
    _assert_no_client_data(json.dumps(lines))


async def test_cli_payment(env: Db) -> None:
    seeded = await seed_mixed(env)
    code, out, _ = await cli("--payment", str(seeded.stuck_row))
    assert code == 1  # its notification row is stuck
    assert "stuck" in out
    _assert_no_client_data(out)
    code, out, _ = await cli("--json", "--payment", str(seeded.dead_event))
    assert code == 0
    assert json.loads(out)["payments"][0]["payment"]["payment_id"] == str(seeded.dead_payment)
    _assert_no_client_data(out)
    code, out, _ = await cli("--payment", str(uuid.uuid4()))
    assert code == 4
    assert "no payment" in out


async def test_cli_with_a_dedicated_select_only_role(
    env: Db, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with env.select_only_role() as role:
        monkeypatch.setenv("DIAG_DB_USER", role)
        monkeypatch.setenv("DIAG_DB_PASSWORD_SECRET", "db_diag_password")
        seeded = await seed_mixed(env)
        code, out, err = await cli("--json", "--no-broker")
        payment_code, payment_out, _ = await cli("--json", "--payment", str(seeded.dead_event))
    assert (code, err) == (1, "")
    assert json.loads(out)["payments"]["total"] == 11
    assert payment_code == 0
    assert json.loads(payment_out)["payments"][0]["payment"]["payment_id"] == str(
        seeded.dead_payment
    )


async def test_cli_wrong_password_is_reported_without_it(env: Db) -> None:
    wrong = secrets.token_hex(32)
    (env.secrets_dir / "db_worker_password").write_text(wrong, encoding="utf-8")
    code, out, err = await cli("--no-broker")
    assert (code, out) == (3, "")
    assert "SQLSTATE 28P01" in err
    assert wrong not in err
    assert env.database.worker_password.get_secret_value() not in err


# --- broker --------------------------------------------------------------------------------


async def _ignore(message: AbstractIncomingMessage) -> None:
    return None


@pytest.fixture
async def busy(topology: AbstractRobustConnection) -> AbstractRobustConnection:
    """The §5.1 topology with a subscriber on ``payments.new`` and three dead letters."""
    channel = await topology.channel()
    dead = await channel.get_exchange(rabbit.EXCHANGE_DEAD)
    for n in range(3):
        message = aio_pika.Message(f"dead {n}".encode(), delivery_mode=2)
        await dead.publish(message, routing_key=rabbit.ROUTING_KEY_DEAD, mandatory=True)
    work = await channel.get_queue(rabbit.QUEUE_WORK)
    await work.consume(_ignore, no_ack=True)
    return topology


def _probe_settings(server: RabbitServer, vhost: str, secrets_dir: Path) -> DiagSettings:
    return DiagSettings(
        secrets_dir=secrets_dir,
        amqp_host=server.host,
        amqp_port=server.port,
        amqp_user=server.user,
        amqp_vhost=vhost,
    )


async def test_probe_reads_depths_with_passive_declarations(
    rabbit_server: RabbitServer, vhost: str, busy: AbstractRobustConnection, tmp_path: Path
) -> None:
    probe = diag.AmqpProbe(_probe_settings(rabbit_server, vhost, tmp_path), rabbit_server.password)
    names = (*diag.QUEUES, "payments.absent")
    assert await probe.queues(names) == {
        rabbit.QUEUE_WORK: diag.QueueStats(messages=0, consumers=1),
        rabbit.QUEUE_DLQ: diag.QueueStats(messages=3, consumers=0),
        "payments.absent": None,
    }
    # a passive declaration never creates anything
    assert "payments.absent" not in await rabbit_server.queues(vhost)


async def test_probe_of_a_vhost_without_topology(
    rabbit_server: RabbitServer, vhost: str, tmp_path: Path
) -> None:
    probe = diag.AmqpProbe(_probe_settings(rabbit_server, vhost, tmp_path), rabbit_server.password)
    report = await diag.probe_broker(probe)
    assert report == diag.BrokerReport("ok", dict.fromkeys(diag.QUEUES))
    checks = diag.evaluate(_empty_summary(), report)
    assert {c.name: c.verdict for c in checks}["dlq_depth"] is diag.Verdict.FAIL
    assert await rabbit_server.queues(vhost) == {}


def _empty_summary() -> diag.DbSummary:
    now = datetime.now(UTC)
    return diag.DbSummary(
        now=now,
        payments=diag.count_payments([]),
        outbox=diag.count_outbox([]),
        backlog=diag.Backlog(0, 0, 0, 0, None),
        stuck_count=0,
        oldest_stuck_at=None,
        stuck_rows=(),
        old_rows=0,
        delivery=diag.Delivery(60, 0, None, None),
        connections=diag.Connections(0, 0),
    )


async def test_wrong_broker_password_is_reported_by_class_name(
    rabbit_server: RabbitServer, vhost: str, tmp_path: Path
) -> None:
    wrong = secrets.token_hex(32)
    probe = diag.AmqpProbe(_probe_settings(rabbit_server, vhost, tmp_path), SecretStr(wrong))
    report = await diag.probe_broker(probe)
    assert report.state == "unavailable"
    assert report.error is not None
    assert wrong not in report.error
    assert rabbit_server.password.get_secret_value() not in report.error


async def test_cli_with_the_broker(
    env: Db,
    rabbit_server: RabbitServer,
    vhost: str,
    busy: AbstractRobustConnection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    password = rabbit_server.password.get_secret_value()
    (env.secrets_dir / "amqp_password").write_text(password, encoding="utf-8")
    monkeypatch.setenv("AMQP_HOST", rabbit_server.host)
    monkeypatch.setenv("AMQP_PORT", str(rabbit_server.port))
    monkeypatch.setenv("AMQP_USER", rabbit_server.user)
    monkeypatch.setenv("AMQP_VHOST", vhost)
    code, out, err = await cli("--json")
    assert (code, err) == (1, "")  # three messages in the DLQ
    document = json.loads(out)
    assert document["dlq_depth"] == 3
    checks = {check["name"]: check["verdict"] for check in document["checks"]}
    assert checks == {
        "stuck_rows": "ok",
        "unpublishable_rows": "ok",
        "publish_lag_seconds": "ok",
        "orphaned_payments": "ok",
        "dlq_depth": "fail",
        "consumers": "ok",
    }
    assert password not in out
