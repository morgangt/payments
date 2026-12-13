"""PgPaymentRepository against a real PostgreSQL 17 (spec §2.2, §3.3, §4.1, §4.2, §5.3)."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from payments.application.ports import StorageError, StorageUnavailable
from payments.db import repo as repo_module
from payments.db.models import SCHEMA_REVISION
from payments.db.repo import OUTBOX_CHANNEL, PgPaymentRepository
from payments.db.session import API_COMMAND_TIMEOUT_SECONDS, database_engine
from payments.domain.constants import FailureCode, PaymentStatus, TaskKind, WebhookStatus
from payments.settings import ApiSettings
from tests.integration import pg
from tests.integration.conftest import api_settings_for
from tests.integration.support import (
    count_by_key,
    db_events,
    finish,
    hold_key,
    new_key,
    new_payment,
    outbox_rows,
    payment_row,
    wait_for_lock_waiters,
)

pytestmark = pytest.mark.integration


def _engine(settings: ApiSettings) -> AsyncEngine:
    return database_engine(
        settings,
        settings.load_db_password(),
        application_name="payments-it",
        command_timeout=API_COMMAND_TIMEOUT_SECONDS,
    )


def _assert_opaque(
    exc: pytest.ExceptionInfo[StorageUnavailable] | pytest.ExceptionInfo[StorageError],
) -> None:
    # Nothing from the driver travels with the exception: no SQL, no parameters, no DSN.
    assert str(exc.value) == ""
    assert exc.value.__cause__ is None
    assert exc.value.__context__ is None  # not even kept behind ``from None``


async def test_t1_writes_payment_and_first_task_together(
    repo: PgPaymentRepository, admin: Any
) -> None:
    payment = new_payment(simulate_decline=True)
    created, match = await repo.create(payment)

    assert created is True
    assert match.payment_id == payment.payment_id
    assert match.request_hash == payment.request_hash
    assert match.status is PaymentStatus.PENDING
    row = await payment_row(admin, payment.idempotency_key)
    assert row["id"] == payment.payment_id
    assert (row["amount"], row["currency"]) == (Decimal("1500.00"), "RUB")
    assert (row["status"], row["webhook_status"]) == ("pending", "not_ready")
    assert (row["process_attempts"], row["webhook_attempts"]) == (0, 0)
    assert row["simulate_decline"] is True
    assert row["failure_code"] is None
    assert row["processed_at"] is None
    assert row["event_id"] is None
    assert row["created_at"] == row["updated_at"] == match.created_at
    assert match.created_at.utcoffset() is not None

    [task] = await outbox_rows(admin, payment.payment_id)
    assert task["id"] == payment.task_id
    assert (task["kind"], task["attempt"]) == (TaskKind.PAYMENT_PROCESS.value, 1)
    assert task["request_id"] == payment.request_id
    # One transaction, one clock (spec §2.2).
    assert task["created_at"] == task["available_at"] == task["publish_after"] == row["created_at"]
    assert task["publish_attempts"] == 0
    assert task["lease_token"] is None
    assert task["lease_until"] is None
    assert task["published_at"] is None
    assert task["handled_at"] is None


@pytest.mark.case("OB-01")
async def test_failed_task_insert_rolls_back_the_payment(
    repo: PgPaymentRepository, admin: Any
) -> None:
    payment = new_payment()
    # The envelope names another message id: ck_payload_ids rejects the outbox row.
    broken = replace(payment, task_payload={**payment.task_payload, "message_id": str(uuid7())})

    with pytest.raises(StorageError) as exc:
        await repo.create(broken)

    _assert_opaque(exc)
    assert await count_by_key(admin, payment.idempotency_key) == 0
    assert await outbox_rows(admin, payment.payment_id) == []
    # The key is not taken: the same request goes through afterwards.
    created, _ = await repo.create(payment)
    assert created is True


async def test_lost_race_returns_the_committed_owner(repo: PgPaymentRepository, admin: Any) -> None:
    first = new_payment()
    second = new_payment(first.idempotency_key)

    await repo.create(first)
    created, match = await repo.create(second)  # skips find_by_key: the ON CONFLICT path

    assert created is False
    assert match.payment_id == first.payment_id
    assert await count_by_key(admin, first.idempotency_key) == 1
    assert len(await outbox_rows(admin, first.payment_id)) == 1
    assert await outbox_rows(admin, second.payment_id) == []


@pytest.mark.case("API-08")
async def test_keys_are_case_sensitive(repo: PgPaymentRepository) -> None:
    key = new_key("Case")
    upper = new_payment(key.upper())
    lower = new_payment(key.lower())

    assert (await repo.create(upper))[0] is True
    assert (await repo.create(lower))[0] is True
    found_upper = await repo.find_by_key(upper.idempotency_key)
    found_lower = await repo.find_by_key(lower.idempotency_key)
    assert found_upper is not None
    assert found_lower is not None
    assert found_upper.payment_id == upper.payment_id
    assert found_lower.payment_id == lower.payment_id
    assert await repo.find_by_key(key.swapcase()) is None


async def test_find_by_key_sees_the_current_status(repo: PgPaymentRepository, admin: Any) -> None:
    payment = new_payment()
    await repo.create(payment)
    await finish(admin, payment.payment_id, "failed")

    match = await repo.find_by_key(payment.idempotency_key)

    assert match is not None
    assert match.status is PaymentStatus.FAILED
    assert match.request_hash == payment.request_hash


async def test_get_returns_the_stored_payment(repo: PgPaymentRepository) -> None:
    metadata = {"order": {"id": "1042", "tags": [3, 1, 2]}, "ok": True, "n": None, "f": 1.5}
    payment = new_payment(metadata=metadata, description="  пробелы  ")
    await repo.create(payment)

    record = await repo.get(payment.payment_id)

    assert record is not None
    assert record.payment_id == payment.payment_id
    assert record.amount == Decimal("1500.00")
    assert record.currency == "RUB"
    assert record.description == "  пробелы  "
    assert record.metadata == metadata
    assert record.metadata["order"]["tags"] == [3, 1, 2]
    assert record.webhook_url == payment.webhook_url
    assert record.status is PaymentStatus.PENDING
    assert record.failure_code is None
    assert record.webhook_status is WebhookStatus.NOT_READY
    assert record.webhook_attempts == 0
    assert (record.processed_at, record.event_id, record.next_attempt_at) == (None, None, None)
    assert record.delivered_at is None
    assert await repo.get(uuid7()) is None


async def test_get_maps_a_finished_payment(repo: PgPaymentRepository, admin: Any) -> None:
    payment = new_payment()
    await repo.create(payment)
    await finish(admin, payment.payment_id, "failed")

    record = await repo.get(payment.payment_id)

    assert record is not None
    assert record.status is PaymentStatus.FAILED
    assert record.failure_code is FailureCode.DECLINED
    assert record.webhook_status is WebhookStatus.SCHEDULED
    assert record.processed_at is not None
    assert record.event_id is not None
    assert record.next_attempt_at is not None


@pytest.mark.parametrize(
    "changes",
    [
        {"currency": "GBP"},
        {"amount": Decimal("0.00")},
        {"request_hash": b"\x00" * 31},
        {"idempotency_key": "bad key"},
        {"description": "x" * 501},
    ],
    ids=["currency", "amount", "request_hash", "idempotency_key", "description_length"],
)
async def test_rejected_row_is_an_error_not_an_outage(
    repo: PgPaymentRepository,
    admin: Any,
    caplog: pytest.LogCaptureFixture,
    changes: dict[str, Any],
) -> None:
    payment = new_payment(**changes)

    with pytest.raises(StorageError) as exc:
        await repo.create(payment)

    _assert_opaque(exc)
    assert await outbox_rows(admin, payment.payment_id) == []
    [event] = db_events(caplog.records, "db.failed")
    assert event["component"] == "create"
    # A retry would fail the same way: CHECK (23514) or a too long value (22001).
    assert event["error_code"] in {"IntegrityError:23514", "DataError:22001"}
    assert db_events(caplog.records) == []


async def test_unique_violation_other_than_the_key_is_not_a_replay(
    repo: PgPaymentRepository, caplog: pytest.LogCaptureFixture
) -> None:
    first = new_payment()
    await repo.create(first)
    clash = new_payment(payment_id=first.payment_id)  # another key, the same primary key

    with pytest.raises(StorageError) as exc:
        await repo.create(clash)

    _assert_opaque(exc)
    assert db_events(caplog.records, "db.failed")[-1]["error_code"] == "IntegrityError:23505"


async def test_missing_privilege_is_an_error_not_an_outage(
    repo: PgPaymentRepository, admin: Any, caplog: pytest.LogCaptureFixture
) -> None:
    payment = new_payment()
    await admin.execute(f"REVOKE INSERT ON outbox FROM {pg.API_ROLE}")
    try:
        with pytest.raises(StorageError) as exc:
            await repo.create(payment)
    finally:
        await admin.execute(f"GRANT INSERT ON outbox TO {pg.API_ROLE}")

    _assert_opaque(exc)
    [record] = [r for r in caplog.records if r.getMessage() == "db.failed"]
    assert record.levelno == logging.ERROR
    assert record.fields == {  # type: ignore[attr-defined]
        "component": "create",
        "error_code": "ProgrammingError:42501",
    }
    assert await count_by_key(admin, payment.idempotency_key) == 0  # T1 rolled back


@pytest.mark.case("IDE-08")
@pytest.mark.parametrize("outcome", ["ROLLBACK", "COMMIT"])
async def test_waiting_insert_follows_the_first_transaction(
    repo: PgPaymentRepository, pg_server: pg.PgServer, admin: Any, outcome: str
) -> None:
    key = new_key()
    holder = await pg_server.connect()
    try:
        held = await hold_key(holder, key)
        mine = new_payment(key)
        waiting = asyncio.create_task(repo.create(mine))
        await wait_for_lock_waiters(admin, 1)
        await holder.execute(outcome)
        created, match = await asyncio.wait_for(waiting, 5)
    finally:
        await holder.close()

    if outcome == "ROLLBACK":
        # The key was never lost: the waiting transaction became its owner.
        assert created is True
        assert match.payment_id == mine.payment_id
        assert len(await outbox_rows(admin, mine.payment_id)) == 1
    else:
        assert created is False
        assert match.payment_id == held.payment_id
        assert await outbox_rows(admin, mine.payment_id) == []
    assert await count_by_key(admin, key) == 1


@pytest.mark.case("IDE-10")
async def test_lock_held_past_lock_timeout_is_unavailable(
    repo: PgPaymentRepository, pg_server: pg.PgServer, caplog: pytest.LogCaptureFixture
) -> None:
    key = new_key()
    holder = await pg_server.connect()
    try:
        await hold_key(holder, key)
        started = time.monotonic()
        with pytest.raises(StorageUnavailable) as exc:
            await repo.create(new_payment(key))
        elapsed = time.monotonic() - started
        await holder.execute("ROLLBACK")
    finally:
        await holder.close()

    _assert_opaque(exc)
    assert 2.5 <= elapsed < 5  # the API role's lock_timeout is 3 s
    assert db_events(caplog.records)[-1]["error_code"] == "lock_timeout"
    # Retrying with the same key is safe once the lock is gone.
    assert (await repo.create(new_payment(key)))[0] is True


async def test_statement_timeout_is_unavailable(
    pg_server: pg.PgServer, caplog: pytest.LogCaptureFixture
) -> None:
    engine = _engine(api_settings_for(pg_server, db_user=pg.SLOW_API_ROLE))
    slow = PgPaymentRepository(engine)
    key = new_key()
    holder = await pg_server.connect()
    try:
        await hold_key(holder, key)
        started = time.monotonic()
        with pytest.raises(StorageUnavailable) as exc:
            await slow.create(new_payment(key))
        elapsed = time.monotonic() - started
    finally:
        await holder.close()
        await engine.dispose()

    _assert_opaque(exc)
    assert elapsed < 2
    assert db_events(caplog.records)[-1]["error_code"] == "statement_timeout"


async def test_exhausted_pool_is_unavailable_within_the_pool_timeout(
    pg_server: pg.PgServer, caplog: pytest.LogCaptureFixture
) -> None:
    settings = api_settings_for(
        pg_server, db_pool_size=1, db_pool_max_overflow=0, db_pool_timeout_seconds=0.3
    )
    engine = _engine(settings)
    small = PgPaymentRepository(engine)
    try:
        async with engine.connect() as busy:
            await busy.execute(sa.text("SELECT 1"))
            started = time.monotonic()
            with pytest.raises(StorageUnavailable) as exc:
                await small.get(uuid7())
            elapsed = time.monotonic() - started
        # The connection is back: the pool serves again.
        assert await small.get(uuid7()) is None
    finally:
        await engine.dispose()

    _assert_opaque(exc)
    assert 0.25 <= elapsed < 2
    assert db_events(caplog.records)[-1]["error_code"] == "pool_timeout"


async def _closed_address() -> tuple[str, int]:
    """A local port that was just closed, with its host: closed there, not on the server's."""
    server = await asyncio.start_server(lambda r, w: None, pg.HOST, 0)
    port: int = server.sockets[0].getsockname()[1]
    server.close()
    await server.wait_closed()
    return pg.HOST, port


async def test_unreachable_database_is_unavailable(
    pg_server: pg.PgServer, caplog: pytest.LogCaptureFixture
) -> None:
    host, port = await _closed_address()
    engine = _engine(api_settings_for(pg_server, db_host=host, db_port=port))
    down = PgPaymentRepository(engine)
    try:
        for call in (
            down.find_by_key(new_key()),
            down.create(new_payment()),
            down.get(uuid7()),
            down.ready(),
        ):
            with pytest.raises(StorageUnavailable) as exc:
                await call
            _assert_opaque(exc)
    finally:
        await engine.dispose()

    events = db_events(caplog.records)
    assert [e["component"] for e in events[-4:]] == ["find_by_key", "create", "get", "ready"]
    assert {e["error_code"] for e in events[-4:]} == {"connection_failed"}


async def test_wrong_password_is_unavailable_and_not_echoed(
    pg_server: pg.PgServer, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    wrong = "0" * 64
    (tmp_path / "db_api_password").write_text(wrong, encoding="utf-8")
    engine = _engine(api_settings_for(pg_server, secrets_dir=tmp_path))
    try:
        with pytest.raises(StorageUnavailable) as exc:
            await PgPaymentRepository(engine).get(uuid7())
    finally:
        await engine.dispose()

    _assert_opaque(exc)
    assert wrong not in caplog.text
    assert pg_server.passwords[pg.API_ROLE] not in caplog.text


async def test_ready_checks_the_schema_revision(
    repo: PgPaymentRepository, admin: Any, caplog: pytest.LogCaptureFixture
) -> None:
    assert await repo.ready() is True
    try:
        await admin.execute("UPDATE alembic_version SET version_num = '0000'")
        assert await repo.ready() is False
        await admin.execute("DELETE FROM alembic_version")
        assert await repo.ready() is False
    finally:
        await admin.execute("DELETE FROM alembic_version")
        await admin.execute("INSERT INTO alembic_version VALUES ($1)", SCHEMA_REVISION)
    assert await repo.ready() is True
    mismatches = [
        dict(record.fields)  # type: ignore[attr-defined]
        for record in caplog.records
        if record.getMessage() == "health.schema_mismatch"
    ]
    assert mismatches == [{"count": 1, "revision": "0000"}, {"count": 0}]


async def test_ready_is_bounded_and_the_pool_recovers(
    repo: PgPaymentRepository, pg_server: pg.PgServer, caplog: pytest.LogCaptureFixture
) -> None:
    locker = await pg_server.connect()
    try:
        await locker.execute("BEGIN")
        await locker.execute("LOCK TABLE alembic_version IN ACCESS EXCLUSIVE MODE")
        started = time.monotonic()
        with pytest.raises(StorageUnavailable):
            await repo.ready()
        elapsed = time.monotonic() - started
        await locker.execute("ROLLBACK")
    finally:
        await locker.close()

    assert 0.9 <= elapsed < 2  # 1 s bound, far below lock_timeout
    assert db_events(caplog.records)[-1]["error_code"] == "client_timeout"
    for _ in range(3):  # the cancelled connection does not poison the pool
        assert await repo.ready() is True


async def test_pool_recovers_after_the_server_drops_connections(
    repo: PgPaymentRepository, admin: Any
) -> None:
    await repo.get(uuid7())
    await admin.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
        "payments-it",
    )
    # pre-ping replaces the dead connection instead of failing the request.
    assert await repo.get(uuid7()) is None
    assert await repo.ready() is True


async def test_notify_after_commit_only_for_a_new_payment(
    repo: PgPaymentRepository, pg_server: pg.PgServer
) -> None:
    listener = await pg_server.connect()
    received: asyncio.Queue[str] = asyncio.Queue()
    await listener.add_listener(OUTBOX_CHANNEL, lambda *args: received.put_nowait(args[2]))
    try:
        payment = new_payment()
        await repo.create(payment)
        assert await asyncio.wait_for(received.get(), 5) == OUTBOX_CHANNEL

        await repo.create(new_payment(payment.idempotency_key))  # lost race: nothing new
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(received.get(), 0.5)

        await repo.create(new_payment())
        assert await asyncio.wait_for(received.get(), 5) == OUTBOX_CHANNEL
        with pytest.raises(TimeoutError):  # exactly one per new payment
            await asyncio.wait_for(received.get(), 0.5)
    finally:
        await listener.close()


async def test_failed_notify_does_not_undo_the_payment(
    repo: PgPaymentRepository,
    admin: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(repo_module, "_NOTIFY", sa.text("SELECT 1 / 0"))
    payment = new_payment()

    created, match = await repo.create(payment)

    assert created is True
    assert match.payment_id == payment.payment_id
    assert await count_by_key(admin, payment.idempotency_key) == 1
    assert any(record.getMessage() == "outbox.notify_failed" for record in caplog.records)
