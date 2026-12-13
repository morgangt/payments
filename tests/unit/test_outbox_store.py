"""Pure parts of the outbox lease store: row verification, error mapping, backoff wiring.

The SQL itself runs against PostgreSQL in ``tests/integration/test_outbox_lease.py``.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import asyncpg
import pytest
from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import exc as sa_exc
from sqlalchemy.ext.asyncio import create_async_engine

from payments.application.ports import StorageUnavailable
from payments.db.outbox import (
    ClaimedTask,
    CorruptTask,
    InvalidTask,
    Lease,
    OutboxStorageError,
    OutboxStore,
    PublishFailure,
    StorageErrorCode,
    classify_db_error,
    default_jitter_ms,
    verify_task,
)
from payments.db.repo import transient_state
from payments.domain.constants import PUBLISH_BACKOFF_JITTER_MS, TaskKind
from payments.domain.messages import AnyEnvelope, build_envelope

pytestmark = pytest.mark.unit

OUTBOX_ID = uuid.uuid7()
PAYMENT_ID = uuid.uuid7()
EVENT_ID = str(uuid.uuid7())
SOURCE_ID = str(uuid.uuid7())


def _envelope(kind: TaskKind, attempt: int = 1) -> AnyEnvelope:
    extra: dict[str, str] = {}
    if kind in {TaskKind.WEBHOOK_SEND, TaskKind.WEBHOOK_DEAD}:
        extra["event_id"] = EVENT_ID
    if kind is TaskKind.PAYMENT_DEAD:
        extra |= {"reason": "processing_exhausted", "source_message_id": SOURCE_ID}
    if kind is TaskKind.WEBHOOK_DEAD:
        extra |= {"reason": "http_5xx", "source_message_id": SOURCE_ID}
    return build_envelope(
        kind=kind,
        message_id=str(OUTBOX_ID),
        payment_id=str(PAYMENT_ID),
        attempt=attempt,
        **extra,
    )


def _verify(payload: object, *, kind: str, attempt: int, **ids: UUID) -> AnyEnvelope:
    return verify_task(
        outbox_id=ids.get("outbox_id", OUTBOX_ID),
        payment_id=ids.get("payment_id", PAYMENT_ID),
        kind=kind,
        attempt=attempt,
        payload=payload,
    )


# --- verify_task --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "attempt"),
    [
        (TaskKind.PAYMENT_PROCESS, 1),
        (TaskKind.PAYMENT_PROCESS, 3),
        (TaskKind.WEBHOOK_SEND, 2),
        (TaskKind.PAYMENT_DEAD, 3),
        (TaskKind.WEBHOOK_DEAD, 3),
    ],
)
def test_stored_envelope_of_every_kind_is_accepted(kind: TaskKind, attempt: int) -> None:
    envelope = _envelope(kind, attempt)
    payload = envelope.model_dump(mode="json")
    assert _verify(payload, kind=kind.value, attempt=attempt) == envelope


def _process_payload(**changes: Any) -> dict[str, Any]:
    payload = _envelope(TaskKind.PAYMENT_PROCESS).model_dump(mode="json")
    payload.update(changes)
    return payload


@pytest.mark.parametrize(
    "payload",
    [
        None,
        [],
        "payload",
        {},
        _process_payload(extra="value"),
        _process_payload(version=2),
        _process_payload(version=1.0),
        _process_payload(version=True),
        _process_payload(attempt=True),
        _process_payload(attempt=1.0),
        _process_payload(attempt="1"),
        _process_payload(kind="webhook.send"),
        _process_payload(message_id=str(OUTBOX_ID).upper()),
        _process_payload(message_id=str(uuid.uuid7())),
        _process_payload(payment_id=str(uuid.uuid7())),
        _process_payload(event_id=EVENT_ID),
        {k: v for k, v in _process_payload().items() if k != "version"},
    ],
    # The payloads hold fresh UUIDs; IDs must be the same in every process (mutmut).
    ids=[
        "none",
        "list",
        "string",
        "empty",
        "extra-field",
        "version-2",
        "version-float",
        "version-bool",
        "attempt-bool",
        "attempt-float",
        "attempt-string",
        "other-kind",
        "uppercase-message-id",
        "other-message-id",
        "other-payment-id",
        "event-id",
        "no-version",
    ],
)
def test_payload_that_differs_from_the_envelope_is_rejected(payload: object) -> None:
    with pytest.raises(InvalidTask):
        _verify(payload, kind="payment.process", attempt=1)


def test_payload_must_match_the_columns() -> None:
    payload = _process_payload()
    with pytest.raises(InvalidTask):
        _verify(payload, kind="payment.process", attempt=2)
    with pytest.raises(InvalidTask):
        _verify(payload, kind="webhook.send", attempt=1)
    with pytest.raises(InvalidTask):
        _verify(payload, kind="payment.unknown", attempt=1)
    with pytest.raises(InvalidTask):
        _verify(payload, kind="payment.process", attempt=1, outbox_id=uuid.uuid7())
    with pytest.raises(InvalidTask):
        _verify(payload, kind="payment.process", attempt=1, payment_id=uuid.uuid7())


_JSON = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False) | st.text(),
    lambda children: st.lists(children, max_size=3) | st.dictionaries(st.text(), children),
    max_leaves=5,
)


@given(key=st.sampled_from(sorted(_process_payload())) | st.text(max_size=8), value=_JSON)
def test_any_altered_payload_is_rejected_or_identical(key: str, value: object) -> None:
    payload = _process_payload()
    payload[key] = value
    try:
        envelope = _verify(payload, kind="payment.process", attempt=1)
    except InvalidTask:
        return
    # Accepted only when the alteration changed nothing, type included.
    assert payload == _process_payload()
    assert type(payload[key]) is type(_process_payload()[key])
    assert envelope.model_dump(mode="json") == payload


# --- error mapping ------------------------------------------------------------------------


class _DriverError(Exception):
    def __init__(self, sqlstate: str | None) -> None:
        super().__init__("SELECT secret_column FROM outbox WHERE token = 'secret-value'")
        self.sqlstate = sqlstate


def _wrapped(orig: BaseException, *, invalidated: bool = False) -> sa_exc.DBAPIError:
    return sa_exc.DBAPIError(
        "UPDATE outbox SET x = $1",
        {"token": "secret-value"},
        orig,
        connection_invalidated=invalidated,
    )


@pytest.mark.parametrize(
    ("sqlstate", "code"),
    [
        ("55P03", StorageErrorCode.LOCK_TIMEOUT),
        ("57014", StorageErrorCode.STATEMENT_TIMEOUT),
        ("08006", StorageErrorCode.CONNECTION),
        ("08001", StorageErrorCode.CONNECTION),
        ("57P01", StorageErrorCode.CONNECTION),
        ("57P02", StorageErrorCode.CONNECTION),
        ("57P03", StorageErrorCode.CONNECTION),
        ("25P03", StorageErrorCode.CONNECTION),
        ("53300", StorageErrorCode.RESOURCES),
        ("53100", StorageErrorCode.RESOURCES),
        ("53200", StorageErrorCode.RESOURCES),
        ("28P01", StorageErrorCode.AUTH),
        ("28000", StorageErrorCode.AUTH),
        ("23505", StorageErrorCode.INTEGRITY),
        ("23514", StorageErrorCode.INTEGRITY),
        ("42501", StorageErrorCode.ERROR),
        ("XX000", StorageErrorCode.ERROR),
        # Faults of the server itself (payments.db.repo.SERVER_FAULTS): logged at ERROR.
        ("58000", StorageErrorCode.SERVER_FAULT),
        ("58030", StorageErrorCode.SERVER_FAULT),
        # A COMMIT that may have taken effect, unlike a rollback.
        ("40003", StorageErrorCode.COMPLETION_UNKNOWN),
        # The rest of the shared transient list (payments.db.repo.transient_state).
        ("40001", StorageErrorCode.TRANSIENT),
        ("40P01", StorageErrorCode.TRANSIENT),
        ("57000", StorageErrorCode.TRANSIENT),
        ("25P04", StorageErrorCode.TRANSIENT),
        ("25006", StorageErrorCode.TRANSIENT),
        ("57P04", StorageErrorCode.CONNECTION),
        # Not in it: they repeat.
        ("40002", StorageErrorCode.ERROR),
        ("58P01", StorageErrorCode.ERROR),
    ],
)
def test_sqlstate_is_classified(sqlstate: str, code: StorageErrorCode) -> None:
    assert classify_db_error(_DriverError(sqlstate)) is code
    assert classify_db_error(_wrapped(_DriverError(sqlstate))) is code
    # The adapter error without a copied sqlstate, chaining asyncpg's exception.
    adapter = Exception("translated")
    adapter.__cause__ = _DriverError(sqlstate)
    assert classify_db_error(_wrapped(adapter)) is code
    # Only the outer exception's cause carries it.
    outer = _wrapped(Exception("translated"))
    outer.__cause__ = _DriverError(sqlstate)
    assert classify_db_error(outer) is code


@pytest.mark.parametrize(
    ("exc", "code"),
    [
        (sa_exc.TimeoutError("QueuePool limit reached"), StorageErrorCode.POOL_TIMEOUT),
        (ConnectionRefusedError("connect"), StorageErrorCode.CONNECTION),
        (TimeoutError(), StorageErrorCode.CONNECTION),
        (asyncpg.InterfaceError("connection is closed"), StorageErrorCode.CONNECTION),
        (_wrapped(_DriverError(None), invalidated=True), StorageErrorCode.CONNECTION),
        (_wrapped(asyncpg.InterfaceError("closed")), StorageErrorCode.CONNECTION),
        (sa_exc.InterfaceError("SELECT 1", {}, Exception()), StorageErrorCode.CONNECTION),
        (_wrapped(_DriverError(None)), StorageErrorCode.ERROR),
        (sa_exc.ProgrammingError("SELECT 1", {}, Exception()), StorageErrorCode.ERROR),
        (_DriverError(None), StorageErrorCode.ERROR),
        (RuntimeError("other"), StorageErrorCode.ERROR),
    ],
    ids=lambda value: type(value).__name__ if isinstance(value, BaseException) else str(value),
)
def test_other_failures_are_classified(exc: BaseException, code: StorageErrorCode) -> None:
    assert classify_db_error(exc) is code


def test_storage_error_carries_only_the_code() -> None:
    error = OutboxStorageError(StorageErrorCode.LOCK_TIMEOUT)
    assert isinstance(error, StorageUnavailable)
    assert str(error) == "db_lock_timeout"
    assert error.args == ("db_lock_timeout",)
    assert error.code is StorageErrorCode.LOCK_TIMEOUT


class _FailingEngine:
    """Engine stand-in whose transaction fails like a dropped server connection."""

    def __init__(self, exc: BaseException) -> None:
        self.exc = exc

    def begin(self) -> Any:
        raise self.exc


@pytest.mark.parametrize(
    "exc",
    [
        _wrapped(_DriverError("08006")),
        OSError("connect call failed ('10.0.0.1', 5432)"),
        _wrapped(_DriverError("55P03")),
    ],
)
async def test_store_maps_errors_without_leaking_sql(exc: BaseException) -> None:
    store = OutboxStore(_FailingEngine(exc), lease_seconds=30)  # type: ignore[arg-type]
    lease = Lease(OUTBOX_ID, uuid.uuid7(), 1)
    for operation in (
        store.claim_next(),
        store.mark_published(lease),
        store.record_failure(lease, PublishFailure.NACK),
        store.release(lease),
        store.extend_lease(lease),
        store.backlog(),
    ):
        with pytest.raises(OutboxStorageError) as caught:
            await operation
        error = caught.value
        # Not even an implicit context: a full traceback would print the SQL of the original.
        assert error.__cause__ is None
        assert error.__context__ is None
        assert "secret" not in str(error)
        assert "outbox" not in str(error)
        assert "10.0.0.1" not in repr(error)


async def test_unexpected_errors_are_not_swallowed() -> None:
    store = OutboxStore(_FailingEngine(KeyError("bug")), lease_seconds=30)  # type: ignore[arg-type]
    with pytest.raises(KeyError):
        await store.claim_next()


async def test_lease_must_be_positive() -> None:
    engine = create_async_engine("postgresql+asyncpg://user@db.invalid/payments")
    try:
        with pytest.raises(ValueError, match="positive"):
            OutboxStore(engine, lease_seconds=0)
        OutboxStore(engine, lease_seconds=1)
    finally:
        await engine.dispose()


# --- claimed task, jitter ------------------------------------------------------------------


def _claimed(overdue: float) -> ClaimedTask:
    envelope = _envelope(TaskKind.WEBHOOK_SEND)
    return ClaimedTask(
        lease=Lease(OUTBOX_ID, uuid.uuid7(), 3),
        payment_id=PAYMENT_ID,
        kind=TaskKind.WEBHOOK_SEND,
        attempt=1,
        request_id=uuid.uuid7(),
        envelope=envelope,
        overdue_seconds=overdue,
    )


def test_claimed_task_publishes_the_canonical_envelope() -> None:
    task = _claimed(0.0)
    assert task.outbox_id == OUTBOX_ID
    assert task.body == task.envelope.to_bytes()
    assert task.body.startswith(b'{"attempt":1,"event_id":')


@pytest.mark.parametrize(("overdue", "delayed"), [(0.0, False), (60.0, False), (60.001, True)])
def test_delay_warning_after_a_minute(overdue: float, delayed: bool) -> None:
    assert _claimed(overdue).delayed is delayed


def test_default_jitter_covers_the_whole_range() -> None:
    seen = {default_jitter_ms() for _ in range(5000)}
    assert min(seen) >= 0
    assert max(seen) <= PUBLISH_BACKOFF_JITTER_MS
    assert len(seen) > PUBLISH_BACKOFF_JITTER_MS // 2


@pytest.mark.case("OB-10")
def test_publish_failure_codes_fit_the_column_and_the_log() -> None:
    for failure in PublishFailure:
        assert len(failure.value) <= 64
        assert failure.value.replace("_", "").isalpha()
        assert failure.value.islower()


class _Result:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self._row = row
        self.rowcount = 1

    def mappings(self) -> _Result:
        return self

    def first(self) -> dict[str, Any] | None:
        return self._row


class _ScriptedEngine:
    """Engine stand-in: each statement gets the next scripted row (the claim, then the UPDATE)."""

    def __init__(self, *rows: dict[str, Any] | None) -> None:
        self.rows = list(rows)

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[_ScriptedEngine]:
        yield self

    async def execute(self, _statement: object) -> _Result:
        return _Result(self.rows.pop(0))


def _claimed_corrupt_row(previous_error: str | None) -> dict[str, Any]:
    payload = _envelope(TaskKind.PAYMENT_PROCESS).model_dump(mode="json")
    return {
        "id": OUTBOX_ID,
        "payment_id": PAYMENT_ID,
        "kind": TaskKind.PAYMENT_PROCESS.value,
        "attempt": 1,
        "payload": payload | {"webhook_url": "https://attacker.example/"},
        "request_id": uuid.uuid7(),
        "publish_attempts": 8,
        "last_publish_error": previous_error,
        "overdue_seconds": 300.0,
    }


@pytest.mark.parametrize(
    ("previous_error", "level"),
    [
        (None, logging.ERROR),
        (PublishFailure.BROKER_UNAVAILABLE.value, logging.ERROR),
        (PublishFailure.INVALID_TASK.value, logging.WARNING),
    ],
)
async def test_corrupt_row_is_an_error_when_found_then_a_warning(
    previous_error: str | None, level: int, caplog: pytest.LogCaptureFixture
) -> None:
    # A corrupt row is claimed again after every backoff, about once a minute: the alarm is
    # raised once, the following claims only warn (diag keeps listing the row).
    engine = _ScriptedEngine(_claimed_corrupt_row(previous_error), None)
    store = OutboxStore(engine, lease_seconds=30, jitter_ms=lambda: 0)  # type: ignore[arg-type]
    with pytest.raises(CorruptTask):
        await store.claim_next()
    [record] = [r for r in caplog.records if r.getMessage() == "outbox.invalid_task"]
    assert record.levelno == level
    fields: dict[str, Any] = record.fields  # type: ignore[attr-defined]
    assert fields == {"outbox_id": OUTBOX_ID, "payment_id": PAYMENT_ID, "publish_attempts": 8}
    assert "attacker" not in caplog.text
    assert engine.rows == []  # invalid_task recorded with the backoff


@given(st.text(alphabet="0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ", min_size=5, max_size=5))
def test_publisher_codes_follow_the_shared_transient_list(sqlstate: str) -> None:
    # Only the log category is the Publisher's own; what is transient is the API's and the
    # worker's list.
    code = classify_db_error(_wrapped(_DriverError(sqlstate)))
    transient = transient_state(sqlstate) is not None
    assert (code not in {StorageErrorCode.INTEGRITY, StorageErrorCode.ERROR}) is transient
