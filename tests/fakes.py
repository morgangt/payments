"""In-memory test doubles. Never imported by runtime code."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID, uuid7

from payments.adapters.gateway import EmulatedGateway
from payments.adapters.http_transport import DeliveryResult, status_error
from payments.application.ports import (
    GatewayOutcome,
    GatewayRequest,
    KeyMatch,
    NewOutboxRow,
    NewPayment,
    PaymentRecord,
    StorageConflict,
    StorageUnavailable,
    StoredPayment,
    StoredTask,
    TaskSnapshot,
)
from payments.application.process_task import IncomingMessage
from payments.domain.canonical import canonical_bytes
from payments.domain.constants import (
    MAX_ATTEMPTS,
    MOCK_WEBHOOK_URL,
    DeliveryError,
    GatewayFailureMode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.errors import InvalidTransition
from payments.domain.messages import build_envelope
from payments.domain.transitions import DeliveryDecision, ProcessDecision, validate_state


@dataclass
class FakeRepository:
    """Mimics T1 semantics: unique key, payment and first task inserted together."""

    payments: dict[UUID, PaymentRecord] = field(default_factory=dict)
    keys: dict[str, tuple[UUID, bytes]] = field(default_factory=dict)
    tasks: list[dict[str, Any]] = field(default_factory=list)
    inserted: list[NewPayment] = field(default_factory=list)
    unavailable: bool = False
    is_ready: bool = True
    now: datetime = field(default_factory=lambda: datetime(2026, 12, 11, 12, 0, tzinfo=UTC))
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def _check(self) -> None:
        if self.unavailable:
            raise StorageUnavailable

    def _match(self, key: str) -> KeyMatch | None:
        found = self.keys.get(key)
        if found is None:
            return None
        payment_id, digest = found
        record = self.payments[payment_id]
        return KeyMatch(payment_id, digest, record.status, record.created_at)

    async def find_by_key(self, idempotency_key: str) -> KeyMatch | None:
        self._check()
        return self._match(idempotency_key)

    async def create(self, payment: NewPayment) -> tuple[bool, KeyMatch]:
        self._check()
        async with self._lock:
            existing = self._match(payment.idempotency_key)
            if existing is not None:
                return False, existing
            self.inserted.append(payment)
            self.keys[payment.idempotency_key] = (payment.payment_id, payment.request_hash)
            self.payments[payment.payment_id] = PaymentRecord(
                payment_id=payment.payment_id,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                metadata=payment.metadata,
                webhook_url=payment.webhook_url,
                status=PaymentStatus.PENDING,
                failure_code=None,
                created_at=self.now,
                processed_at=None,
                event_id=None,
                webhook_status=WebhookStatus.NOT_READY,
                webhook_attempts=0,
                next_attempt_at=None,
                delivered_at=None,
            )
            self.tasks.append({"id": payment.task_id, "payload": payment.task_payload})
            match = self._match(payment.idempotency_key)
            assert match is not None
            return True, match

    async def get(self, payment_id: UUID) -> PaymentRecord | None:
        self._check()
        return self.payments.get(payment_id)

    async def ready(self) -> bool:
        self._check()
        return self.is_ready

    def finish(self, payment_id: UUID, **changes: Any) -> None:
        self.payments[payment_id] = replace(self.payments[payment_id], **changes)


# --- worker -------------------------------------------------------------------------------

_WORK_KINDS = frozenset({TaskKind.PAYMENT_PROCESS, TaskKind.WEBHOOK_SEND})
_DEAD_KINDS = frozenset({TaskKind.PAYMENT_DEAD, TaskKind.WEBHOOK_DEAD})
_ACTIVE_DELIVERY = frozenset({WebhookStatus.SCHEDULED, WebhookStatus.RETRY})
_START = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)

type CommitFault = Literal["fail", "lost_ack"]


@dataclass(frozen=True, slots=True)
class OutboxRecord:
    """An ``outbox`` row with the columns the worker cares about."""

    message_id: UUID
    payment_id: UUID
    kind: TaskKind
    attempt: int
    payload: dict[str, Any]
    request_id: UUID
    available_at: datetime
    handled_at: datetime | None = None


def _payload_matches(row: NewOutboxRow) -> bool:
    """``ck_payload_ids`` plus the message schema of the row's kind."""
    payload = dict(row.payload)
    try:
        model = build_envelope(
            kind=row.kind,
            message_id=payload["message_id"],
            payment_id=payload["payment_id"],
            attempt=payload["attempt"],
            event_id=payload.get("event_id"),
            reason=payload.get("reason"),
            source_message_id=payload.get("source_message_id"),
        )
    except KeyError, ValueError:
        return False
    return model.model_dump(mode="json") == payload and all(
        (
            payload["message_id"] == str(row.message_id),
            payload["payment_id"] == str(row.payment_id),
            payload["kind"] == row.kind.value,
            payload["attempt"] == row.attempt,
        )
    )


class FakeWorkerTransaction:
    """Works on private copies; :class:`FakeWorkerStorage` swaps them in on COMMIT.

    Every write needs the task locked through :meth:`lock_task` in this transaction and
    enforces what PostgreSQL would: the conditional UPDATE of §4.3, the CHECKs of Appendix D,
    the unique indexes of the outbox and write-once outcome fields.
    """

    def __init__(self, storage: FakeWorkerStorage) -> None:
        self._storage = storage
        self.now = storage.now
        self.payments = dict(storage.payments)
        self.outbox = dict(storage.outbox)
        self.last_errors = dict(storage.last_errors)
        self.locked: set[UUID] = set()
        self.writes = 0
        self.notify = False
        self.closed = False

    def _open(self) -> None:
        if self.closed:
            raise AssertionError("transaction already finished")

    async def lock_task(self, message_id: UUID) -> TaskSnapshot | None:
        self._open()
        row = self.outbox.get(message_id)
        if row is None:
            return None
        self._storage.lock_log.extend((("payments", row.payment_id), ("outbox", message_id)))
        self.locked.add(message_id)
        return self._storage.snapshot_of(row, self.payments, self.now)

    def _locked_row(self, task: StoredTask, kind: TaskKind, attempt: int) -> OutboxRecord:
        self._open()
        if task.message_id not in self.locked:
            raise AssertionError("write without FOR UPDATE on the task")
        row = self.outbox[task.message_id]
        if row.kind is not kind or row.handled_at is not None or row.attempt != attempt:
            raise StorageConflict
        return row

    def _insert(
        self, source: OutboxRecord, rows: Sequence[NewOutboxRow]
    ) -> dict[TaskKind, datetime]:
        taken = {(r.payment_id, r.kind, r.attempt) for r in self.outbox.values()}
        dead = {(r.payment_id, r.kind) for r in self.outbox.values() if r.kind in _DEAD_KINDS}
        available: dict[TaskKind, datetime] = {}
        for row in rows:
            key = (row.payment_id, row.kind, row.attempt)
            if (
                row.message_id in self.outbox
                or row.payment_id != source.payment_id
                or row.request_id != source.request_id
                or not 1 <= row.attempt <= MAX_ATTEMPTS
                or (row.kind in _DEAD_KINDS and row.attempt != MAX_ATTEMPTS)
                or row.delay_seconds < 0
                or key in taken
                or (row.payment_id, row.kind) in dead
                or not _payload_matches(row)
            ):
                raise StorageConflict
            taken.add(key)
            if row.kind in _DEAD_KINDS:
                dead.add((row.payment_id, row.kind))
            at = self.now + timedelta(seconds=row.delay_seconds)
            self.outbox[row.message_id] = OutboxRecord(
                row.message_id,
                row.payment_id,
                row.kind,
                row.attempt,
                dict(row.payload),
                row.request_id,
                available_at=at,
            )
            available[row.kind] = at
            self.notify = self.notify or row.delay_seconds == 0
        return available

    def _finish(self, row: OutboxRecord, payment: StoredPayment) -> None:
        try:
            validate_state(payment.state)
        except InvalidTransition:
            raise StorageConflict from None
        self.payments[payment.payment_id] = payment
        self.outbox[row.message_id] = replace(row, handled_at=self.now)
        self.writes += 1

    async def record_process(
        self,
        task: StoredTask,
        decision: ProcessDecision,
        *,
        event_id: UUID | None,
        rows: Sequence[NewOutboxRow],
    ) -> None:
        row = self._locked_row(task, TaskKind.PAYMENT_PROCESS, decision.process_attempts)
        payment = self.payments[row.payment_id]
        if (
            payment.status is not PaymentStatus.PENDING
            or payment.process_attempts != row.attempt - 1
            or payment.event_id is not None
            or payment.processed_at is not None
            or decision.creates_event != (event_id is not None)
        ):
            raise StorageConflict
        available = self._insert(row, rows)
        scheduled = decision.webhook_status is WebhookStatus.SCHEDULED
        if scheduled and TaskKind.WEBHOOK_SEND not in available:
            raise StorageConflict
        self._finish(
            row,
            replace(
                payment,
                status=decision.status,
                failure_code=decision.failure_code,
                process_attempts=decision.process_attempts,
                webhook_status=decision.webhook_status,
                event_id=event_id,
                processed_at=self.now if decision.creates_event else None,
                next_attempt_at=available[TaskKind.WEBHOOK_SEND] if scheduled else None,
            ),
        )

    async def record_delivery(
        self, task: StoredTask, decision: DeliveryDecision, *, rows: Sequence[NewOutboxRow]
    ) -> None:
        row = self._locked_row(task, TaskKind.WEBHOOK_SEND, decision.webhook_attempts)
        payment = self.payments[row.payment_id]
        if (
            not payment.state.is_final
            or payment.webhook_status not in _ACTIVE_DELIVERY
            or payment.webhook_attempts != row.attempt - 1
        ):
            raise StorageConflict
        available = self._insert(row, rows)
        retry = decision.webhook_status is WebhookStatus.RETRY
        if retry and TaskKind.WEBHOOK_SEND not in available:
            raise StorageConflict
        self.last_errors[payment.payment_id] = (
            None if decision.last_error is None else decision.last_error.value
        )
        self._finish(
            row,
            replace(
                payment,
                webhook_status=decision.webhook_status,
                webhook_attempts=decision.webhook_attempts,
                delivered_at=self.now if decision.delivered else None,
                next_attempt_at=available[TaskKind.WEBHOOK_SEND] if retry else None,
            ),
        )


class _FakeTransactionScope:
    def __init__(self, storage: FakeWorkerStorage) -> None:
        self._storage = storage
        self._tx: FakeWorkerTransaction | None = None

    async def __aenter__(self) -> FakeWorkerTransaction:
        self._storage.check()
        await self._storage.mutex.acquire()
        self._tx = FakeWorkerTransaction(self._storage)
        return self._tx

    async def __aexit__(self, exc_type: type[BaseException] | None, *_: object) -> None:
        storage, tx = self._storage, self._tx
        assert tx is not None
        tx.closed = True
        try:
            if exc_type is not None:
                storage.rollbacks += 1
                return
            fault, storage.commit_fault = storage.commit_fault, None
            if fault == "fail":
                storage.rollbacks += 1
                raise StorageUnavailable
            storage.payments, storage.outbox = tx.payments, tx.outbox
            storage.last_errors = tx.last_errors
            storage.commits += int(tx.writes > 0)
            storage.notifications += int(tx.notify)
            if fault == "lost_ack":
                raise StorageUnavailable
        finally:
            storage.mutex.release()


class FakeWorkerStorage:
    """In-memory :class:`~payments.application.ports.WorkerStorage` for T2/T3.

    ``now`` stands for the database clock and only moves through :meth:`advance`.
    ``unavailable`` makes every call fail like a lost connection; ``commit_fault`` breaks the
    next COMMIT once: ``"fail"`` rolls it back, ``"lost_ack"`` makes it durable but reports a
    failure, as a lost COMMIT confirmation would.
    """

    def __init__(self) -> None:
        self.now = _START
        self.payments: dict[UUID, StoredPayment] = {}
        self.outbox: dict[UUID, OutboxRecord] = {}
        self.last_errors: dict[UUID, str | None] = {}
        self.unavailable = False
        self.commit_fault: CommitFault | None = None
        self.commits = 0
        self.rollbacks = 0
        self.notifications = 0
        self.loads = 0
        self.lock_log: list[tuple[str, UUID]] = []
        self.mutex = asyncio.Lock()

    def check(self) -> None:
        if self.unavailable:
            raise StorageUnavailable

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)

    @staticmethod
    def snapshot_of(
        row: OutboxRecord, payments: dict[UUID, StoredPayment], now: datetime
    ) -> TaskSnapshot:
        task = StoredTask(
            message_id=row.message_id,
            payment_id=row.payment_id,
            kind=row.kind,
            attempt=row.attempt,
            payload=dict(row.payload),
            request_id=row.request_id,
            handled=row.handled_at is not None,
            available_in_future=row.available_at > now,
        )
        return TaskSnapshot(task, payments[row.payment_id])

    async def load_task(self, message_id: UUID) -> TaskSnapshot | None:
        self.check()
        self.loads += 1
        row = self.outbox.get(message_id)
        return None if row is None else self.snapshot_of(row, self.payments, self.now)

    def transaction(self) -> _FakeTransactionScope:
        return _FakeTransactionScope(self)

    # --- seeding and inspection helpers ---------------------------------------------------

    def add_payment(
        self,
        *,
        simulate_decline: bool = False,
        amount: Decimal = Decimal("1500.00"),
        currency: str = "RUB",
        webhook_url: str = MOCK_WEBHOOK_URL,
    ) -> OutboxRecord:
        """T1: a pending payment and its ``payment.process`` №1, ready now."""
        payment_id, message_id = uuid7(), uuid7()
        self.payments[payment_id] = StoredPayment(
            payment_id=payment_id,
            amount=amount,
            currency=currency,
            webhook_url=webhook_url,
            simulate_decline=simulate_decline,
            status=PaymentStatus.PENDING,
            failure_code=None,
            process_attempts=0,
            processed_at=None,
            event_id=None,
            webhook_status=WebhookStatus.NOT_READY,
            webhook_attempts=0,
            next_attempt_at=None,
            delivered_at=None,
        )
        payload = build_envelope(
            kind=TaskKind.PAYMENT_PROCESS,
            message_id=str(message_id),
            payment_id=str(payment_id),
            attempt=1,
        ).model_dump(mode="json")
        row = OutboxRecord(
            message_id, payment_id, TaskKind.PAYMENT_PROCESS, 1, payload, uuid7(), self.now
        )
        self.outbox[message_id] = row
        return row

    def put(self, row: OutboxRecord) -> None:
        """Overwrite a row directly, bypassing every check (to build broken states)."""
        self.outbox[row.message_id] = row

    def rows(self, payment_id: UUID, kind: TaskKind | None = None) -> list[OutboxRecord]:
        found = [r for r in self.outbox.values() if r.payment_id == payment_id]
        if kind is not None:
            found = [r for r in found if r.kind is kind]
        return sorted(found, key=lambda r: (r.kind, r.attempt))

    def pending_work(self) -> list[OutboxRecord]:
        """Unhandled work rows in publisher order (``available_at``, then id)."""
        work = [r for r in self.outbox.values() if r.kind in _WORK_KINDS and r.handled_at is None]
        return sorted(work, key=lambda r: (r.available_at, r.message_id))

    def last_row(self, payment_id: UUID, kind: TaskKind) -> OutboxRecord:
        return self.rows(payment_id, kind)[-1]


def message_for(row: OutboxRecord) -> IncomingMessage:
    """The AMQP delivery the publisher makes of ``row`` (spec §5.2)."""
    return IncomingMessage(
        body=canonical_bytes(row.payload),
        message_id=str(row.message_id),
        correlation_id=str(row.payment_id),
        type=row.kind.value,
        content_type="application/json",
    )


class RecordingGateway:
    """Real emulator without the pause; records every request it gets."""

    def __init__(self, mode: GatewayFailureMode = GatewayFailureMode.DECLINED) -> None:
        self.requests: list[GatewayRequest] = []
        self.before_charge: Callable[[GatewayRequest], Awaitable[None]] | None = None
        self.error: Exception | None = None

        async def no_sleep(_: float) -> None:
            return None

        self._inner = EmulatedGateway(mode=mode, sleep=no_sleep, randbelow=lambda _: 0)

    async def charge(self, request: GatewayRequest) -> GatewayOutcome:
        self.requests.append(request)
        if self.before_charge is not None:
            await self.before_charge(request)
        if self.error is not None:
            raise self.error
        return await self._inner.charge(request)


@dataclass(frozen=True, slots=True)
class SentWebhook:
    url: str
    body: bytes
    headers: dict[str, str]


class ScriptedSender:
    """:class:`~payments.application.ports.WebhookSender` answering from a script.

    Each entry is an HTTP status (classified like the real transport) or a transport-level
    :class:`DeliveryError`; when the script runs out every call gets ``200``.
    """

    def __init__(self, *script: int | DeliveryError) -> None:
        self.script = list(script)
        self.sent: list[SentWebhook] = []

    async def deliver(self, url: str, body: bytes, headers: Mapping[str, str]) -> DeliveryResult:
        self.sent.append(SentWebhook(url, body, dict(headers)))
        step = self.script.pop(0) if self.script else 200
        if isinstance(step, DeliveryError):
            return DeliveryResult(None, step, 0.0)
        return DeliveryResult(step, status_error(step), 0.0)
