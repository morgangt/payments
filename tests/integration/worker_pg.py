"""Worker storage harnesses: the in-memory fake and PostgreSQL behind one interface.

The handler scenarios run unchanged against both. :class:`PgHarness` uses the real adapter
(:mod:`payments.db.worker_storage`) on a throwaway database from
:mod:`tests.integration.outbox_pg` and arranges or inspects rows through the test account,
which acts for the roles of that database. Its engine reaches PostgreSQL through
:class:`PgProxy`, a byte-for-byte TCP relay that can cut every link (an outage) or swallow the
reply to one ``COMMIT`` after the server has committed (a lost confirmation). A failed COMMIT
is produced by terminating the backend right before COMMIT is sent.

The database clock cannot be moved, so :meth:`PgHarness.wait_for` moves every timestamp of the
payment back instead: intervals between them stay exactly as the adapter wrote them.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import secrets
import uuid
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from decimal import Decimal
from types import TracebackType
from typing import Any, Final, Literal, Protocol
from uuid import UUID

import asyncpg
from sqlalchemy import event
from sqlalchemy.engine import Connection, ExceptionContext
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.util import await_only

from payments.application.ports import StoredPayment, TaskSnapshot, WorkerStorage
from payments.application.process_payment import ProcessPaymentStage
from payments.application.process_task import ProcessTask
from payments.application.send_webhook import SendWebhookStage
from payments.application.tasks import TaskOutcome
from payments.db.listen import CHANNEL
from payments.db.session import WORKER_COMMAND_TIMEOUT_SECONDS
from payments.db.worker_storage import PgWorkerStorage, PgWorkerTransaction, worker_engine
from payments.domain.constants import (
    MOCK_WEBHOOK_URL,
    DeliveryError,
    FailureCode,
    GatewayFailureMode,
    PaymentStatus,
    TaskKind,
    WebhookStatus,
)
from payments.domain.messages import build_envelope
from payments.settings import WorkerSettings
from tests.fakes import (
    FakeWorkerStorage,
    OutboxRecord,
    RecordingGateway,
    ScriptedSender,
    message_for,
)
from tests.integration import pg
from tests.integration.outbox_pg import OutboxDatabase, outbox_database
from tests.worker_support import SECRET, Clock

type CommitFault = Literal["fail", "lost_ack"]

# The simple-protocol Query message asyncpg sends to commit: 'Q', int32 length 12, text, NUL.
COMMIT_QUERY: Final = b"Q\x00\x00\x00\x0cCOMMIT;\x00"
_WORK_KINDS: Final = ("payment.process", "webhook.send")
NOTIFY_SETTLE_SECONDS: Final = 0.2


# --- TCP relay ------------------------------------------------------------------------------


@dataclass(eq=False)
class _Link:
    client: asyncio.StreamWriter
    upstream: asyncio.StreamWriter
    swallow: bool = False

    def abort(self) -> None:
        for writer in (self.client, self.upstream):
            writer.transport.abort()
            writer.close()


class PgProxy:
    """A relay in front of PostgreSQL that can fail like a network does.

    It listens on :data:`host` (loopback, on the test's side), whereas the server it relays to
    is wherever the account says: a container port on the host, or the stack's ``postgres``.
    """

    host: Final = pg.HOST

    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
        self._server: asyncio.Server | None = None
        self._links: set[_Link] = set()
        self._tasks: set[asyncio.Task[None]] = set()
        self.down = False
        self.stalled = False
        self.drop_next_commit_reply = False
        self.commits_swallowed = 0
        self.port = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._accept, self.host, 0)
        self.port = self._server.sockets[0].getsockname()[1]

    def cut(self) -> None:
        """Outage: drop every open link and refuse new ones until ``down`` is cleared."""
        self.down = True
        for link in list(self._links):
            link.abort()

    async def close(self) -> None:
        self.cut()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.down:
            writer.transport.abort()
            writer.close()
            return
        up_reader, up_writer = await asyncio.open_connection(*self._target)
        link = _Link(writer, up_writer)
        self._links.add(link)
        for coro in (self._to_server(reader, link), self._to_client(up_reader, link)):
            task = asyncio.create_task(coro)
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _to_server(self, reader: asyncio.StreamReader, link: _Link) -> None:
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            while chunk := await reader.read(65536):
                if self.drop_next_commit_reply and COMMIT_QUERY in chunk:
                    self.drop_next_commit_reply = False
                    link.swallow = True
                link.upstream.write(chunk)
                await link.upstream.drain()
        link.abort()
        self._links.discard(link)

    async def _to_client(self, reader: asyncio.StreamReader, link: _Link) -> None:
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            while chunk := await reader.read(65536):
                if link.swallow:
                    # The server has answered COMMIT: it is durable, but the client never knows.
                    self.commits_swallowed += 1
                    break
                while self.stalled:
                    # A server that went silent: the reply is held back, the link stays open.
                    await asyncio.sleep(0.05)
                link.client.write(chunk)
                await link.client.drain()
        link.abort()
        self._links.discard(link)


# --- harness interface ----------------------------------------------------------------------


class Harness(Protocol):
    name: str

    @property
    def storage(self) -> WorkerStorage: ...

    async def add_payment(
        self,
        *,
        simulate_decline: bool = False,
        amount: Decimal = Decimal("1500.00"),
        currency: str = "RUB",
        webhook_url: str = MOCK_WEBHOOK_URL,
    ) -> OutboxRecord: ...

    async def payment(self, payment_id: UUID) -> StoredPayment: ...

    async def last_error(self, payment_id: UUID) -> str | None: ...

    async def row(self, message_id: UUID) -> OutboxRecord: ...

    async def rows(self, payment_id: UUID, kind: TaskKind | None = None) -> list[OutboxRecord]: ...

    async def pending_work(self) -> list[OutboxRecord]: ...

    async def lag(self, row: OutboxRecord) -> float:
        """Seconds until ``row`` is due by the storage clock (negative when overdue)."""
        ...

    async def advance(self, seconds: float) -> None:
        """Let ``seconds`` pass for every timestamp the storage has written."""
        ...

    async def insert(self, row: OutboxRecord) -> None:
        """Add a row as is, bypassing every check of the adapter."""
        ...

    async def clear_handled(self, message_id: UUID) -> None: ...

    async def postpone(self, message_id: UUID, seconds: int) -> None:
        """Move ``available_at`` of an existing row ``seconds`` past the storage clock."""
        ...

    async def notifications(self) -> int: ...

    def write_count(self) -> int: ...

    def break_next_commit(self, fault: CommitFault) -> None: ...

    def outage(self, down: bool) -> None: ...


async def last_row(harness: Harness, payment_id: UUID, kind: TaskKind) -> OutboxRecord:
    return (await harness.rows(payment_id, kind))[-1]


class FakeHarness:
    name = "fake"

    def __init__(self) -> None:
        self.fake = FakeWorkerStorage()

    @property
    def storage(self) -> WorkerStorage:
        return self.fake

    async def add_payment(
        self,
        *,
        simulate_decline: bool = False,
        amount: Decimal = Decimal("1500.00"),
        currency: str = "RUB",
        webhook_url: str = MOCK_WEBHOOK_URL,
    ) -> OutboxRecord:
        return self.fake.add_payment(
            simulate_decline=simulate_decline,
            amount=amount,
            currency=currency,
            webhook_url=webhook_url,
        )

    async def payment(self, payment_id: UUID) -> StoredPayment:
        return self.fake.payments[payment_id]

    async def last_error(self, payment_id: UUID) -> str | None:
        return self.fake.last_errors.get(payment_id)

    async def row(self, message_id: UUID) -> OutboxRecord:
        return self.fake.outbox[message_id]

    async def rows(self, payment_id: UUID, kind: TaskKind | None = None) -> list[OutboxRecord]:
        return self.fake.rows(payment_id, kind)

    async def pending_work(self) -> list[OutboxRecord]:
        return self.fake.pending_work()

    async def lag(self, row: OutboxRecord) -> float:
        return (row.available_at - self.fake.now).total_seconds()

    async def advance(self, seconds: float) -> None:
        self.fake.advance(seconds)

    async def insert(self, row: OutboxRecord) -> None:
        self.fake.put(row)

    async def clear_handled(self, message_id: UUID) -> None:
        row = self.fake.outbox[message_id]
        self.fake.put(replace(row, handled_at=None))

    async def postpone(self, message_id: UUID, seconds: int) -> None:
        row = self.fake.outbox[message_id]
        self.fake.put(replace(row, available_at=self.fake.now + timedelta(seconds=seconds)))

    async def notifications(self) -> int:
        return self.fake.notifications

    def write_count(self) -> int:
        return self.fake.commits

    def break_next_commit(self, fault: CommitFault) -> None:
        self.fake.commit_fault = fault

    def outage(self, down: bool) -> None:
        self.fake.unavailable = down


@dataclass
class StatementLog:
    """Every statement the adapter's engine sent and every SQLSTATE it got back."""

    statements: list[str] = field(default_factory=list)
    sqlstates: list[str] = field(default_factory=list)
    writes: int = 0


_ROW_COLUMNS: Final = "id, payment_id, kind, attempt, payload, request_id, available_at, handled_at"


def _record(row: asyncpg.Record) -> OutboxRecord:
    return OutboxRecord(
        message_id=row["id"],
        payment_id=row["payment_id"],
        kind=TaskKind(row["kind"]),
        attempt=row["attempt"],
        payload=json.loads(row["payload"]),
        request_id=row["request_id"],
        available_at=row["available_at"],
        handled_at=row["handled_at"],
    )


class CountingStorage:
    """The adapter, counting transactions that wrote and whose COMMIT then returned.

    A COMMIT that failed or whose reply was lost is not counted: from the handler's side
    nothing is known to be durable.
    """

    def __init__(self, storage: PgWorkerStorage, log: StatementLog) -> None:
        self._storage = storage
        self._log = log

    async def load_task(self, message_id: UUID) -> TaskSnapshot | None:
        return await self._storage.load_task(message_id)

    async def probe(self) -> bool:
        return await self._storage.probe()

    def transaction(self) -> AbstractAsyncContextManager[PgWorkerTransaction, None]:
        return _CountedScope(self._storage.transaction(), self._log)


class _CountedScope:
    def __init__(
        self, scope: AbstractAsyncContextManager[PgWorkerTransaction, None], log: StatementLog
    ) -> None:
        self._scope = scope
        self._log = log
        self._tx: PgWorkerTransaction | None = None

    async def __aenter__(self) -> PgWorkerTransaction:
        self._tx = await self._scope.__aenter__()
        return self._tx

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        assert self._tx is not None
        wrote = exc is None and bool(self._tx.connection.info.pop("writes", False))
        await self._scope.__aexit__(exc_type, exc, tb)
        # Only reached when COMMIT returned without an error.
        if wrote:
            self._log.writes += 1


class PgHarness:
    """The real adapter, its engine behind a :class:`PgProxy`, the test account to arrange."""

    name = "pg"

    def __init__(
        self,
        *,
        database: OutboxDatabase,
        admin: asyncpg.Connection,
        listener: asyncpg.Connection,
        proxy: PgProxy,
        engine: AsyncEngine,
        application_name: str,
    ) -> None:
        self.database = database
        self.admin = admin
        self.proxy = proxy
        self.engine = engine
        self.application_name = application_name
        self.log = StatementLog()
        self._listener = listener
        self._notified = 0
        self._terminate_next_commit = False
        self._storage = CountingStorage(PgWorkerStorage(engine), self.log)
        self._install_events()

    @property
    def storage(self) -> CountingStorage:
        return self._storage

    def on_notify(self, *_: object) -> None:
        self._notified += 1

    def _install_events(self) -> None:
        sync_engine = self.engine.sync_engine

        @event.listens_for(sync_engine, "before_cursor_execute")
        def before_execute(
            conn: Connection, _cursor: Any, statement: str, *_: Any, **__: Any
        ) -> None:
            self.log.statements.append(statement)
            if statement.lstrip().upper().startswith(("UPDATE", "INSERT")):
                conn.info["writes"] = True

        @event.listens_for(sync_engine, "handle_error")
        def on_error(context: ExceptionContext) -> None:
            state = getattr(context.original_exception, "sqlstate", None)
            if isinstance(state, str):
                self.log.sqlstates.append(state)

        @event.listens_for(sync_engine, "commit")
        def on_commit(conn: Connection) -> None:
            # Counted by CountingStorage once COMMIT returned; here only forgotten.
            conn.info.pop("writes", None)
            if self._terminate_next_commit:
                self._terminate_next_commit = False
                driver = conn.connection.driver_connection
                assert driver is not None
                pid = driver.get_server_pid()
                # Wait until the backend is gone, so COMMIT meets a dead connection.
                await_only(self.admin.fetchval("SELECT pg_terminate_backend($1, 5000)", pid))

        @event.listens_for(sync_engine, "rollback")
        def on_rollback(conn: Connection) -> None:
            conn.info.pop("writes", None)

    async def add_payment(
        self,
        *,
        simulate_decline: bool = False,
        amount: Decimal = Decimal("1500.00"),
        currency: str = "RUB",
        webhook_url: str = MOCK_WEBHOOK_URL,
    ) -> OutboxRecord:
        """T1 as the API writes it: a pending payment and ``payment.process`` №1, due now."""
        payment_id, message_id = uuid.uuid7(), uuid.uuid7()
        payload = build_envelope(
            kind=TaskKind.PAYMENT_PROCESS,
            message_id=str(message_id),
            payment_id=str(payment_id),
            attempt=1,
        ).model_dump(mode="json")
        async with self.admin.transaction():
            await self.admin.execute(
                """
                INSERT INTO payments (id, idempotency_key, request_hash, amount, currency,
                    webhook_url, status, simulate_decline, process_attempts, created_at,
                    updated_at, webhook_status, webhook_attempts)
                VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, 0, now(), now(), 'not_ready', 0)
                """,
                payment_id,
                f"it-{payment_id}",
                secrets.token_bytes(32),
                amount,
                currency,
                webhook_url,
                simulate_decline,
            )
            await self.admin.execute(
                """
                INSERT INTO outbox (id, payment_id, kind, attempt, payload, request_id,
                    created_at, available_at, publish_attempts, publish_after)
                VALUES ($1, $2, 'payment.process', 1, $3::jsonb, $4, now(), now(), 0, now())
                """,
                message_id,
                payment_id,
                json.dumps(payload),
                uuid.uuid7(),
            )
        return await self.row(message_id)

    async def payment(self, payment_id: UUID) -> StoredPayment:
        row = await self.admin.fetchrow("SELECT * FROM payments WHERE id = $1", payment_id)
        assert row is not None
        return StoredPayment(
            payment_id=row["id"],
            amount=row["amount"],
            currency=row["currency"],
            webhook_url=row["webhook_url"],
            simulate_decline=row["simulate_decline"],
            status=PaymentStatus(row["status"]),
            failure_code=None if row["failure_code"] is None else FailureCode(row["failure_code"]),
            process_attempts=row["process_attempts"],
            processed_at=row["processed_at"],
            event_id=row["event_id"],
            webhook_status=WebhookStatus(row["webhook_status"]),
            webhook_attempts=row["webhook_attempts"],
            next_attempt_at=row["next_attempt_at"],
            delivered_at=row["delivered_at"],
        )

    async def payment_row(self, payment_id: UUID) -> dict[str, Any]:
        row = await self.admin.fetchrow("SELECT * FROM payments WHERE id = $1", payment_id)
        assert row is not None
        return dict(row)

    async def last_error(self, payment_id: UUID) -> str | None:
        value = await self.admin.fetchval(
            "SELECT last_webhook_error FROM payments WHERE id = $1", payment_id
        )
        return None if value is None else str(value)

    async def row(self, message_id: UUID) -> OutboxRecord:
        row = await self.admin.fetchrow(
            f"SELECT {_ROW_COLUMNS} FROM outbox WHERE id = $1",  # noqa: S608 - constant columns
            message_id,
        )
        assert row is not None
        return _record(row)

    async def rows(self, payment_id: UUID, kind: TaskKind | None = None) -> list[OutboxRecord]:
        found = await self.admin.fetch(
            f"SELECT {_ROW_COLUMNS} FROM outbox WHERE payment_id = $1"  # noqa: S608
            " AND ($2::text IS NULL OR kind = $2) ORDER BY kind, attempt",
            payment_id,
            None if kind is None else kind.value,
        )
        return sorted((_record(r) for r in found), key=lambda r: (r.kind, r.attempt))

    async def pending_work(self) -> list[OutboxRecord]:
        found = await self.admin.fetch(
            f"SELECT {_ROW_COLUMNS} FROM outbox"  # noqa: S608
            " WHERE kind = ANY($1::text[]) AND handled_at IS NULL ORDER BY available_at, id",
            list(_WORK_KINDS),
        )
        return [_record(r) for r in found]

    async def lag(self, row: OutboxRecord) -> float:
        value = await self.admin.fetchval(
            "SELECT extract(epoch FROM available_at - now())::float8 FROM outbox WHERE id = $1",
            row.message_id,
        )
        return float(value)

    async def advance(self, seconds: float) -> None:
        shift = timedelta(seconds=seconds)
        async with self.admin.transaction():
            await self.admin.execute(
                """
                UPDATE payments SET created_at = created_at - $1::interval,
                    updated_at = updated_at - $1, processed_at = processed_at - $1,
                    next_attempt_at = next_attempt_at - $1, delivered_at = delivered_at - $1
                """,
                shift,
            )
            await self.admin.execute(
                """
                UPDATE outbox SET created_at = created_at - $1::interval,
                    available_at = available_at - $1, publish_after = publish_after - $1,
                    handled_at = handled_at - $1
                """,
                shift,
            )

    async def insert(self, row: OutboxRecord) -> None:
        await self.admin.execute(
            """
            INSERT INTO outbox (id, payment_id, kind, attempt, payload, request_id, created_at,
                available_at, publish_attempts, publish_after, handled_at)
            VALUES ($1, $2, $3, $4, $5::jsonb, $6, now(), $7, 0, $7, $8)
            """,
            row.message_id,
            row.payment_id,
            row.kind.value,
            row.attempt,
            json.dumps(row.payload),
            row.request_id,
            row.available_at,
            row.handled_at,
        )

    async def clear_handled(self, message_id: UUID) -> None:
        await self.admin.execute("UPDATE outbox SET handled_at = NULL WHERE id = $1", message_id)

    async def postpone(self, message_id: UUID, seconds: int) -> None:
        await self.admin.execute(
            "UPDATE outbox SET available_at = now() + $2, publish_after = now() + $2 WHERE id = $1",
            message_id,
            timedelta(seconds=seconds),
        )

    async def now(self) -> datetime:
        value = await self.admin.fetchval("SELECT now()")
        assert isinstance(value, datetime)
        return value

    async def notifications(self) -> int:
        await asyncio.sleep(NOTIFY_SETTLE_SECONDS)
        await self._listener.fetchval("SELECT 1")
        await asyncio.sleep(0)
        return self._notified

    def write_count(self) -> int:
        return self.log.writes

    def session_setting(self, name: str, value: str) -> None:
        """``SET name = value`` on every new connection of the engine (before first use)."""
        assert name.replace("_", "").isalpha()

        @event.listens_for(self.engine.sync_engine, "connect")
        def on_connect(dbapi_connection: Any, _record: Any) -> None:
            # On the driver connection directly: outside any transaction, so it sticks.
            await_only(dbapi_connection.driver_connection.execute(f"SET {name} = '{value}'"))

    async def wait_for_lock_wait(self, limit_seconds: float = 5.0) -> None:
        """Until a backend of this engine waits for a row lock."""
        deadline = asyncio.get_running_loop().time() + limit_seconds
        while not [s for s in await self.sessions() if s["wait_event_type"] == "Lock"]:
            assert asyncio.get_running_loop().time() < deadline, "no backend waits for a lock"
            await asyncio.sleep(0.02)

    def break_next_commit(self, fault: CommitFault) -> None:
        if fault == "fail":
            self._terminate_next_commit = True
        else:
            self.proxy.drop_next_commit_reply = True

    def outage(self, down: bool) -> None:
        if down:
            self.proxy.cut()
        else:
            self.proxy.down = False

    async def sessions(self, state: str | None = None) -> list[asyncpg.Record]:
        """Backends of this harness's engine, optionally in one ``pg_stat_activity.state``."""
        return list(
            await self.admin.fetch(
                """
            SELECT pid, state, wait_event_type FROM pg_stat_activity
            WHERE datname = current_database() AND application_name = $1
                AND ($2::text IS NULL OR state = $2)
            """,
                self.application_name,
                state,
            )
        )


@contextlib.asynccontextmanager
async def worker_database(server: pg.PgServer) -> AsyncIterator[OutboxDatabase]:
    """A database of its own, with its own migrator and worker roles, in the session server.

    The scenarios truncate tables and move every timestamp; doing that in the shared
    ``payments`` database would disturb the API tests.
    """
    async with outbox_database(server.account) as database:
        yield database


def pg_settings(
    database: OutboxDatabase,
    *,
    host: str | None = None,
    port: int | None = None,
    **overrides: Any,
) -> WorkerSettings:
    """Worker settings for ``database``, at the server itself unless a relay is given.

    The server's address comes from the account (``PAYMENTS_IT_SERVICES``): a loopback port in
    ``docker`` mode, the stack's ``postgres`` in ``external`` mode. Never a fixed host.
    """
    return WorkerSettings(
        db_host=database.server.host if host is None else host,
        db_port=database.server.port if port is None else port,
        db_name=database.name,
        db_user=database.worker,
        **overrides,
    )


@contextlib.asynccontextmanager
async def pg_harness(
    database: OutboxDatabase,
    *,
    command_timeout: float = WORKER_COMMAND_TIMEOUT_SECONDS,
    **overrides: Any,
) -> AsyncIterator[PgHarness]:
    """A fresh harness on empty tables; the engine uses the production factory."""
    server = database.server
    admin = await database.admin()
    await admin.execute("TRUNCATE outbox, payments")
    listener = await database.admin()
    proxy = PgProxy(server.host, server.port)
    await proxy.start()
    application_name = f"payments-it-{secrets.token_hex(4)}"
    engine = worker_engine(
        pg_settings(database, host=proxy.host, port=proxy.port, **overrides),
        database.worker_password,
        application_name=application_name,
        command_timeout=command_timeout,
    )
    harness = PgHarness(
        database=database,
        admin=admin,
        listener=listener,
        proxy=proxy,
        engine=engine,
        application_name=application_name,
    )
    await listener.add_listener(CHANNEL, harness.on_notify)
    try:
        yield harness
    finally:
        await engine.dispose()
        await proxy.close()
        await listener.close()
        await admin.close()


# --- a handler over a harness ---------------------------------------------------------------


@dataclass
class Worker:
    harness: Harness
    gateway: RecordingGateway
    sender: ScriptedSender
    clock: Clock
    handle: ProcessTask
    outcomes: list[TaskOutcome] = field(default_factory=list)

    async def run(self, row: OutboxRecord) -> TaskOutcome:
        outcome = await self.handle(message_for(row))
        self.outcomes.append(outcome)
        return outcome

    async def wait_for(self, row: OutboxRecord) -> None:
        """Let both clocks reach ``available_at`` of ``row``, as the publisher would."""
        lag = await self.harness.lag(row)
        if lag > 0:
            await self.harness.advance(lag)
            self.clock.now += lag

    async def drain(self, max_steps: int = 50) -> list[TaskOutcome]:
        done: list[TaskOutcome] = []
        for _ in range(max_steps):
            work = await self.harness.pending_work()
            if not work:
                return done
            await self.wait_for(work[0])
            done.append(await self.run(work[0]))
        raise AssertionError("work did not drain")


def make_worker(
    harness: Harness,
    *script: int | DeliveryError,
    mode: GatewayFailureMode = GatewayFailureMode.DECLINED,
    sender: ScriptedSender | None = None,
) -> Worker:
    storage = harness.storage
    gateway = RecordingGateway(mode)
    sender = sender if sender is not None else ScriptedSender(*script)
    clock = Clock()
    payment_stage = ProcessPaymentStage(storage, gateway)
    webhook_stage = SendWebhookStage(storage, sender, SECRET, clock=clock)
    return Worker(
        harness, gateway, sender, clock, ProcessTask(storage, payment_stage, webhook_stage)
    )
