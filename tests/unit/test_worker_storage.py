"""PostgreSQL worker storage without a database: error vocabulary, transaction scope, engine.

What decides RETRY versus HANDLER_ERROR upstream is tested here with driver and SQLAlchemy
exceptions built by hand, so it runs in the default suite; the same paths against a real
server are in ``tests/integration/test_worker_storage_pg.py``.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import re
import traceback
import uuid
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

import asyncpg
import pytest
from asyncpg.exceptions._base import DataError as ClientDataError
from pydantic import SecretStr
from sqlalchemy import exc as sa_exc
from sqlalchemy.ext.asyncio import AsyncEngine

from payments.application.ports import (
    StorageConflict,
    StorageError,
    StorageUnavailable,
    StoredTask,
)
from payments.application.tasks import new_row
from payments.db import worker_storage as module
from payments.db.session import WORKER_COMMAND_TIMEOUT_SECONDS
from payments.db.worker_storage import (
    APPLICATION_NAME,
    PgWorkerStorage,
    check_rows,
    translate_error,
    worker_engine,
)
from payments.domain.constants import TaskKind
from payments.domain.transitions import NewTask
from payments.observability import JsonFormatter
from payments.settings import WorkerSettings
from tests.storage_support import wrapped

pytestmark = pytest.mark.unit


def code_of(error: Exception) -> tuple[type[Exception], str]:
    return type(error), str(error)


@pytest.fixture
def stream() -> Iterator[io.StringIO]:
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(JsonFormatter("test"))
    root = logging.getLogger()
    old_handlers, old_level = root.handlers[:], root.level
    root.handlers[:] = [handler]
    root.setLevel(logging.DEBUG)
    try:
        yield buffer
    finally:
        root.handlers[:] = old_handlers
        root.setLevel(old_level)


# --- the error vocabulary ---------------------------------------------------------------


@pytest.mark.case("MQ-08")
@pytest.mark.parametrize(
    ("error", "expected"),
    [
        # Deadlock and serialization failure: the transaction may simply be repeated.
        (asyncpg.DeadlockDetectedError("x"), "deadlock"),
        (asyncpg.SerializationError("x"), "serialization_failure"),
        (wrapped(sa_exc.OperationalError, "40P01"), "deadlock"),
        (wrapped(sa_exc.OperationalError, "40001"), "serialization_failure"),
        (wrapped(sa_exc.OperationalError, "40003"), "completion_unknown"),
        (asyncpg.StatementCompletionUnknownError("x"), "completion_unknown"),
        (asyncpg.TransactionRollbackError("x"), "transaction_rollback"),
        # Lock, statement, idle and transaction timeouts set on the role.
        (asyncpg.LockNotAvailableError("x"), "lock_timeout"),
        (asyncpg.QueryCanceledError("x"), "statement_timeout"),
        (asyncpg.IdleInTransactionSessionTimeoutError("x"), "idle_in_transaction_timeout"),
        (wrapped(sa_exc.InternalError, "25P04"), "transaction_timeout"),
        # Connection loss, shutdown, terminated backend, refused or exhausted server.
        (asyncpg.ConnectionDoesNotExistError("x"), "connection_failed"),
        (asyncpg.ConnectionFailureError("x"), "connection_failed"),
        (asyncpg.AdminShutdownError("x"), "server_shutdown"),
        (asyncpg.CannotConnectNowError("x"), "server_shutdown"),
        (wrapped(sa_exc.OperationalError, "57000"), "operator_intervention"),
        (asyncpg.OperatorInterventionError("x"), "operator_intervention"),
        (asyncpg.TooManyConnectionsError("x"), "insufficient_resources"),
        (asyncpg.OutOfMemoryError("x"), "insufficient_resources"),
        (asyncpg.InvalidPasswordError("x"), "auth_failed"),
        (wrapped(sa_exc.OperationalError, "58030"), "io_error"),
        (wrapped(sa_exc.OperationalError, "58000"), "system_error"),
        (asyncpg.PostgresSystemError("x"), "system_error"),
        (wrapped(sa_exc.InternalError, "25006"), "read_only_transaction"),
        (wrapped(sa_exc.OperationalError, "55006"), "object_in_use"),
        (wrapped(sa_exc.ProgrammingError, "3D000"), "database_missing"),
        # A prepared statement a migration made stale: SQLAlchemy has cleared its caches.
        (
            wrapped(
                sa_exc.NotSupportedError,
                "0A000",
                cause=asyncpg.InvalidCachedStatementError("cached plan must not change"),
            ),
            "stale_statement",
        ),
        (asyncpg.InvalidCachedStatementError("x"), "stale_statement"),
        # No SQLSTATE: decided by the type.
        (sa_exc.TimeoutError("QueuePool limit reached"), "pool_timeout"),
        (TimeoutError(), "client_timeout"),
        (ConnectionRefusedError(111, "refused"), "connection_failed"),
        (OSError("network unreachable"), "connection_failed"),
        (wrapped(sa_exc.InterfaceError, None, invalidated=True), "connection_failed"),
        (wrapped(sa_exc.InterfaceError, None, cause=ConnectionResetError()), "connection_failed"),
        (wrapped(sa_exc.DatabaseError, None, cause=TimeoutError()), "client_timeout"),
        (wrapped(sa_exc.DatabaseError, None, cause=OSError()), "connection_failed"),
        (wrapped(sa_exc.DatabaseError, None, invalidated=True), "connection_failed"),
        (sa_exc.PendingRollbackError("rolled back"), "connection_failed"),
        (sa_exc.DisconnectionError("gone"), "connection_failed"),
        # An invalidated connection wins over any SQLSTATE: the outcome is unknown.
        (wrapped(sa_exc.IntegrityError, "23505", invalidated=True), "connection_failed"),
    ],
)
def test_infrastructure_failures_are_unavailable(error: BaseException, expected: str) -> None:
    assert code_of(translate_error(error)) == (StorageUnavailable, expected)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (asyncpg.CheckViolationError("x"), "CheckViolationError:23514"),
        (asyncpg.UniqueViolationError("x"), "UniqueViolationError:23505"),
        (wrapped(sa_exc.IntegrityError, "23503"), "IntegrityError:23503"),
        (asyncpg.InvalidTextRepresentationError("x"), "InvalidTextRepresentationError:22P02"),
        (wrapped(sa_exc.DataError, "22003"), "DataError:22003"),
    ],
)
def test_constraint_and_data_errors_are_conflicts(error: BaseException, expected: str) -> None:
    assert code_of(translate_error(error)) == (StorageConflict, expected)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (wrapped(sa_exc.ProgrammingError, "42601"), "ProgrammingError:42601"),
        (asyncpg.InsufficientPrivilegeError("x"), "InsufficientPrivilegeError:42501"),
        (asyncpg.exceptions.InternalClientError("x"), "InternalClientError"),
        (sa_exc.ArgumentError("bad statement"), "ArgumentError"),
        (wrapped(sa_exc.DatabaseError, None), "DatabaseError"),
        # They fail the same way on every delivery: retrying would block the queue (§6.1).
        (wrapped(sa_exc.InternalError, "XX000"), "InternalError:XX000"),
        (wrapped(sa_exc.InternalError, "XX001"), "InternalError:XX001"),
        (wrapped(sa_exc.OperationalError, "58P01"), "OperationalError:58P01"),
        (wrapped(sa_exc.OperationalError, "58P02"), "OperationalError:58P02"),
        # An integrity violation reported as a rollback repeats like class 23 (not RETRY).
        (wrapped(sa_exc.OperationalError, "40002"), "OperationalError:40002"),
        (
            asyncpg.TransactionIntegrityConstraintViolationError("x"),
            "TransactionIntegrityConstraintViolationError:40002",
        ),
        # Client-side errors without a SQLSTATE that are not a lost link.
        (asyncpg.InterfaceError("another operation is in progress"), "InterfaceError"),
        (wrapped(sa_exc.InterfaceError, None), "InterfaceError"),
        (wrapped(sa_exc.OperationalError, None), "OperationalError"),
        # Another 0A000 than a stale statement repeats.
        (wrapped(sa_exc.NotSupportedError, "0A000"), "NotSupportedError:0A000"),
        # The internal error left after a migration changed a type is not told apart from a
        # real one (that would mean reading the message): it stays a handler error.
        (
            wrapped(sa_exc.InternalError, "XX000", cause=asyncpg.InternalServerError("x")),
            "InternalError:XX000",
        ),
        # The client-side DataError of asyncpg is an InterfaceError without a SQLSTATE: it
        # repeats like any other misuse of the driver (0.32 raises the 22000 one instead).
        (ClientDataError("invalid input for query argument $1"), "DataError"),
        (wrapped(sa_exc.InterfaceError, None, cause=ClientDataError("x")), "InterfaceError"),
        (wrapped(sa_exc.DBAPIError, None, cause=ClientDataError("x")), "DBAPIError"),
    ],
)
def test_other_errors_are_neither_retried_nor_conflicts(
    error: BaseException, expected: str
) -> None:
    assert code_of(translate_error(error)) == (StorageError, expected)


def test_translated_errors_carry_only_the_code() -> None:
    for kind in (sa_exc.OperationalError, sa_exc.IntegrityError, sa_exc.ProgrammingError):
        error = translate_error(wrapped(kind, "40001"))
        text = repr(error) + str(error)
        assert "UPDATE" not in text
        assert "hunter2" not in text
        assert "secret-id" not in text


class StubResult:
    def __init__(self, row: Any = None) -> None:
        self._row = row

    def mappings(self) -> StubResult:
        return self

    def first(self) -> Any:
        return self._row


class StubConnection:
    """Records the calls of the adapter; any step can be made to fail."""

    def __init__(self, **failures: BaseException) -> None:
        self.failures = failures
        self.calls: list[str] = []
        self.options: dict[str, object] = {}

    async def _step(self, name: str) -> None:
        self.calls.append(name)
        failure = self.failures.get(name)
        if failure is not None:
            raise failure

    async def execution_options(self, **options: object) -> StubConnection:
        await self._step("execution_options")
        self.options.update(options)
        return self

    async def begin(self) -> None:
        await self._step("begin")

    async def execute(self, _statement: object) -> StubResult:
        await self._step("execute")
        return StubResult()

    async def commit(self) -> None:
        await self._step("commit")

    async def rollback(self) -> None:
        await self._step("rollback")

    async def invalidate(self) -> None:
        await self._step("invalidate")

    async def close(self) -> None:
        await self._step("close")


class StubEngine:
    def __init__(self, connection: StubConnection | None = None, error: Exception | None = None):
        self.connection = connection or StubConnection()
        self.error = error

    async def connect(self) -> StubConnection:
        if self.error is not None:
            raise self.error
        return self.connection


def storage_on(engine: StubEngine) -> PgWorkerStorage:
    return PgWorkerStorage(cast(AsyncEngine, engine))


@pytest.mark.case("MQ-08")
async def test_statement_errors_are_raised_without_their_chain(stream: io.StringIO) -> None:
    connection = StubConnection(execute=wrapped(sa_exc.OperationalError, "40P01"))
    with pytest.raises(StorageUnavailable, match=r"^deadlock$") as caught:
        await storage_on(StubEngine(connection)).load_task(uuid.uuid7())
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None
    rendered = "".join(traceback.format_exception(caught.value)) + stream.getvalue()
    for secret in ("UPDATE", "hunter2", "secret-id", "server text"):
        assert secret not in rendered
    assert connection.calls == ["execution_options", "execute", "invalidate", "close"]
    entries = [json.loads(line) for line in stream.getvalue().splitlines()]
    [entry] = [e for e in entries if e["logger"] == "payments.db.worker_storage"]
    assert (entry["action"], entry["error_code"]) == ("storage.unavailable", "deadlock")
    assert entry["level"] == "WARNING"


@pytest.mark.parametrize(("state", "code"), [("58000", "system_error"), ("58030", "io_error")])
async def test_server_fault_is_retried_but_logged_as_an_error(
    state: str, code: str, stream: io.StringIO
) -> None:
    connection = StubConnection(execute=wrapped(sa_exc.OperationalError, state))
    with pytest.raises(StorageUnavailable, match=rf"^{code}$"):
        await storage_on(StubEngine(connection)).load_task(uuid.uuid7())
    entries = [json.loads(line) for line in stream.getvalue().splitlines()]
    [entry] = [e for e in entries if e["logger"] == "payments.db.worker_storage"]
    assert (entry["action"], entry["level"], entry["error_code"]) == (
        "storage.unavailable",
        "ERROR",
        code,
    )
    assert "frames" not in entry


async def test_read_with_another_error_rolls_back_and_keeps_the_connection() -> None:
    connection = StubConnection(execute=wrapped(sa_exc.ProgrammingError, "42703"))
    with pytest.raises(StorageError, match=r"^ProgrammingError:42703$"):
        await storage_on(StubEngine(connection)).load_task(uuid.uuid7())
    assert connection.calls == ["execution_options", "execute", "rollback", "close"]


async def test_read_of_a_missing_task_releases_the_connection() -> None:
    connection = StubConnection()
    assert await storage_on(StubEngine(connection)).load_task(uuid.uuid7()) is None
    assert connection.calls == ["execution_options", "execute", "close"]


async def test_cancelled_read_drops_the_connection() -> None:
    connection = StubConnection(execute=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await storage_on(StubEngine(connection)).load_task(uuid.uuid7())
    assert connection.calls == ["execution_options", "execute", "invalidate", "close"]


async def test_cancelled_read_whose_invalidate_is_cancelled_still_closes() -> None:
    connection = StubConnection(
        execute=asyncio.CancelledError(), invalidate=asyncio.CancelledError()
    )
    with pytest.raises(asyncio.CancelledError):
        await storage_on(StubEngine(connection)).load_task(uuid.uuid7())
    assert connection.calls == ["execution_options", "execute", "invalidate", "close"]


async def test_cancelled_rollback_drops_the_connection() -> None:
    connection = StubConnection(
        execute=wrapped(sa_exc.ProgrammingError, "42703"), rollback=asyncio.CancelledError()
    )
    with pytest.raises(asyncio.CancelledError):
        await storage_on(StubEngine(connection)).load_task(uuid.uuid7())
    assert connection.calls == ["execution_options", "execute", "rollback", "invalidate", "close"]


async def test_cancelled_while_pinning_the_isolation_level_drops_the_connection() -> None:
    connection = StubConnection(execution_options=asyncio.CancelledError())
    storage = storage_on(StubEngine(connection))
    with pytest.raises(asyncio.CancelledError):
        await storage.load_task(uuid.uuid7())
    assert connection.calls == ["execution_options", "invalidate", "close"]
    connection.calls.clear()
    with pytest.raises(asyncio.CancelledError):
        await storage.transaction().__aenter__()
    assert connection.calls == ["execution_options", "invalidate", "close"]


async def test_cancelled_begin_drops_the_connection() -> None:
    connection = StubConnection(begin=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await storage_on(StubEngine(connection)).transaction().__aenter__()
    assert connection.calls == ["execution_options", "begin", "invalidate", "close"]


async def test_connections_are_pinned_to_read_committed() -> None:
    connection = StubConnection()
    storage = storage_on(StubEngine(connection))
    await storage.load_task(uuid.uuid7())
    assert connection.options == {"isolation_level": "READ COMMITTED"}
    connection.options.clear()
    async with storage.transaction():
        pass
    assert connection.options == {"isolation_level": "READ COMMITTED"}


async def test_failure_to_pin_the_isolation_level_drops_the_connection() -> None:
    connection = StubConnection(execution_options=asyncpg.ConnectionDoesNotExistError("x"))
    with pytest.raises(StorageUnavailable, match=r"^connection_failed$"):
        await storage_on(StubEngine(connection)).load_task(uuid.uuid7())
    assert connection.calls == ["execution_options", "invalidate", "close"]


async def test_failed_connect_is_unavailable() -> None:
    storage = storage_on(StubEngine(error=ConnectionRefusedError(111, "refused")))
    with pytest.raises(StorageUnavailable, match=r"^connection_failed$"):
        await storage.load_task(uuid.uuid7())
    with pytest.raises(StorageUnavailable, match=r"^connection_failed$"):
        await storage.transaction().__aenter__()


async def test_failed_begin_is_unavailable_and_drops_the_connection() -> None:
    connection = StubConnection(begin=asyncpg.ConnectionDoesNotExistError("x"))
    with pytest.raises(StorageUnavailable, match=r"^connection_failed$"):
        await storage_on(StubEngine(connection)).transaction().__aenter__()
    assert connection.calls == ["execution_options", "begin", "invalidate", "close"]


async def run_scope(connection: StubConnection, body_error: BaseException | None = None) -> None:
    async with storage_on(StubEngine(connection)).transaction() as tx:
        assert await tx.lock_task(uuid.uuid7()) is None
        if body_error is not None:
            raise body_error


async def test_clean_exit_commits_and_releases() -> None:
    connection = StubConnection()
    await run_scope(connection)
    assert connection.calls == ["execution_options", "begin", "execute", "commit", "close"]


@pytest.mark.case("FLT-09")
@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (asyncpg.ConnectionDoesNotExistError("x"), "commit:connection_failed"),
        (wrapped(sa_exc.OperationalError, "40001"), "commit:serialization_failure"),
        # Even a constraint checked at COMMIT: the outcome is not known to be a rollback.
        (wrapped(sa_exc.IntegrityError, "23505"), "commit:IntegrityError:23505"),
        (wrapped(sa_exc.InterfaceError, None), "commit:InterfaceError"),
        (TimeoutError(), "commit:client_timeout"),
        (RuntimeError("anything"), "commit:RuntimeError"),
    ],
)
async def test_any_commit_failure_is_unavailable(failure: Exception, code: str) -> None:
    connection = StubConnection(commit=failure)
    with pytest.raises(StorageUnavailable) as caught:
        await run_scope(connection)
    assert str(caught.value) == code
    assert caught.value.__context__ is None
    assert connection.calls == [
        "execution_options",
        "begin",
        "execute",
        "commit",
        "invalidate",
        "close",
    ]


async def test_cancelled_commit_propagates_and_drops_the_connection() -> None:
    connection = StubConnection(commit=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await run_scope(connection)
    assert connection.calls[-2:] == ["invalidate", "close"]


async def test_unavailable_body_drops_the_connection_without_rollback() -> None:
    connection = StubConnection()
    with pytest.raises(StorageUnavailable):
        await run_scope(connection, StorageUnavailable("server_shutdown"))
    assert connection.calls == ["execution_options", "begin", "execute", "invalidate", "close"]


async def test_cancelled_body_drops_the_connection() -> None:
    connection = StubConnection()
    with pytest.raises(asyncio.CancelledError):
        await run_scope(connection, asyncio.CancelledError())
    assert connection.calls == ["execution_options", "begin", "execute", "invalidate", "close"]


async def test_other_body_error_rolls_back_and_propagates_unchanged() -> None:
    connection = StubConnection()
    failure = ValueError("from the stage")
    with pytest.raises(ValueError, match="from the stage") as caught:
        await run_scope(connection, failure)
    assert caught.value is failure
    assert connection.calls == ["execution_options", "begin", "execute", "rollback", "close"]


async def test_failed_rollback_drops_the_connection() -> None:
    connection = StubConnection(rollback=asyncpg.ConnectionDoesNotExistError("x"))
    with pytest.raises(StorageConflict):
        await run_scope(connection, StorageConflict("payment_state_changed"))
    assert connection.calls == [
        "execution_options",
        "begin",
        "execute",
        "rollback",
        "invalidate",
        "close",
    ]


async def test_close_and_invalidate_failures_are_swallowed() -> None:
    connection = StubConnection(
        commit=OSError(), invalidate=OSError(), close=asyncpg.InterfaceError("closed")
    )
    with pytest.raises(StorageUnavailable, match=r"^commit:connection_failed$"):
        await run_scope(connection)


async def test_exit_without_enter_is_a_bug() -> None:
    scope = storage_on(StubEngine()).transaction()
    with pytest.raises(RuntimeError, match="not entered"):
        await scope.__aexit__(None, None, None)


# --- refused rows -----------------------------------------------------------------------


def source_task() -> StoredTask:
    message_id, payment_id = uuid.uuid7(), uuid.uuid7()
    return StoredTask(
        message_id=message_id,
        payment_id=payment_id,
        kind=TaskKind.PAYMENT_PROCESS,
        attempt=3,
        payload={},
        request_id=uuid.uuid7(),
        handled=False,
        available_in_future=False,
    )


EXHAUSTED = (
    NewTask(TaskKind.PAYMENT_DEAD, 3, reason="processing_exhausted"),
    NewTask(TaskKind.WEBHOOK_SEND, 1),
)


def rows_for(source: StoredTask, event_id: uuid.UUID) -> list[Any]:
    return [
        new_row(task, source=source, event_id=event_id, row_id=uuid.uuid7()) for task in EXHAUSTED
    ]


def test_rows_of_the_decision_pass() -> None:
    source, event_id = source_task(), uuid.uuid7()
    check_rows(source, EXHAUSTED, rows_for(source, event_id), event_id=event_id)


def _mutations(source: StoredTask, event_id: uuid.UUID) -> list[tuple[list[Any], str]]:
    dead, send = rows_for(source, event_id)
    other = source_task()
    return [
        ([send, dead], "rows_differ_from_decision"),
        ([dead], "rows_differ_from_decision"),
        ([replace(dead, delay_seconds=2), send], "rows_differ_from_decision"),
        ([dead, replace(send, message_id=dead.message_id)], "duplicate_row_id"),
        ([dead, replace(send, message_id=source.message_id)], "duplicate_row_id"),
        ([dead, replace(send, request_id=other.request_id)], "row_of_another_source"),
        ([dead, replace(send, payment_id=other.payment_id)], "row_of_another_source"),
        ([dead, replace(send, payload={**send.payload, "extra": 1})], "invalid_payload"),
        ([dead, replace(send, payload={**send.payload, "attempt": 2})], "invalid_payload"),
        (
            [dead, replace(send, payload={**send.payload, "event_id": str(uuid.uuid7())})],
            "foreign_event",
        ),
        (
            [replace(dead, payload={**dead.payload, "source_message_id": str(uuid.uuid7())}), send],
            "foreign_source",
        ),
    ]


@pytest.mark.parametrize("index", range(11))
def test_rows_not_matching_the_decision_are_refused(index: int) -> None:
    source, event_id = source_task(), uuid.uuid7()
    rows, reason = _mutations(source, event_id)[index]
    with pytest.raises(StorageConflict, match=rf"^{reason}$"):
        check_rows(source, EXHAUSTED, rows, event_id=event_id)


# --- engine and source ------------------------------------------------------------------


def test_engine_is_the_shared_one_with_the_worker_name(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def spy(settings: Any, password: Any, **kwargs: Any) -> str:
        captured.update(kwargs, settings=settings, password=password)
        return "engine"

    monkeypatch.setattr(module, "database_engine", spy)
    settings, password = WorkerSettings(), SecretStr("a" * 64)
    assert worker_engine(settings, password) == "engine"
    assert captured == {
        "settings": settings,
        "password": password,
        "application_name": APPLICATION_NAME,
        "command_timeout": WORKER_COMMAND_TIMEOUT_SECONDS,
    }


async def test_real_engine_does_not_connect_or_show_the_password() -> None:
    engine = worker_engine(WorkerSettings(), SecretStr("b" * 64))
    try:
        assert engine.pool.size() == 4  # type: ignore[attr-defined]
        assert "b" * 64 not in repr(engine)
        assert engine.sync_engine.hide_parameters is True
    finally:
        await engine.dispose()


def test_module_never_deletes() -> None:
    source = Path(module.__file__).read_text(encoding="utf-8")
    code = re.sub(r'"""[\s\S]*?"""|#[^\n]*', "", source)
    assert not re.search(r"\b(delete|truncate)\b", code, flags=re.IGNORECASE)


# --- probe ------------------------------------------------------------------------------


class HangingEngine:
    async def connect(self) -> StubConnection:
        await asyncio.sleep(3600)
        raise AssertionError("unreachable")


async def test_probe_answers_true_and_releases_the_connection() -> None:
    connection = StubConnection()
    assert await storage_on(StubEngine(connection)).probe() is True
    assert connection.calls == ["execute", "close"]


@pytest.mark.case("MQ-08")
@pytest.mark.parametrize(
    ("engine", "code", "calls"),
    [
        (StubEngine(error=ConnectionRefusedError(111, "refused")), "connection_failed", []),
        (
            StubEngine(StubConnection(execute=asyncpg.AdminShutdownError("x"))),
            "server_shutdown",
            ["execute", "invalidate", "close"],
        ),
        (
            StubEngine(StubConnection(execute=wrapped(sa_exc.ProgrammingError, "42501"))),
            "ProgrammingError:42501",
            ["execute", "invalidate", "close"],
        ),
        (StubEngine(StubConnection(execute=RecursionError())), "RecursionError", None),
    ],
)
async def test_probe_answers_false_and_never_raises(
    engine: StubEngine, code: str, calls: list[str] | None, stream: io.StringIO
) -> None:
    assert await storage_on(engine).probe() is False
    if calls is not None:
        assert engine.connection.calls == calls
    entries = [json.loads(line) for line in stream.getvalue().splitlines()]
    [entry] = [e for e in entries if e["action"] == "storage.probe_failed"]
    assert (entry["level"], entry["error_code"]) == ("WARNING", code)
    assert "UPDATE" not in stream.getvalue()


async def test_probe_gives_up_after_its_timeout() -> None:
    storage = PgWorkerStorage(cast(AsyncEngine, HangingEngine()), probe_timeout=0.05)
    started = asyncio.get_running_loop().time()
    assert await storage.probe() is False
    assert asyncio.get_running_loop().time() - started < 1


async def test_cancelled_probe_propagates() -> None:
    storage = PgWorkerStorage(cast(AsyncEngine, HangingEngine()))
    task = asyncio.create_task(storage.probe())
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
