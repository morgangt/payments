"""Error mapping of the PostgreSQL repository, without a database (spec §3.3, §3.5, §7.3).

The behaviour against a real PostgreSQL is covered by ``tests/integration``.
"""

from __future__ import annotations

import logging
from typing import Any
from uuid import uuid7

import asyncpg
import pytest
from sqlalchemy import exc as sa_exc

from payments.application.ports import StorageError, StorageUnavailable
from payments.db.repo import PgPaymentRepository, classify
from payments.observability import JsonFormatter

pytestmark = pytest.mark.unit

SECRET_SQL = "INSERT INTO payments VALUES ('key-with-client-data')"


class _Orig(Exception):
    def __init__(self, sqlstate: str | None) -> None:
        super().__init__("driver text with client-data")
        self.sqlstate = sqlstate


def _dbapi(kind: type[sa_exc.DBAPIError], sqlstate: str | None) -> sa_exc.DBAPIError:
    return kind(SECRET_SQL, {"k": "client-data"}, _Orig(sqlstate), hide_parameters=True)


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (sa_exc.TimeoutError("QueuePool limit"), "pool_timeout"),
        (TimeoutError(), "client_timeout"),
        (_dbapi(sa_exc.OperationalError, "55P03"), "lock_timeout"),
        (asyncpg.exceptions.LockNotAvailableError("x"), "lock_timeout"),
        (_dbapi(sa_exc.DBAPIError, "57014"), "statement_timeout"),
        (_dbapi(sa_exc.DBAPIError, "40001"), "serialization_failure"),
        (asyncpg.exceptions.DeadlockDetectedError("x"), "deadlock"),
        (_dbapi(sa_exc.OperationalError, "08006"), "connection_failed"),
        (asyncpg.exceptions.ConnectionDoesNotExistError("x"), "connection_failed"),
        (asyncpg.exceptions.InterfaceError("connection is closed"), "connection_failed"),
        (ConnectionRefusedError(), "connection_failed"),
        (OSError("connect to 10.0.0.1:5432 failed for payments_api"), "connection_failed"),
        (asyncpg.exceptions.TooManyConnectionsError("x"), "insufficient_resources"),
        (_dbapi(sa_exc.OperationalError, "53100"), "insufficient_resources"),
        (asyncpg.exceptions.AdminShutdownError("x"), "server_shutdown"),
        (asyncpg.exceptions.CannotConnectNowError("x"), "server_shutdown"),
        (asyncpg.exceptions.InvalidPasswordError("x"), "auth_failed"),
        (asyncpg.exceptions.InvalidCatalogNameError("x"), "database_missing"),
        # A standby after failover, an object busy for a moment, an I/O error of the server.
        (_dbapi(sa_exc.InternalError, "25006"), "read_only_transaction"),
        (asyncpg.exceptions.ReadOnlySQLTransactionError("x"), "read_only_transaction"),
        (_dbapi(sa_exc.OperationalError, "55006"), "object_in_use"),
        (asyncpg.exceptions.ObjectInUseError("x"), "object_in_use"),
        (_dbapi(sa_exc.OperationalError, "58030"), "io_error"),
    ],
)
def test_transient_failures(error: BaseException, code: str) -> None:
    assert classify(error) == (True, code)


# The classes the worker has always retried (§6.1 step 6) are outages for the API too: 503
# with Retry-After (§3.5), not a 500. One list serves both, see transient_state.
@pytest.mark.parametrize(
    ("error", "code"),
    [
        # 40: the server rolled the transaction back; 40003 leaves its outcome unknown, a name
        # of its own in the log.
        (_dbapi(sa_exc.OperationalError, "40000"), "transaction_rollback"),
        (asyncpg.exceptions.TransactionRollbackError("x"), "transaction_rollback"),
        (_dbapi(sa_exc.OperationalError, "40003"), "completion_unknown"),
        (asyncpg.exceptions.StatementCompletionUnknownError("x"), "completion_unknown"),
        # 57: operator intervention; 57P0x keeps its own name.
        (_dbapi(sa_exc.OperationalError, "57000"), "operator_intervention"),
        (asyncpg.exceptions.OperatorInterventionError("x"), "operator_intervention"),
        (asyncpg.exceptions.DatabaseDroppedError("x"), "server_shutdown"),
        (asyncpg.exceptions.IdleSessionTimeoutError("x"), "server_shutdown"),
        # 25P03, 25P04: the idle and transaction timeouts end the session or the transaction.
        (_dbapi(sa_exc.OperationalError, "25P03"), "idle_in_transaction_timeout"),
        (
            asyncpg.exceptions.IdleInTransactionSessionTimeoutError("x"),
            "idle_in_transaction_timeout",
        ),
        (_dbapi(sa_exc.InternalError, "25P04"), "transaction_timeout"),
        (asyncpg.exceptions.TransactionTimeoutError("x"), "transaction_timeout"),
        # 58000: a system error of the server, like the I/O error 58030.
        (_dbapi(sa_exc.OperationalError, "58000"), "system_error"),
        (asyncpg.exceptions.PostgresSystemError("x"), "system_error"),
    ],
)
def test_classes_the_worker_retries_are_transient(error: BaseException, code: str) -> None:
    assert classify(error) == (True, code)


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (_dbapi(sa_exc.IntegrityError, "23514"), "IntegrityError:23514"),
        (_dbapi(sa_exc.IntegrityError, "23505"), "IntegrityError:23505"),
        (asyncpg.exceptions.CheckViolationError("x"), "CheckViolationError:23514"),
        (_dbapi(sa_exc.ProgrammingError, "42501"), "ProgrammingError:42501"),
        (_dbapi(sa_exc.ProgrammingError, "42P01"), "ProgrammingError:42P01"),
        (_dbapi(sa_exc.ProgrammingError, "42703"), "ProgrammingError:42703"),
        (_dbapi(sa_exc.DataError, "22001"), "DataError:22001"),
        (_dbapi(sa_exc.InterfaceError, None), "InterfaceError"),
        (_dbapi(sa_exc.DBAPIError, "XX000"), "DBAPIError:XX000"),
        # Missing or duplicate files of the server repeat on every attempt, unlike 58000.
        (_dbapi(sa_exc.OperationalError, "58P01"), "OperationalError:58P01"),
        (asyncpg.exceptions.UndefinedFileError("x"), "UndefinedFileError:58P01"),
        (_dbapi(sa_exc.OperationalError, "58P02"), "OperationalError:58P02"),
        # 40002 is an integrity violation reported as a rollback: it repeats like class 23.
        (_dbapi(sa_exc.OperationalError, "40002"), "OperationalError:40002"),
        (
            asyncpg.exceptions.TransactionIntegrityConstraintViolationError("x"),
            "TransactionIntegrityConstraintViolationError:40002",
        ),
        (sa_exc.NoResultFound(), "NoResultFound"),
        (sa_exc.CompileError("x"), "CompileError"),
        (sa_exc.ArgumentError("x"), "ArgumentError"),
        (asyncpg.exceptions.InternalClientError("x"), "InternalClientError"),
    ],
)
def test_failures_a_retry_cannot_fix(error: BaseException, code: str) -> None:
    assert classify(error) == (False, code)


def _stale(kind: type[sa_exc.DBAPIError] = sa_exc.NotSupportedError) -> sa_exc.DBAPIError:
    """What SQLAlchemy raises for a statement a migration invalidated: the adapter error in
    ``orig`` (SQLSTATE copied), asyncpg's exception as its cause."""
    orig = _Orig("0A000")
    orig.__cause__ = asyncpg.exceptions.InvalidCachedStatementError("plan changed")
    return kind(SECRET_SQL, {"k": "client-data"}, orig, hide_parameters=True)


@pytest.mark.parametrize(
    "error",
    [
        asyncpg.exceptions.InvalidCachedStatementError("cached plan must not change result type"),
        _stale(),
        _stale(sa_exc.DBAPIError),
    ],
    ids=["driver", "wrapped", "wrapped_generic"],
)
def test_statement_made_stale_by_a_migration_is_transient(error: BaseException) -> None:
    # SQLAlchemy clears its statement caches on this error: the retry prepares it again.
    assert classify(error) == (True, "stale_statement")


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (asyncpg.exceptions.FeatureNotSupportedError("x"), "FeatureNotSupportedError:0A000"),
        (_dbapi(sa_exc.NotSupportedError, "0A000"), "NotSupportedError:0A000"),
    ],
)
def test_other_unsupported_features_are_not_retried(error: BaseException, code: str) -> None:
    assert classify(error) == (False, code)


def test_invalidated_connection_is_transient() -> None:
    error = _dbapi(sa_exc.DBAPIError, "XX000")
    error.connection_invalidated = True
    assert classify(error) == (True, "connection_failed")


class _Failing:
    """Engine stand-in whose ``connect()`` raises ``error``."""

    def __init__(self, error: BaseException) -> None:
        self.error = error

    def connect(self) -> Any:
        raise self.error


def _opaque(exc: pytest.ExceptionInfo[Exception]) -> None:
    # Not even hidden behind ``from None``: no reference to the driver error at all, whose
    # message may quote SQL or a key value.
    assert str(exc.value) == ""
    assert exc.value.__cause__ is None
    assert exc.value.__context__ is None


@pytest.mark.parametrize(
    "error",
    [
        _dbapi(sa_exc.OperationalError, "08006"),
        _dbapi(sa_exc.DBAPIError, "57014"),
        OSError("connect to 10.0.0.1:5432 failed for payments_api"),
        sa_exc.TimeoutError("QueuePool limit"),
    ],
)
async def test_transient_failures_become_storage_unavailable(
    error: BaseException, caplog: pytest.LogCaptureFixture
) -> None:
    repo = PgPaymentRepository(_Failing(error))  # type: ignore[arg-type]

    with pytest.raises(StorageUnavailable) as exc:
        await repo.find_by_key("key-1")

    _opaque(exc)
    [record] = [r for r in caplog.records if r.getMessage() == "db.unavailable"]
    fields: dict[str, Any] = record.fields  # type: ignore[attr-defined]
    assert fields == {"component": "find_by_key", "error_code": classify(error)[1]}
    assert record.levelno == logging.WARNING
    assert "10.0.0.1" not in caplog.text


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (_dbapi(sa_exc.OperationalError, "58000"), "system_error"),
        (asyncpg.exceptions.PostgresSystemError("x"), "system_error"),
        (_dbapi(sa_exc.OperationalError, "58030"), "io_error"),
    ],
)
async def test_server_fault_is_a_503_logged_as_an_error(
    error: BaseException, code: str, caplog: pytest.LogCaptureFixture
) -> None:
    # The next attempt may get through (503, §3.5), but a fault of the server that lasts must
    # not hide among the warnings of ordinary outages.
    repo = PgPaymentRepository(_Failing(error))  # type: ignore[arg-type]
    for call in (repo.find_by_key("key-1"), repo.ready()):
        with pytest.raises(StorageUnavailable):
            await call
    records = [r for r in caplog.records if r.getMessage() == "db.unavailable"]
    assert [r.levelno for r in records] == [logging.ERROR, logging.ERROR]
    assert [r.fields["error_code"] for r in records] == [code, code]  # type: ignore[attr-defined]
    assert not any(r.exc_info for r in records)  # no frames: it is not a bug


@pytest.mark.parametrize(
    "error",
    [
        _dbapi(sa_exc.IntegrityError, "23514"),
        _dbapi(sa_exc.ProgrammingError, "42501"),
        sa_exc.NoResultFound(),
        asyncpg.exceptions.InternalClientError("x"),
    ],
)
async def test_other_failures_become_opaque_storage_errors(
    error: BaseException, caplog: pytest.LogCaptureFixture
) -> None:
    repo = PgPaymentRepository(_Failing(error))  # type: ignore[arg-type]

    with pytest.raises(StorageError) as exc:
        await repo.get(uuid7())

    _opaque(exc)
    [record] = [r for r in caplog.records if r.getMessage() == "db.failed"]
    fields: dict[str, Any] = record.fields  # type: ignore[attr-defined]
    assert fields == {"component": "get", "error_code": classify(error)[1]}
    assert record.levelno == logging.ERROR
    # What reaches stdout: the error class and frames, never the driver message or SQL.
    line = JsonFormatter("api").format(record)
    assert "client-data" not in line
    assert "INSERT" not in line
    assert '"error_type":' in line


async def test_ready_reports_a_permanent_failure_as_not_ready(
    caplog: pytest.LogCaptureFixture,
) -> None:
    repo = PgPaymentRepository(_Failing(_dbapi(sa_exc.ProgrammingError, "42P01")))  # type: ignore[arg-type]
    assert await repo.ready() is False
    # Polled every few seconds and expected before the first migration: one WARNING line per
    # probe, without the frames an ERROR on a request path carries.
    [record] = [r for r in caplog.records if r.getMessage() == "db.failed"]
    fields: dict[str, Any] = record.fields  # type: ignore[attr-defined]
    assert fields == {"component": "ready", "error_code": "ProgrammingError:42P01"}
    assert record.levelno == logging.WARNING
    assert not record.exc_info
    assert "frames" not in JsonFormatter("api").format(record)


async def test_missing_table_on_a_request_path_is_an_error_with_frames(
    caplog: pytest.LogCaptureFixture,
) -> None:
    repo = PgPaymentRepository(_Failing(_dbapi(sa_exc.ProgrammingError, "42P01")))  # type: ignore[arg-type]
    with pytest.raises(StorageError):
        await repo.get(uuid7())
    [record] = [r for r in caplog.records if r.getMessage() == "db.failed"]
    assert record.levelno == logging.ERROR
    assert '"frames":' in JsonFormatter("api").format(record)


@pytest.mark.parametrize("error", [ValueError("bug"), KeyError("bug")])
async def test_programming_errors_are_not_disguised_as_outages(error: BaseException) -> None:
    repo = PgPaymentRepository(_Failing(error))  # type: ignore[arg-type]
    with pytest.raises(type(error)):
        await repo.ready()
