"""Error mapping of the PostgreSQL repository, without a database (spec §3.3, §3.5, §7.3).

The behaviour against a real PostgreSQL is covered by ``tests/integration``.
"""

from __future__ import annotations

import logging
from typing import Any
from uuid import uuid7

import asyncpg  # type: ignore[import-untyped]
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
    ],
)
def test_transient_failures(error: BaseException, code: str) -> None:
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
        (sa_exc.NoResultFound(), "NoResultFound"),
        (sa_exc.CompileError("x"), "CompileError"),
        (sa_exc.ArgumentError("x"), "ArgumentError"),
        (asyncpg.exceptions.InternalClientError("x"), "InternalClientError"),
    ],
)
def test_failures_a_retry_cannot_fix(error: BaseException, code: str) -> None:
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
    assert str(exc.value) == ""
    assert exc.value.__cause__ is None
    assert exc.value.__suppress_context__ is True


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


async def test_ready_reports_a_permanent_failure_as_not_ready() -> None:
    repo = PgPaymentRepository(_Failing(_dbapi(sa_exc.ProgrammingError, "42P01")))  # type: ignore[arg-type]
    assert await repo.ready() is False


@pytest.mark.parametrize("error", [ValueError("bug"), KeyError("bug")])
async def test_programming_errors_are_not_disguised_as_outages(error: BaseException) -> None:
    repo = PgPaymentRepository(_Failing(error))  # type: ignore[arg-type]
    with pytest.raises(type(error)):
        await repo.ready()
