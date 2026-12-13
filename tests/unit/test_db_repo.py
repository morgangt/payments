"""Error mapping of the PostgreSQL repository, without a database (spec §3.3, §3.5, §7.3).

The behaviour against a real PostgreSQL is covered by ``tests/integration``.
"""

from __future__ import annotations

import logging
from typing import Any

import asyncpg  # type: ignore[import-untyped]
import pytest
from sqlalchemy import exc as sa_exc

from payments.application.ports import StorageUnavailable
from payments.db.repo import PgPaymentRepository, classify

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
        (_dbapi(sa_exc.DBAPIError, "57014"), "statement_timeout"),
        (_dbapi(sa_exc.IntegrityError, "23514"), "integrity_violation"),
        (_dbapi(sa_exc.DBAPIError, "23505"), "integrity_violation"),
        (asyncpg.exceptions.CheckViolationError("x"), "integrity_violation"),
        (asyncpg.exceptions.LockNotAvailableError("x"), "lock_timeout"),
        (_dbapi(sa_exc.OperationalError, "08006"), "connection_failed"),
        (_dbapi(sa_exc.InterfaceError, None), "connection_failed"),
        (ConnectionRefusedError(), "connection_failed"),
        (asyncpg.exceptions.ConnectionDoesNotExistError("x"), "connection_failed"),
        (_dbapi(sa_exc.DataError, "22001"), "db_error"),
        (asyncpg.exceptions.InvalidPasswordError("x"), "db_error"),
        (sa_exc.NoResultFound(), "db_error"),
    ],
)
def test_classify(error: BaseException, code: str) -> None:
    assert classify(error) == code


def test_invalidated_connection_is_a_connection_failure() -> None:
    error = _dbapi(sa_exc.DBAPIError, "XX000")
    error.connection_invalidated = True
    assert classify(error) == "connection_failed"


class _Failing:
    """Engine stand-in whose ``connect()`` raises ``error``."""

    def __init__(self, error: BaseException) -> None:
        self.error = error

    def connect(self) -> Any:
        raise self.error


@pytest.mark.parametrize(
    "error",
    [
        _dbapi(sa_exc.IntegrityError, "23514"),
        _dbapi(sa_exc.OperationalError, "08006"),
        OSError("connect to 10.0.0.1:5432 failed for payments_api"),
        asyncpg.exceptions.InternalClientError("x"),
    ],
)
async def test_errors_become_opaque_storage_unavailable(
    error: BaseException, caplog: pytest.LogCaptureFixture
) -> None:
    repo = PgPaymentRepository(_Failing(error))  # type: ignore[arg-type]

    with pytest.raises(StorageUnavailable) as exc:
        await repo.find_by_key("key-1")

    assert str(exc.value) == ""
    assert exc.value.__cause__ is None
    assert exc.value.__suppress_context__ is True
    [record] = [r for r in caplog.records if r.getMessage() == "db.unavailable"]
    fields: dict[str, Any] = record.fields  # type: ignore[attr-defined]
    assert fields == {"component": "find_by_key", "error_code": classify(error)}
    expected = logging.ERROR if fields["error_code"] == "integrity_violation" else logging.WARNING
    assert record.levelno == expected


@pytest.mark.parametrize("error", [ValueError("bug"), KeyError("bug")])
async def test_programming_errors_are_not_disguised_as_outages(error: BaseException) -> None:
    repo = PgPaymentRepository(_Failing(error))  # type: ignore[arg-type]
    with pytest.raises(type(error)):
        await repo.ready()
