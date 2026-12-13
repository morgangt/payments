"""Hand-built driver errors shared by the unit and property tests of the worker storage."""

from __future__ import annotations

from sqlalchemy import exc as sa_exc

SECRET_SQL = "UPDATE payments SET status = 'x' WHERE id = 'secret-id'"
SECRET_PARAMS = {"password": "hunter2-dsn-secret"}


class _Orig(Exception):
    """The adapter-level error SQLAlchemy keeps in ``orig``; it copies ``sqlstate``."""

    def __init__(self, message: str, sqlstate: str | None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


def wrapped(
    kind: type[sa_exc.DBAPIError],
    sqlstate: str | None,
    *,
    invalidated: bool = False,
    cause: BaseException | None = None,
) -> sa_exc.DBAPIError:
    orig = _Orig(f"server text {SECRET_SQL}", sqlstate)
    orig.__cause__ = cause
    return kind(SECRET_SQL, SECRET_PARAMS, orig, connection_invalidated=invalidated)
