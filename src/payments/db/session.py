"""Engine of the runtime services (spec §2.2, §7.3).

Pool size, overflow and the wait for a free connection come from the settings; running out
of the pool is a 3 s wait at most and then a 503. ``lock_timeout``, ``statement_timeout``,
``idle_in_transaction_session_timeout`` and the time zone belong to the database role
(``ALTER ROLE ... SET`` in the init script), not to this code. Only two client-side bounds
live here, for the cases the server cannot see: establishing a connection and a server that
stopped answering. The client bound is longer than any role timeout, so a slow statement is
always cancelled by PostgreSQL first.

No SQL echo; SQL parameters are hidden from exception text.
"""

from __future__ import annotations

from typing import Final

from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from payments.settings import ApiSettings, WorkerSettings

CONNECT_TIMEOUT_SECONDS: Final = 3.0
# One second above the role's statement_timeout (API 5 s, worker 10 s): the server cancels
# a slow statement first, the client gives up only on a server that stopped answering.
API_COMMAND_TIMEOUT_SECONDS: Final = 6.0
WORKER_COMMAND_TIMEOUT_SECONDS: Final = 11.0
# Long-lived connections are replaced now and then; a DB restart is caught by pre-ping.
POOL_RECYCLE_SECONDS: Final = 1800


def database_engine(
    settings: ApiSettings | WorkerSettings,
    password: SecretStr,
    *,
    application_name: str,
    command_timeout: float,
) -> AsyncEngine:
    """Pooled async engine for the service's own role. Does not connect."""
    return create_async_engine(
        settings.database_url(settings.db_user, password),
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_pool_max_overflow,
        pool_timeout=settings.db_pool_timeout_seconds,
        pool_pre_ping=True,
        pool_recycle=POOL_RECYCLE_SECONDS,
        # Spec §3.3 relies on READ COMMITTED; do not inherit a different server default.
        isolation_level="READ COMMITTED",
        echo=False,
        echo_pool=False,
        hide_parameters=True,
        connect_args={
            "timeout": CONNECT_TIMEOUT_SECONDS,
            "command_timeout": command_timeout,
            "server_settings": {"application_name": application_name},
        },
    )
