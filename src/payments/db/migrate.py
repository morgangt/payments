"""Engine of the one-shot ``migrate`` service (spec §7.3, §8.1).

``migrations/env.py`` stays thin and takes the engine from here, so the connection rules are
typed and unit-tested: the schema owner role, no pool, no SQL echo, no SQL parameters in
exception text, UTC sessions and a bounded wait for locks.
"""

from __future__ import annotations

from typing import Final

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from payments.settings import MigratorSettings

APPLICATION_NAME: Final = "payments-migrate"
# DDL waiting behind a runtime lock would queue every later query on that table behind it.
LOCK_TIMEOUT: Final = "5s"


def migration_engine(settings: MigratorSettings) -> AsyncEngine:
    """Async engine for ``alembic upgrade``; reads the migrator password, does not connect."""
    return create_async_engine(
        settings.database_url(settings.db_user, settings.load_db_password()),
        poolclass=NullPool,
        echo=False,
        hide_parameters=True,
        connect_args={
            "server_settings": {
                "application_name": APPLICATION_NAME,
                "lock_timeout": LOCK_TIMEOUT,
                "timezone": "UTC",
            }
        },
    )
