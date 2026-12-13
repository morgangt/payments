"""Engine and run of the one-shot ``migrate`` service (spec §7.3, §8.1).

``migrations/env.py`` stays thin and takes the engine and the online run from here, so the
connection rules and the log are typed and unit-tested: the schema owner role, no pool, no SQL
echo, no SQL parameters in exception text, UTC sessions and a bounded wait for locks.

The log is JSON like that of the other services. Alembic's own lines are held back with the
other library loggers; instead every applied revision is one ``migration.applied`` line with
its ``revision``, and any failure is one ``migration.failed`` line with the error type and
frames (never the message, which may quote SQL), then exit code 1 without a plain-text
traceback.

``migration.applied`` means the revision ran and was stamped in ``alembic_version``, inside
its own transaction (``transaction_per_migration``): Alembic calls the hook before that
transaction commits. If the COMMIT itself fails, ``migration.failed`` follows the
``migration.applied`` of the same revision, and that revision is not applied; the revisions
before it are. The outcome of a run is its exit code; what the database holds afterwards is
``alembic current`` (or ``/health/ready``).
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Collection, Mapping
from typing import Any, Final, NoReturn

from alembic.runtime.migration import MigrationContext, MigrationInfo
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from payments.observability import configure_logging, get_logger
from payments.settings import MigratorSettings

SERVICE: Final = "migrate"
APPLICATION_NAME: Final = "payments-migrate"
# DDL waiting behind a runtime lock would queue every later query on that table behind it.
LOCK_TIMEOUT: Final = "5s"

log = get_logger("payments.db.migrate")

type Migrate = Callable[[Connection], None]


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


def log_version(
    ctx: MigrationContext,
    step: MigrationInfo,
    heads: Collection[Any],
    run_args: Mapping[str, Any],
) -> None:
    """Alembic ``on_version_apply`` hook: one line per revision, once it is stamped.

    Stamped is not committed: the hook runs inside the revision's transaction (see the module
    docstring for what a failed COMMIT logs). Alembic passes every argument by name, so the
    unused ones keep their names.
    """
    action = "migration.applied" if step.is_upgrade else "migration.reverted"
    log.info(action, revision=step.up_revision_id)


async def _migrate(settings: MigratorSettings, migrate: Migrate) -> None:
    engine = migration_engine(settings)
    try:
        async with engine.connect() as connection:
            await connection.run_sync(migrate)
    finally:
        await engine.dispose()


def _fail() -> NoReturn:
    # Type and frames only: a driver message may quote SQL or a value.
    log.error("migration.failed", exc=True)
    raise SystemExit(1) from None


def run_online(migrate: Migrate) -> None:
    """Configure the JSON log, read the settings and run ``migrate`` on a new connection.

    Any failure, a bad configuration included, ends with ``migration.failed`` and exit code 1.
    """
    configure_logging(SERVICE)
    try:
        settings = MigratorSettings()
        configure_logging(SERVICE, settings.log_level)
        asyncio.run(_migrate(settings, migrate))
    except Exception:  # noqa: BLE001 - every failure of the one-shot service is reported alike
        _fail()
