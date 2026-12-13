"""Alembic environment (spec §7.3, §8.1).

Online mode connects through an async SQLAlchemy engine (asyncpg) as the schema owner
``migrator``; the password comes from ``db_migrator_password`` and never reaches the log.
A caller that already holds a connection (integration tests) passes it in
``config.attributes["connection"]``. Offline mode (``--sql``) needs neither a database nor
secrets and writes the SQL to the configured output buffer.
"""

from __future__ import annotations

import asyncio

from alembic import context
from sqlalchemy.engine import Connection

from payments.db.migrate import migration_engine
from payments.observability import configure_logging
from payments.settings import MigratorSettings

OFFLINE_URL = "postgresql+asyncpg://"


def _run(connection: Connection) -> None:
    context.configure(connection=connection, transaction_per_migration=True)
    with context.begin_transaction():
        context.run_migrations()


def run_offline() -> None:
    # The same dialect as online mode, so the printed SQL is exactly what would be executed.
    context.configure(
        url=OFFLINE_URL,
        literal_binds=True,
        transaction_per_migration=True,
    )
    with context.begin_transaction():
        context.run_migrations()


async def _run_online(settings: MigratorSettings) -> None:
    engine = migration_engine(settings)
    try:
        async with engine.connect() as connection:
            await connection.run_sync(_run)
    finally:
        await engine.dispose()


def run_online() -> None:
    connection = context.config.attributes.get("connection")
    if isinstance(connection, Connection):
        _run(connection)
        return
    settings = MigratorSettings()
    configure_logging("migrate", settings.log_level)
    asyncio.run(_run_online(settings))


if context.is_offline_mode():
    run_offline()
else:
    run_online()
