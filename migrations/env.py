"""Alembic environment (spec §7.3, §8.1).

Online mode connects through an async SQLAlchemy engine (asyncpg) as the schema owner
``migrator``; the password comes from ``db_migrator_password`` and never reaches the log,
which is JSON with one ``migration.applied`` line per stamped revision, written before its
transaction commits (:mod:`payments.db.migrate`).
A caller that already holds a sync connection (integration tests) passes it in
``config.attributes["connection"]``; anything else there is refused rather than silently
replaced by a new engine. Offline mode (``--sql``) needs neither a database nor secrets and
writes the SQL to the configured output buffer.
"""

from __future__ import annotations

from alembic import context
from sqlalchemy.engine import Connection

from payments.db.migrate import log_version
from payments.db.migrate import run_online as run_service

OFFLINE_URL = "postgresql+asyncpg://"


def _run(connection: Connection) -> None:
    context.configure(
        connection=connection, transaction_per_migration=True, on_version_apply=log_version
    )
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


def run_online() -> None:
    connection = context.config.attributes.get("connection")
    if connection is None:
        run_service(_run)
        return
    if not isinstance(connection, Connection):
        raise TypeError(
            'config.attributes["connection"] must be a sync sqlalchemy.engine.Connection, '
            f"got {type(connection).__name__}"
        )
    _run(connection)


if context.is_offline_mode():
    run_offline()
else:
    run_online()
