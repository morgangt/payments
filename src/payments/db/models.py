"""SQLAlchemy Core description of the schema created by migration 0001 (spec §4.1, §4.2).

The migration is the source of truth: these tables only describe the columns the queries
use, so no DDL is ever emitted from here. A unit test compares them with the migration.
"""

from __future__ import annotations

from datetime import datetime
from typing import Final

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# Revision the code is written against; ``/health/ready`` compares it with ``alembic_version``
# (spec §3.5). A unit test keeps it equal to the single Alembic head.
SCHEMA_REVISION: Final = "0001"

metadata = sa.MetaData()


def _timestamp(name: str, *, nullable: bool = False) -> sa.Column[datetime]:
    return sa.Column(name, sa.TIMESTAMP(timezone=True), nullable=nullable)


payments = sa.Table(
    "payments",
    metadata,
    sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
    sa.Column("idempotency_key", sa.String(128), nullable=False),
    sa.Column("request_hash", postgresql.BYTEA(), nullable=False),
    sa.Column("amount", sa.Numeric(14, 2, asdecimal=True), nullable=False),
    sa.Column("currency", sa.String(3), nullable=False),
    sa.Column("description", sa.String(500), nullable=False),
    # ``metadata`` is reserved on declarative classes only; a Core column may use the name.
    sa.Column("metadata", postgresql.JSONB(), nullable=False),
    sa.Column("webhook_url", sa.String(2048), nullable=False),
    sa.Column("status", sa.Text(), nullable=False),
    sa.Column("simulate_decline", sa.Boolean(), nullable=False),
    sa.Column("process_attempts", sa.SmallInteger(), nullable=False),
    sa.Column("failure_code", sa.Text(), nullable=True),
    _timestamp("created_at"),
    _timestamp("updated_at"),
    _timestamp("processed_at", nullable=True),
    sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=True),
    sa.Column("webhook_status", sa.Text(), nullable=False),
    sa.Column("webhook_attempts", sa.SmallInteger(), nullable=False),
    _timestamp("next_attempt_at", nullable=True),
    _timestamp("delivered_at", nullable=True),
    sa.Column("last_webhook_error", sa.String(64), nullable=True),
)

outbox = sa.Table(
    "outbox",
    metadata,
    sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
    sa.Column("payment_id", postgresql.UUID(as_uuid=True), nullable=False),
    sa.Column("kind", sa.Text(), nullable=False),
    sa.Column("attempt", sa.SmallInteger(), nullable=False),
    sa.Column("payload", postgresql.JSONB(), nullable=False),
    sa.Column("request_id", postgresql.UUID(as_uuid=True), nullable=False),
    _timestamp("created_at"),
    _timestamp("available_at"),
    sa.Column("lease_token", postgresql.UUID(as_uuid=True), nullable=True),
    _timestamp("lease_until", nullable=True),
    sa.Column("publish_attempts", sa.Integer(), nullable=False),
    _timestamp("publish_after"),
    sa.Column("last_publish_error", sa.String(64), nullable=True),
    _timestamp("published_at", nullable=True),
    _timestamp("handled_at", nullable=True),
)

alembic_version = sa.Table(
    "alembic_version",
    metadata,
    sa.Column("version_num", sa.String(32), primary_key=True),
)
