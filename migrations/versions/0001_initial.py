"""Initial schema: payments and outbox (spec §4.1, §4.2, Appendix D).

Every constraint is named. CHECK expressions are copied from Appendix D verbatim. There are
no triggers, functions or grants here: ``updated_at`` is set by the application, ``NOTIFY``
is sent by the application after COMMIT, and table privileges come from
``ALTER DEFAULT PRIVILEGES FOR ROLE migrator`` in the PostgreSQL init script (§8.1).

Revision ID: 0001
Revises:
Create Date: 2026-12-13
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

PAYMENTS_CHECKS: tuple[tuple[str, str], ...] = (
    ("ck_amount", "amount >= 0.01 AND amount <= 999999999999.99"),
    ("ck_currency", "currency IN ('RUB','USD','EUR')"),
    ("ck_metadata_obj", "jsonb_typeof(metadata) = 'object'"),
    ("ck_status", "status IN ('pending','succeeded','failed')"),
    (
        "ck_failure_code",
        "failure_code IS NULL OR failure_code IN ('declined','processing_exhausted')",
    ),
    ("ck_failure_only_failed", "(status = 'failed') = (failure_code IS NOT NULL)"),
    ("ck_process_attempts", "process_attempts BETWEEN 0 AND 3"),
    ("ck_pending_attempts", "status <> 'pending' OR process_attempts <= 2"),
    ("ck_final_attempts", "status = 'pending' OR process_attempts >= 1"),
    (
        "ck_final_fields",
        "(status = 'pending') = (processed_at IS NULL) AND (status = 'pending') = (event_id IS NULL)",
    ),
    (
        "ck_webhook_status",
        "webhook_status IN ('not_ready','scheduled','retry','delivered','dead_letter')",
    ),
    ("ck_webhook_not_ready", "(status = 'pending') = (webhook_status = 'not_ready')"),
    ("ck_webhook_attempts", "webhook_attempts BETWEEN 0 AND 3"),
    ("ck_webhook_scheduled", "webhook_status <> 'scheduled' OR webhook_attempts = 0"),
    ("ck_webhook_retry", "webhook_status <> 'retry' OR webhook_attempts IN (1,2)"),
    ("ck_webhook_dead", "webhook_status <> 'dead_letter' OR webhook_attempts = 3"),
    ("ck_webhook_delivered", "webhook_status <> 'delivered' OR webhook_attempts BETWEEN 1 AND 3"),
    (
        "ck_next_attempt",
        "(webhook_status IN ('scheduled','retry')) = (next_attempt_at IS NOT NULL)",
    ),
    ("ck_delivered_at", "(webhook_status = 'delivered') = (delivered_at IS NOT NULL)"),
    ("ck_idempotency_key", "idempotency_key ~ '^[A-Za-z0-9._:-]{1,128}$'"),
    ("ck_request_hash", "octet_length(request_hash) = 32"),
)

OUTBOX_CHECKS: tuple[tuple[str, str], ...] = (
    ("ck_kind", "kind IN ('payment.process','webhook.send','payment.dead','webhook.dead')"),
    ("ck_attempt", "attempt BETWEEN 1 AND 3"),
    ("ck_dead_attempt", "kind NOT LIKE '%.dead' OR attempt = 3"),
    ("ck_lease_pair", "(lease_token IS NULL) = (lease_until IS NULL)"),
    ("ck_publish_attempts", "publish_attempts >= 0"),
    ("ck_publish_after", "publish_after >= available_at"),
    ("ck_payload_obj", "jsonb_typeof(payload) = 'object'"),
    (
        "ck_payload_ids",
        "(payload->>'message_id')::uuid = id AND (payload->>'payment_id')::uuid = payment_id"
        " AND payload->>'kind' = kind AND (payload->>'attempt')::int = attempt",
    ),
)


def _timestamp(name: str, *, nullable: bool = False) -> sa.Column[datetime]:
    return sa.Column(name, sa.TIMESTAMP(timezone=True), nullable=nullable)


def _checks(checks: tuple[tuple[str, str], ...]) -> list[sa.CheckConstraint]:
    return [sa.CheckConstraint(sa.text(sql), name=name) for name, sql in checks]


def upgrade() -> None:
    op.create_table(
        "payments",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(128), nullable=False),
        sa.Column("request_hash", postgresql.BYTEA(), nullable=False),
        sa.Column("amount", sa.Numeric(14, 2), nullable=False),
        sa.Column("currency", sa.String(3), nullable=False),
        sa.Column("description", sa.String(500), nullable=False, server_default=sa.text("''")),
        sa.Column(
            "metadata", postgresql.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")
        ),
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
        sa.PrimaryKeyConstraint("id", name="pk_payments"),
        sa.UniqueConstraint("idempotency_key", name="uq_payments_idempotency_key"),
        sa.UniqueConstraint("event_id", name="uq_payments_event_id"),
        *_checks(PAYMENTS_CHECKS),
    )
    op.create_table(
        "outbox",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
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
        sa.PrimaryKeyConstraint("id", name="pk_outbox"),
        sa.ForeignKeyConstraint(
            ["payment_id"], ["payments.id"], name="fk_outbox_payment_id", ondelete="RESTRICT"
        ),
        # Also serves the history lookup by payment_id (spec §4.2): no separate FK index.
        sa.UniqueConstraint("payment_id", "kind", "attempt", name="uq_outbox_payment_kind_attempt"),
        *_checks(OUTBOX_CHECKS),
    )
    op.create_index(
        "uq_outbox_payment_dead",
        "outbox",
        ["payment_id", "kind"],
        unique=True,
        postgresql_where=sa.text("kind LIKE '%.dead'"),
    )
    op.create_index(
        "ix_outbox_unpublished",
        "outbox",
        ["publish_after", "available_at", "id"],
        postgresql_where=sa.text("published_at IS NULL AND handled_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_outbox_unpublished", table_name="outbox")
    op.drop_index("uq_outbox_payment_dead", table_name="outbox")
    op.drop_table("outbox")
    op.drop_table("payments")
