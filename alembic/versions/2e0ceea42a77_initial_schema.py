# -*- coding: utf-8 -*-
"""initial schema: payments and outbox tables

Revision ID: 2e0ceea42a77
Revises:
Create Date: 2026-08-17

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "2e0ceea42a77"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    currency_enum: postgresql.ENUM = postgresql.ENUM(
        "RUB", "USD", "EUR", name="currency_enum"
    )
    payment_status_enum: postgresql.ENUM = postgresql.ENUM(
        "pending", "succeeded", "failed", name="payment_status_enum"
    )
    outbox_status_enum: postgresql.ENUM = postgresql.ENUM(
        "pending", "published", "failed", name="outbox_status_enum"
    )
    currency_enum.create(op.get_bind(), checkfirst=True)
    payment_status_enum.create(op.get_bind(), checkfirst=True)
    outbox_status_enum.create(op.get_bind(), checkfirst=True)

    op.create_table(
        "payments",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("amount", sa.Numeric(18, 2), nullable=False),
        sa.Column("currency", currency_enum, nullable=False),
        sa.Column("description", sa.String(length=1024), nullable=True),
        sa.Column("meta_data", postgresql.JSONB(), nullable=True),
        sa.Column("status", payment_status_enum, nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=False),
        sa.Column("webhook_url", sa.String(length=2048), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False
        ),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.create_index(
        "ix_payments_idempotency_key",
        "payments",
        ["idempotency_key"],
        unique=True
    )

    op.create_table(
        "outbox",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("aggregate_type", sa.String(length=64), nullable=False),
        sa.Column("aggregate_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column("status", outbox_status_enum, nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.create_index("ix_outbox_status", "outbox", ["status"])


def downgrade() -> None:
    op.drop_index("ix_outbox_status", table_name="outbox")
    op.drop_table("outbox")

    op.drop_index("ix_payments_idempotency_key", table_name="payments")
    op.drop_table("payments")

    postgresql.ENUM(name="outbox_status_enum").drop(op.get_bind(), checkfirst=True)
    postgresql.ENUM(name="payment_status_enum").drop(op.get_bind(), checkfirst=True)
    postgresql.ENUM(name="currency_enum").drop(op.get_bind(), checkfirst=True)
