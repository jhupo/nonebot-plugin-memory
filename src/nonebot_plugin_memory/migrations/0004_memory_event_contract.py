"""Add typed object references to durable extension events."""

import sqlalchemy as sa
from alembic import op

revision = "memory_0004"
down_revision = "memory_0003"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "memory_events",
        sa.Column("schema_version", sa.Integer(), nullable=False, server_default="1"),
    )
    op.add_column(
        "memory_events",
        sa.Column(
            "object_type",
            sa.String(length=128),
            nullable=False,
            server_default="legacy",
        ),
    )
    op.add_column(
        "memory_events",
        sa.Column(
            "object_id",
            sa.String(length=255),
            nullable=False,
            server_default="legacy",
        ),
    )


def downgrade():
    op.drop_column("memory_events", "object_id")
    op.drop_column("memory_events", "object_type")
    op.drop_column("memory_events", "schema_version")
