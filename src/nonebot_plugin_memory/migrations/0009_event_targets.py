"""Require explicit object references on every new event."""

import sqlalchemy as sa
from alembic import op

revision = "memory_0009"
down_revision = "memory_0008"
branch_labels = None
depends_on = None


def upgrade():
    with op.batch_alter_table("memory_events") as batch:
        batch.alter_column(
            "object_type", existing_type=sa.String(128), server_default=None
        )
        batch.alter_column(
            "object_id", existing_type=sa.String(255), server_default=None
        )


def downgrade():
    with op.batch_alter_table("memory_events") as batch:
        batch.alter_column(
            "object_type", existing_type=sa.String(128), server_default="legacy"
        )
        batch.alter_column(
            "object_id", existing_type=sa.String(255), server_default="legacy"
        )
