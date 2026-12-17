"""Isolate retries and revoked evidence on the affected turns."""

import sqlalchemy as sa
from alembic import op

revision = "memory_0012"
down_revision = "memory_0011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("memory_messages", sa.Column("original_digest", sa.String))
    op.add_column("memory_messages", sa.Column("retry_at", sa.DateTime(timezone=True)))
    op.add_column("memory_messages", sa.Column("failures", sa.Integer, nullable=False, server_default="0"))
    op.add_column("memory_messages", sa.Column("revocations", sa.JSON, nullable=False, server_default="[]"))
    with op.batch_alter_table("memory_dialogs") as batch:
        batch.drop_column("failures")
    with op.batch_alter_table("memory_spaces") as batch:
        batch.drop_column("generation")


def downgrade() -> None:
    op.add_column("memory_spaces", sa.Column("generation", sa.Integer, nullable=False, server_default="0"))
    op.add_column("memory_dialogs", sa.Column("failures", sa.Integer, nullable=False, server_default="0"))
    with op.batch_alter_table("memory_messages") as batch:
        batch.drop_column("original_digest")
        batch.drop_column("revocations")
        batch.drop_column("failures")
        batch.drop_column("retry_at")
