"""Persist source deadlines and distinguish purged turns from empty messages."""

import sqlalchemy as sa
from alembic import op

revision = "memory_0008"
down_revision = "memory_0007"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("memory_summaries", sa.Column("access_digest", sa.String(64)))
    for name in ("expires_at", "purged_at"):
        op.add_column("memory_turns", sa.Column(name, sa.DateTime(timezone=True)))
    with op.batch_alter_table("memory_skill_candidates") as batch:
        batch.add_column(
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.func.now(),
            )
        )


def downgrade():
    op.drop_column("memory_summaries", "access_digest")
    with op.batch_alter_table("memory_skill_candidates") as batch:
        batch.drop_column("created_at")
    for name in ("purged_at", "expires_at"):
        op.drop_column("memory_turns", name)
