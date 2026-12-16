"""Persist authoritative Skill delivery results."""

import sqlalchemy as sa
from alembic import op

revision = "memory_0003"
down_revision = "memory_0002"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "memory_skill_deliveries",
        sa.Column("candidate_digest", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "memory_skill_deliveries",
        sa.Column("result_refs", sa.JSON(), nullable=True),
    )
    op.add_column(
        "memory_skill_deliveries",
        sa.Column("failure_reason", sa.Text(), nullable=True),
    )
    op.execute(
        sa.text(
            "UPDATE memory_skill_deliveries SET result_refs = '[]' WHERE result_refs IS NULL"
        )
    )
    with op.batch_alter_table("memory_skill_deliveries") as batch:
        batch.alter_column("result_refs", existing_type=sa.JSON(), nullable=False)


def downgrade():
    with op.batch_alter_table("memory_skill_deliveries") as batch:
        batch.drop_column("failure_reason")
        batch.drop_column("result_refs")
        batch.drop_column("candidate_digest")
