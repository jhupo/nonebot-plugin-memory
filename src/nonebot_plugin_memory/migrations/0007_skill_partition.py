"""Scope activation pointers and give correction cursors a creation timestamp."""

import sqlalchemy as sa
from alembic import op

revision = "memory_0007"
down_revision = "memory_0006"
branch_labels = None
depends_on = None


def upgrade():
    with op.batch_alter_table("memory_skill_overrides") as batch:
        batch.add_column(
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.func.now(),
            )
        )
    with op.batch_alter_table("memory_skill_activations") as batch:
        batch.drop_constraint("uq_memory_skill_activations_target_id", type_="unique")
        batch.add_column(
            sa.Column("partition_key", sa.String(64), nullable=False, server_default="")
        )
        batch.create_unique_constraint(
            "uq_memory_skill_activations_partition_key",
            ["partition_key", "target_id", "skill_key"],
        )


def downgrade():
    with op.batch_alter_table("memory_skill_activations") as batch:
        batch.drop_constraint(
            "uq_memory_skill_activations_partition_key", type_="unique"
        )
        batch.drop_column("partition_key")
        batch.create_unique_constraint(
            "uq_memory_skill_activations_target_id", ["target_id", "skill_key"]
        )
    with op.batch_alter_table("memory_skill_overrides") as batch:
        batch.drop_column("created_at")
