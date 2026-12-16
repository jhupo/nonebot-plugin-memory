"""Keep a minimal grant reference for idle sealing and link successor traces."""

import sqlalchemy as sa
from alembic import op

revision = "memory_0006"
down_revision = "memory_0005"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("memory_traces", sa.Column("origin", sa.JSON(), nullable=True))
    op.add_column(
        "memory_traces", sa.Column("previous_trace_id", sa.String(36), nullable=True)
    )


def downgrade():
    op.drop_column("memory_traces", "previous_trace_id")
    op.drop_column("memory_traces", "origin")
