"""Persist the audience bound to each recorded trace turn."""

import sqlalchemy as sa
from alembic import op

revision = "memory_0005"
down_revision = "memory_0004"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("memory_turns", sa.Column("audience", sa.JSON(), nullable=True))


def downgrade():
    op.drop_column("memory_turns", "audience")
