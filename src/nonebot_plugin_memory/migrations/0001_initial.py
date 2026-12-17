"""Create the five tables for long-term memory and conversation learning."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ARRAY

revision = "memory_0011"
down_revision = None
branch_labels = ("nonebot_plugin_memory",)
depends_on = None


def upgrade() -> None:
    text = sa.String

    def col(name, type_=text, nullable=False):
        return sa.Column(name, type_, nullable=nullable)

    def stamp(name, nullable=False):
        return col(name, sa.DateTime(timezone=True), nullable)

    def pk(name="id"):
        return sa.Column(name, text, primary_key=True)

    op.create_table(
        "memory_items",
        pk(),
        col("scope"),
        col("key", text, True),
        col("content"),
        col("revision", sa.Integer),
        stamp("updated_at"),
        stamp("expires_at", True),
        col("evidence", sa.JSON),
        col("grams", sa.JSON().with_variant(ARRAY(sa.SmallInteger), "postgresql"), True),
        col("vector", sa.JSON, True),
        col("model", text, True),
        sa.UniqueConstraint("scope", "key", name=op.f("uq_memory_items_scope")),
    )
    op.create_index("ix_item_recent", "memory_items", ["scope", "updated_at"])
    op.create_index("ix_item_grams", "memory_items", ["grams"], postgresql_using="gin")
    op.create_table("memory_spaces", pk("scope"), col("revision", sa.Integer), col("generation", sa.Integer))
    op.create_table(
        "memory_dialogs",
        pk("scope"),
        pk("conversation"),
        col("claim", text, True),
        stamp("available"),
        col("failures", sa.Integer),
    )
    op.create_table(
        "memory_messages",
        pk(),
        col("scope"),
        col("conversation"),
        col("turn_id"),
        col("user"),
        col("assistant"),
        col("instructions", text, True),
        stamp("created_at"),
        stamp("expires_at"),
        col("processed", sa.Boolean),
        sa.UniqueConstraint("scope", "conversation", "turn_id", name=op.f("uq_memory_messages_scope")),
    )
    op.create_index("ix_pending_messages", "memory_messages", ["processed", "scope", "conversation", "created_at"])
    op.create_index("ix_memory_messages_expires_at", "memory_messages", ["expires_at"])
    op.create_table(
        "memory_suggestions",
        pk(),
        col("scope"),
        col("content"),
        col("target", text, True),
        col("revision", sa.Integer, True),
        col("evidence", sa.JSON),
        stamp("expires_at"),
    )
    op.create_index("ix_memory_suggestions_scope", "memory_suggestions", ["scope"])


def downgrade() -> None:
    for name in ("memory_suggestions", "memory_messages", "memory_dialogs", "memory_items", "memory_spaces"):
        op.drop_table(name)
