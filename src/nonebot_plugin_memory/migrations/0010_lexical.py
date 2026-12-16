"""Co-locate optional lexical projections with their authoritative entries."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ARRAY

revision = "memory_0010"
down_revision = "memory_0009"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "memory_entries",
        sa.Column(
            "lexical_grams",
            sa.JSON().with_variant(ARRAY(sa.SmallInteger), "postgresql"),
            nullable=True,
        ),
    )
    op.add_column(
        "memory_entries", sa.Column("lexical_version", sa.String(64), nullable=True)
    )
    op.create_index("ix_memory_lexical_version", "memory_entries", ["lexical_version"])
    op.create_index(
        "ix_memory_lexical_grams",
        "memory_entries",
        ["lexical_grams"],
        postgresql_using="gin",
    )
    if op.get_context().dialect.name != "postgresql":
        return
    op.create_check_constraint(
        "ck_memory_lexical_projection",
        "memory_entries",
        "lexical_version IS NULL OR lexical_grams IS NOT NULL",
    )
    # Also catches bulk expiry, recovery, and writers that do not know about the index.
    op.execute("""
        CREATE FUNCTION memory_invalidate_lexical() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            NEW.lexical_grams := NULL;
            NEW.lexical_version := NULL;
            RETURN NEW;
        END;
        $$
    """)
    op.execute("""
        CREATE TRIGGER memory_invalidate_lexical BEFORE INSERT OR UPDATE OF
            scope_id, generation, revision, status, topic, memory_key, content
        ON memory_entries FOR EACH ROW EXECUTE FUNCTION memory_invalidate_lexical()
    """)


def downgrade():
    if op.get_context().dialect.name == "postgresql":
        op.drop_constraint(
            "ck_memory_lexical_projection", "memory_entries", type_="check"
        )
        op.execute("DROP TRIGGER memory_invalidate_lexical ON memory_entries")
        op.execute("DROP FUNCTION memory_invalidate_lexical()")
    op.drop_index("ix_memory_lexical_grams", table_name="memory_entries")
    op.drop_index("ix_memory_lexical_version", table_name="memory_entries")
    with op.batch_alter_table("memory_entries") as batch:
        batch.drop_column("lexical_version")
        batch.drop_column("lexical_grams")
