"""Isolate worker queues and retain erasure cutoffs without storing deleted keys."""

import sqlalchemy as sa
from alembic import op

revision = "memory_0002"
down_revision = "memory_0001"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("memory_jobs", sa.Column("deployment", sa.String(128), nullable=True))
    op.add_column(
        "memory_erasures",
        sa.Column("cutoff", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "memory_erasures", sa.Column("key_digest", sa.String(64), nullable=True)
    )
    # The old schema had no authoritative erasure timestamp. Use migration time
    # as a conservative upper bound instead of admitting older model results.
    op.execute(sa.text("UPDATE memory_erasures SET cutoff = CURRENT_TIMESTAMP"))
    jobs = sa.table(
        "memory_jobs",
        sa.column("job_id"),
        sa.column("source", sa.JSON),
        sa.column("deployment"),
        sa.column("kind"),
        sa.column("state"),
    )
    scopes = sa.table("memory_scopes", sa.column("scope_id"), sa.column("deployment"))
    erasures = sa.table(
        "memory_erasures", sa.column("scope_id"), sa.column("erasure_id")
    )
    bind = op.get_bind()
    for job in bind.execute(sa.select(jobs.c.job_id, jobs.c.source, jobs.c.kind)).all():
        source = job.source or {}
        scope_id = source.get("scope_id")
        if job.kind == "erasure":
            scope_id = bind.scalar(
                sa.select(erasures.c.scope_id).where(
                    erasures.c.erasure_id == source.get("erasure_id")
                )
            )
        deployment = bind.scalar(
            sa.select(scopes.c.deployment).where(scopes.c.scope_id == scope_id)
        )
        if not deployment:
            raise RuntimeError("Cannot determine deployment for existing memory job")
        patch = {"deployment": deployment}
        if job.kind == "dispatch_trace":
            # Old extraction requests carry no renewable host grant.
            patch["state"] = "cancelled"
        bind.execute(jobs.update().where(jobs.c.job_id == job.job_id).values(**patch))
    with op.batch_alter_table("memory_jobs") as batch:
        batch.alter_column("deployment", existing_type=sa.String(128), nullable=False)
    with op.batch_alter_table("memory_erasures") as batch:
        batch.alter_column(
            "cutoff", existing_type=sa.DateTime(timezone=True), nullable=False
        )


def downgrade():
    with op.batch_alter_table("memory_erasures") as batch:
        batch.drop_column("key_digest")
        batch.drop_column("cutoff")
    with op.batch_alter_table("memory_jobs") as batch:
        batch.drop_column("deployment")
