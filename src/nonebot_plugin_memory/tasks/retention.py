"""Bounded maintenance runs separately from the reserved erasure workers."""

from __future__ import annotations

from collections import defaultdict
from datetime import timedelta
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from sqlalchemy import String, cast, delete, func, select, update

from .._utils import utc_now
from ..storage.derived import scrub_copies
from ..storage.models import (
    EntryRow,
    EventRow,
    EvidenceRow,
    IdempotencyRow,
    IndexStateRow,
    JobRow,
    ObservationRow,
    ScopeRow,
    SkillCandidateRow,
    SkillOverrideRow,
    SummaryRow,
    TurnRow,
)
from .expiry import expire

if TYPE_CHECKING:
    from ..memory import Memory


class RetentionSweep:
    """Bound all cleanup stages to the same deployment, timestamp and batch size."""

    def __init__(self, memory: Memory, limit: int):
        if limit < 1:
            raise ValueError("positive maintenance batch size required")
        self.memory = memory
        self.limit = limit
        self.now = utc_now()
        self.scopes = select(ScopeRow.scope_id).where(ScopeRow.deployment == memory.config.memory_namespace)

    async def sources(self, session):
        config = self.memory.config
        scopes, now, limit = self.scopes, self.now, self.limit
        deadline = now - timedelta(days=config.memory_retention.trace_days or 0)
        turns = (
            await session.scalars(
                select(TurnRow)
                .where(
                    TurnRow.scope_id.in_(scopes),
                    TurnRow.purged_at.is_(None),
                    (TurnRow.expires_at <= now) | (TurnRow.observed_at <= deadline),
                )
                .order_by(TurnRow.observed_at)
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        ).all()
        groups = defaultdict(set)
        for turn in turns:
            groups[turn.scope_id, turn.generation].add(turn.turn_id)
            turn.content, turn.metadata_json, turn.purged_at = [], {}, now
            turn.actor_id, turn.audience, turn.run_id = "", [], None
        due = await session.execute(
            select(SkillOverrideRow.scope_id, SkillOverrideRow.generation)
            .where(
                SkillOverrideRow.scope_id.in_(scopes),
                SkillOverrideRow.expires_at <= now,
                SkillOverrideRow.status.not_in(("expired", "forgotten")),
            )
            .distinct()
            .limit(limit)
        )
        for key in due:
            groups.setdefault(tuple(key), set())
        for (scope_id, generation), ids in groups.items():
            await scrub_copies(session, scope_id, generation, turns=ids, now=now)

    async def candidates(self, session):
        config = self.memory.config
        scopes, now, limit = self.scopes, self.now, self.limit
        cutoff = now - timedelta(days=config.memory_retention.candidate_days)
        await session.execute(
            update(SkillCandidateRow)
            .where(
                SkillCandidateRow.candidate_id.in_(
                    select(SkillCandidateRow.candidate_id)
                    .where(
                        SkillCandidateRow.scope_id.in_(scopes),
                        SkillCandidateRow.created_at <= cutoff,
                        SkillCandidateRow.status.not_in(("expired", "erased")),
                    )
                    .limit(limit)
                )
            )
            .values(
                status="expired",
                condition="",
                old_behavior="",
                new_behavior="",
                evidence=[],
            )
        )
        invalid = (
            select(EvidenceRow.observation_id)
            .join(TurnRow, EvidenceRow.turn_id == TurnRow.turn_id)
            .where(TurnRow.purged_at.is_not(None))
        )
        consumed = (
            select(
                ObservationRow.observation_id.label("id"),
                func.row_number()
                .over(
                    partition_by=ObservationRow.scope_id,
                    order_by=(
                        ObservationRow.created_at.desc(),
                        ObservationRow.observation_id,
                    ),
                )
                .label("pos"),
            )
            .where(
                ObservationRow.scope_id.in_(scopes),
                ObservationRow.status.in_(("applied", "dismissed")),
            )
            .subquery()
        )
        outside = select(consumed.c.id).where(consumed.c.pos > config.memory_observation_window)
        candidates = await session.scalars(
            select(ObservationRow)
            .where(
                ObservationRow.scope_id.in_(scopes),
                ObservationRow.status.not_in(("erased", "expired", "archived")),
                (ObservationRow.created_at <= cutoff)
                | ObservationRow.observation_id.in_(invalid)
                | ObservationRow.observation_id.in_(outside),
            )
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        jobs = set()
        for row in candidates:
            # Archiving a consumed candidate never withdraws the independent long-term fact.
            row.status = "archived" if row.status in {"dismissed", "applied"} else "expired"
            row.revision += 1
            row.content = row.memory_key = ""
            jobs.add(row.extraction_id)
        if jobs:
            await session.execute(
                update(JobRow)
                .where(
                    JobRow.deployment == config.memory_namespace,
                    JobRow.job_id.in_(jobs),
                )
                .values(result=None)
            )

    async def audit(self, session):
        config = self.memory.config
        scopes, now, limit = self.scopes, self.now, self.limit
        await session.execute(
            delete(IdempotencyRow).where(
                IdempotencyRow.id.in_(
                    select(IdempotencyRow.id)
                    .where(
                        IdempotencyRow.namespace == config.memory_namespace,
                        IdempotencyRow.expires_at <= now,
                    )
                    .limit(limit)
                )
            )
        )
        live = (
            select(JobRow.job_id)
            .where(
                JobRow.deployment == config.memory_namespace,
                JobRow.kind.in_(("event", "extension_erase")),
                JobRow.state.not_in(("succeeded", "cancelled")),
                JobRow.source["event_id"].as_string() == EventRow.event_id,
            )
            .correlate(EventRow)
            .exists()
        )
        # The staged partition replays entry changes after its initial scan. The
        # events remain indispensable until the partition is swapped or retired.
        rebuilding = (
            select(IndexStateRow.id)
            .where(
                IndexStateRow.scope_id == EventRow.scope_id,
                IndexStateRow.status == "building",
                EventRow.kind == "entry.changed",
            )
            .correlate(EventRow)
            .exists()
        )
        stale = (
            select(EventRow.event_id)
            .where(
                EventRow.scope_id.in_(scopes),
                EventRow.occurred_at <= now - timedelta(days=config.memory_retention.event_days),
                ~live,
                ~rebuilding,
            )
            .limit(limit)
        )
        await session.execute(delete(EventRow).where(EventRow.event_id.in_(stale)))
        await session.execute(delete(SummaryRow).where(SummaryRow.scope_id.in_(scopes), SummaryRow.valid_until <= now))
        for spec in self.memory._extensions.specs.values():
            for table in spec.tables:
                await session.execute(delete(table).where(table.c.scope_id.in_(scopes), table.c.expires_at <= now))

    async def entries(self, session):
        memory, now, limit = self.memory, self.now, self.limit
        due = await session.execute(
            select(
                EntryRow.scope_id,
                EntryRow.entry_id,
                EntryRow.generation,
                EntryRow.revision,
                JobRow.source,
            )
            .select_from(EntryRow)
            .join(ScopeRow, ScopeRow.scope_id == EntryRow.scope_id)
            .outerjoin(
                JobRow,
                (JobRow.deployment == ScopeRow.deployment)
                & (JobRow.domain == "memory")
                & (JobRow.kind == "expire")
                & (JobRow.dedupe_key == EntryRow.entry_id + ":" + cast(EntryRow.revision, String)),
            )
            .where(
                ScopeRow.deployment == memory.config.memory_namespace,
                EntryRow.generation == ScopeRow.generation,
                EntryRow.status == "active",
                EntryRow.expires_at <= now,
            )
            .order_by(EntryRow.scope_id, EntryRow.entry_id)
            .limit(limit)
        )
        for row in due.mappings():
            await expire(session, memory, row["source"] or row)


async def sweep(memory: Memory, *, limit=128):
    batch = RetentionSweep(memory, limit)
    async with orm.get_session() as session, session.begin():
        await batch.sources(session)
        await batch.candidates(session)
        await batch.audit(session)
    async with orm.get_session() as session, session.begin():
        await batch.entries(session)


async def cap_entries(memory):
    """Apply a newly shortened maximum before the first read, never extend an expiry."""
    policy = memory.config.memory_retention
    scopes = select(ScopeRow.scope_id).where(ScopeRow.deployment == memory.config.memory_namespace)
    after = ""
    while True:
        async with orm.get_session() as session, session.begin():
            rows = (
                await session.scalars(
                    select(EntryRow)
                    .where(
                        EntryRow.scope_id.in_(scopes),
                        EntryRow.entry_id > after,
                        EntryRow.status == "active",
                    )
                    .order_by(EntryRow.entry_id)
                    .limit(256)
                    .with_for_update()
                )
            ).all()
            if not rows:
                return
            changed = set()
            for row in rows:
                deadline = policy.evaluate(row.observed_at, row.expires_at)
                if deadline != row.expires_at:
                    row.expires_at = deadline
                    changed.add(row.scope_id)
            if changed:
                await session.execute(delete(SummaryRow).where(SummaryRow.scope_id.in_(changed)))
            after = rows[-1].entry_id
