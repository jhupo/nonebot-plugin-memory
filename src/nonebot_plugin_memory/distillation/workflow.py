"""Authorized two-stage work. Model calls never inherit a database transaction."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from sqlalchemy import select

from .._utils import db_utc, utc_now
from ..exceptions import AccessDeniedError, ConfigurationError, RevisionConflictError
from ..providers import ModelClient
from ..scope import MemoryAccess, MemoryScope
from ..storage.models import ScopeRow, TraceRow, TurnRow
from ..tasks import JobLease, enqueue
from .consolidation import Consolidation
from .extraction import Extraction
from .persistence import (
    StaleBatch,
    apply_decisions,
    save_extraction,
)
from .prompts import PROMPT_VERSION
from .source import Source, SourceSegment, visible_spans

if TYPE_CHECKING:
    from ..memory import Memory


@dataclass(frozen=True, slots=True)
class TraceSnapshot:
    sources: dict[tuple[str, int], SourceSegment]
    times: dict[str, datetime]
    metadata: dict[str, dict]
    valid_until: datetime | None


@dataclass(frozen=True, slots=True)
class TraceJob:
    """A single leased operation bound to one sealed trace and host grant."""

    memory: Memory
    lease: JobLease
    target: MemoryScope
    stream: str

    @staticmethod
    async def _load(session, memory, source, *, lock=False):
        query = (
            select(ScopeRow, TraceRow)
            .join(TraceRow, TraceRow.scope_id == ScopeRow.scope_id)
            .where(
                ScopeRow.scope_id == source["scope_id"],
                ScopeRow.deployment == memory.config.memory_namespace,
                ScopeRow.generation == source["generation"],
                TraceRow.trace_id == source["trace_id"],
                TraceRow.generation == ScopeRow.generation,
                TraceRow.status == "sealed",
                TraceRow.revision == source["revision"],
            )
        )
        if lock:
            query = query.with_for_update(of=ScopeRow)
        pair = (await session.execute(query)).first()
        if not memory.config.memory_extraction_enabled or not pair:
            raise RevisionConflictError("stale trace")
        return pair

    @classmethod
    async def open(cls, memory, lease: JobLease) -> TraceJob:
        async with orm.get_session() as session:
            scope, trace = await cls._load(session, memory, lease.source)
            return cls(memory, lease, MemoryScope(scope.namespace, scope.key), trace.stream_key)

    async def authorize(self) -> MemoryAccess:
        return await self.lease.authorize(self.memory, self.lease.kind, self.target, write=True, stream=self.stream)

    async def current(self, session, *, committing: MemoryAccess | None = None):
        scope, trace = await self._load(session, self.memory, self.lease.source, lock=committing is not None)
        if trace.stream_key != self.stream or MemoryScope(scope.namespace, scope.key) != self.target:
            raise RevisionConflictError("stale trace")
        if committing is not None and committing.expires_at <= utc_now():
            raise AccessDeniedError("background grant expired")
        return scope, trace

    async def visible(self, session, trace, access, *, include=None, turn_ids=None):
        """Read each permitted turn once, retaining metadata only for visible evidence."""
        days = self.memory.config.memory_retention.trace_days
        if days is None:
            raise ConfigurationError("trace retention is required for distillation")
        lifetime = timedelta(days=days)
        cutoff = utc_now() - lifetime
        valid_until = None
        query = (
            select(TurnRow)
            .where(
                TurnRow.trace_id == trace.trace_id,
                TurnRow.scope_id == trace.scope_id,
                TurnRow.generation == trace.generation,
                TurnRow.stream_key == self.stream,
                TurnRow.purged_at.is_(None),
                TurnRow.observed_at > cutoff,
                TurnRow.expires_at.is_(None) | (TurnRow.expires_at > utc_now()),
            )
            .order_by(TurnRow.sequence)
        )
        if turn_ids is not None and len(turn_ids) <= 500:
            query = query.where(TurnRow.turn_id.in_(turn_ids))
        turns = await session.stream_scalars(query.execution_options(yield_per=64))
        sources, times, metadata = {}, {}, {}
        async for turn in turns:
            if tuple(turn.audience or ()) != access.audience:
                raise AccessDeniedError("trace audience changed")
            if include and not include(turn):
                continue
            for index, segment in enumerate(turn.content):
                text = segment.get("text")
                if not isinstance(text, str) or not text or self.lease.domain not in segment.get("allowed_domains", ()):
                    continue
                spans = tuple(visible_spans(text))
                if not spans:
                    continue
                sources[turn.turn_id, index] = SourceSegment(
                    text, spans, turn.role, turn.run_id, segment.get("outcome")
                )
                times[turn.turn_id] = db_utc(turn.observed_at)
                metadata[turn.turn_id] = turn.metadata_json
            if turn.turn_id in times:
                expiry = times[turn.turn_id] + lifetime
                if turn.expires_at:
                    expiry = min(expiry, db_utc(turn.expires_at))
                valid_until = min(valid_until, expiry) if valid_until else expiry
        return TraceSnapshot(sources, times, metadata, valid_until)

    @property
    def model(self) -> ModelClient:
        if self.memory._model is None:
            raise ConfigurationError("a model is required for distillation")
        return self.memory._model

    async def extract(self, access, stage, save, *, include=None):
        """Both domains use the same snapshot, authorization and commit boundary."""
        async with orm.get_session() as session:
            scope, trace = await self.current(session)
            original = await self.visible(session, trace, access, include=include)
        sources, times = original.sources, original.times
        outputs = []
        limit = self.memory.config.memory_extraction_max_chars
        for window, info in Source(sources).windows(trace, scope, times, limit):
            if info["window_index"]:
                access = await self.authorize()
                ids = {turn for turn, _ in window.parts}
                async with orm.get_session() as session:
                    current, latest = await self.current(session)
                    # A redaction can affect earlier windows. Check the whole snapshot
                    # on a scope change, otherwise only reread turns about to leave the DB.
                    changed = current.revision != scope.revision
                    fresh = await self.visible(
                        session,
                        latest,
                        access,
                        include=include,
                        turn_ids=None if changed else ids,
                    )
                    if (changed and fresh != original) or any(
                        fresh.sources.get(k) != sources[k]
                        or fresh.times.get(k[0]) != times[k[0]]
                        or fresh.metadata.get(k[0]) != original.metadata[k[0]]
                        for k in window.parts
                    ):
                        raise RevisionConflictError("source changed between extraction windows")
            if original.valid_until and original.valid_until <= utc_now():
                raise RevisionConflictError("source expired during extraction")
            outputs.append(await stage(window).run(self.model, trace=info, policy_version=self.lease.policy_version))
        access = await self.authorize()

        async def apply(session):
            scope, trace = await self.current(session, committing=access)
            if await self.visible(session, trace, access, include=include) != original:
                raise RevisionConflictError("source changed during model call")
            return await save(self, session, scope, outputs, times, access)

        return apply

    async def consolidate(self, access: MemoryAccess):
        async with orm.get_session() as session:
            scope, _ = await self.current(session)
            batch = await Consolidation.load(session, self, scope, access)
        result = (
            await batch.run(self.model, policy_version=self.lease.policy_version)
            if batch.snapshot["candidates"]
            else ()
        )
        access = await self.authorize()

        async def apply(session):
            scope, _ = await self.current(session, committing=access)
            if await Consolidation.load(session, self, scope, access) != batch:
                raise StaleBatch("retry against the current snapshot")
            return await apply_decisions(session, self.memory, self.lease.source, scope, result, access)

        return apply

    def follow_up(self, session, kind, **extra):
        enqueue(
            session,
            self.memory,
            kind,
            self.lease.job_id,
            {**self.lease.source, **extra},
            policy=self.lease.policy_version,
            domain=self.lease.domain,
            prompt=self.lease.prompt_version,
        )


async def prepare(memory, lease):
    if lease.prompt_version != PROMPT_VERSION or lease.kind not in {
        "extract",
        "consolidate",
    }:
        raise RevisionConflictError("unsupported extraction job")
    job = await TraceJob.open(memory, lease)
    access = await job.authorize()
    if lease.kind == "extract":
        return await job.extract(access, Extraction, save_extraction)
    return await job.consolidate(access)
