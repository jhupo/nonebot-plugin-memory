"""Candidate listing and review for the Memory object."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Literal, overload

import nonebot_plugin_orm as orm
from sqlalchemy import select

from .._utils import db_utc, utc_now
from ..entries import ensure_current, snapshot
from ..entries.write import EntryChanges
from ..exceptions import RevisionConflictError
from ..pagination import page as read_page
from ..scope import MemoryAccess, MemoryScope
from ..storage.idempotency import WriteRequest
from ..storage.models import (
    EntryRow,
    EvidenceRow,
    ObservationRow,
    ScopeRow,
    TraceRow,
)
from ..storage.scopes import lock_scope
from ..types import (
    CATEGORIES,
    CandidatePage,
    CandidateReceipt,
    MemoryCandidate,
    MemoryEntry,
)
from .evidence import candidate_references, copy_evidence

if TYPE_CHECKING:
    from ..memory import Memory


def _current(memory, target, *fields):
    return (
        select(*fields)
        .select_from(ObservationRow)
        .join(ScopeRow, ObservationRow.scope_id == ScopeRow.scope_id)
        .join(TraceRow, ObservationRow.trace_id == TraceRow.trace_id)
        .where(
            ScopeRow.deployment == memory.config.memory_namespace,
            ScopeRow.namespace == target.namespace,
            ScopeRow.key == target.key,
            TraceRow.scope_id == ScopeRow.scope_id,
            TraceRow.generation == ScopeRow.generation,
            ObservationRow.created_at > utc_now() - timedelta(days=memory.config.memory_retention.candidate_days),
        )
    )


async def page(memory, access: MemoryAccess, *, target: MemoryScope, limit: int, cursor: str | None) -> CandidatePage:
    async with orm.get_session() as session:
        query = _current(memory, target, ObservationRow).where(
            ObservationRow.status.in_(("pending", "needs_confirmation"))
        )
        order = (ObservationRow.created_at, ObservationRow.observation_id)
        rows, next_cursor = await read_page(
            session,
            memory,
            access,
            target,
            query,
            order,
            limit,
            cursor,
            operation="list_candidates",
        )
        ids = [row.observation_id for row in rows]
        evidence = await candidate_references(session, memory, access, target, ids)
        refs, _ = evidence
        items = tuple(
            MemoryCandidate(
                row.observation_id,
                target,
                row.memory_key,
                row.content,
                row.revision,
                row.status,
                tuple(refs[row.observation_id]),
            )
            for row in rows
        )
    await memory._authorize(access, "list_candidates", target)
    if items:
        async with orm.get_session() as session:
            query = _current(
                memory,
                target,
                ObservationRow.observation_id,
                ObservationRow.revision,
                ObservationRow.status,
            )
            current = await session.execute(query.where(ObservationRow.observation_id.in_(ids)))
            expected = {(i.candidate_id, i.revision, i.status) for i in items}
            if set(current) != expected or await candidate_references(session, memory, access, target, ids) != evidence:
                raise RevisionConflictError("candidates or evidence changed during authorization")
    return CandidatePage(items, next_cursor)


@dataclass(frozen=True, slots=True)
class CandidateReview:
    """One explicit decision on an exact observation revision."""

    memory: Memory
    access: MemoryAccess
    candidate_id: str
    expected_revision: int
    request_id: str

    async def _target(self) -> MemoryScope:
        memory = self.memory
        if (
            not self.candidate_id
            or not self.request_id
            or type(self.expected_revision) is not int
            or self.expected_revision < 1
        ):
            raise ValueError("candidate, request ID and positive revision are required")
        memory._require_ready()
        async with orm.get_session() as session:
            found = (
                await session.execute(
                    select(ScopeRow.namespace, ScopeRow.key)
                    .join(ObservationRow, ObservationRow.scope_id == ScopeRow.scope_id)
                    .where(
                        ObservationRow.observation_id == self.candidate_id,
                        ScopeRow.deployment == memory.config.memory_namespace,
                    )
                )
            ).first()
        if found is None:
            raise ValueError("candidate does not exist")
        return MemoryScope(*found)

    async def _lock(self, session, target):
        memory, candidate_id = self.memory, self.candidate_id
        scope = await lock_scope(session, memory.config.memory_namespace, target)
        candidate = await session.scalar(
            select(ObservationRow)
            .join(TraceRow, ObservationRow.trace_id == TraceRow.trace_id)
            .where(
                ObservationRow.observation_id == candidate_id,
                ObservationRow.scope_id == scope.scope_id,
                TraceRow.scope_id == scope.scope_id,
                TraceRow.generation == scope.generation,
            )
            .with_for_update()
        )
        if candidate is None:
            raise RevisionConflictError("candidate is no longer available")
        return scope, candidate

    @overload
    async def decide(self, *, accept: Literal[True]) -> MemoryEntry: ...

    @overload
    async def decide(self, *, accept: Literal[False]) -> CandidateReceipt: ...

    async def decide(self, *, accept: bool) -> MemoryEntry | CandidateReceipt:
        action = "accept_candidate" if accept else "reject_candidate"
        memory, access = self.memory, self.access
        target = await self._target()
        await memory._authorize(access, action, target, write=True)
        request = WriteRequest(
            memory,
            access,
            action,
            self.request_id,
            target=[self.candidate_id],
            body=[self.expected_revision],
        )
        async with orm.get_session() as session, session.begin():
            scope, candidate = await self._lock(session, target)
            previous = await request.lookup(session)
            cutoff = utc_now() - timedelta(days=memory.config.memory_retention.candidate_days)
            if previous is None and (
                db_utc(candidate.created_at) <= cutoff
                or candidate.revision != self.expected_revision
                or candidate.status not in {"pending", "needs_confirmation"}
            ):
                raise RevisionConflictError("candidate revision or status changed")
            result: MemoryEntry | CandidateReceipt
            if accept:
                entry: EntryRow | None
                if previous is None:
                    entry = await self._accept(session, scope, target, candidate)
                    request.save(
                        session,
                        {"entry_id": entry.entry_id, "revision": entry.revision},
                    )
                else:
                    entry = await session.get(EntryRow, previous["entry_id"])
                    if (
                        entry is None
                        or entry.scope_id != scope.scope_id
                        or entry.generation != scope.generation
                        or entry.status != "active"
                        or entry.revision != previous["revision"]
                    ):
                        raise RevisionConflictError("original result is no longer current")
                result = snapshot(entry, target)
            else:
                if previous is None:
                    candidate.revision += 1
                    candidate.status = "dismissed"
                    request.save(session, {"revision": candidate.revision})
                revision = candidate.revision if previous is None else previous["revision"]
                result = CandidateReceipt(self.candidate_id, revision, "dismissed")
        await memory._authorize(access, action, target, write=True)
        if isinstance(result, MemoryEntry):
            await ensure_current(memory, result)
        return result

    async def _accept(self, session, scope, target, candidate) -> EntryRow:
        memory, access = self.memory, self.access
        await candidate_references(session, memory, access, target, [self.candidate_id])
        evidence = (
            await session.scalars(
                select(EvidenceRow).where(
                    EvidenceRow.observation_id == self.candidate_id,
                    EvidenceRow.entry_id.is_(None),
                )
            )
        ).all()
        if not evidence:
            raise RevisionConflictError("candidate evidence is no longer available")
        if candidate.category not in CATEGORIES:
            raise RevisionConflictError("candidate category is invalid")
        changes = EntryChanges(session, memory, access, scope)
        entry = await changes.lock(candidate.memory_key)
        now = utc_now()
        candidate.revision += 1
        candidate.status = "applied"
        entry = await changes.explicit(
            entry,
            key=candidate.memory_key,
            category=candidate.category,
            content=candidate.content,
            now=now,
        )
        session.add_all(copy_evidence(ref, entry, self.request_id) for ref in evidence)
        return entry
