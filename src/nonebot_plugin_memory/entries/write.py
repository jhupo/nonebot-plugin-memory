"""Explicit writes and shared candidate promotion."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from sqlalchemy import delete, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from .._utils import as_utc, new_id, utc_now
from ..exceptions import RevisionConflictError
from ..scope import MemoryAccess, MemoryScope
from ..storage.events import add_event
from ..storage.idempotency import WriteRequest
from ..storage.models import EntryRow, EvidenceRow, ScopeRow, SummaryRow
from ..storage.scopes import lock_scope
from ..tasks.expiry import schedule
from ..types import MemoryEntry
from . import ensure_current, snapshot

if TYPE_CHECKING:
    from ..memory import Memory


@dataclass(slots=True)
class EntryChanges:
    """All writers share the same locked scope, revision, expiry and event boundary."""

    session: AsyncSession
    memory: Memory
    access: MemoryAccess
    scope: ScopeRow

    async def lock_many(self, keys) -> dict[str, EntryRow]:
        if not keys:
            return {}
        rows = await self.session.scalars(
            select(EntryRow)
            .where(
                EntryRow.scope_id == self.scope.scope_id,
                EntryRow.generation == self.scope.generation,
                EntryRow.memory_key.in_(keys),
            )
            .order_by(EntryRow.memory_key)
            .with_for_update()
        )
        return {row.memory_key: row for row in rows if row.memory_key is not None}

    async def lock(self, key: str) -> EntryRow | None:
        return (await self.lock_many((key,))).get(key)

    def create(self, key: str, source: str, observed: datetime, confidence: float) -> EntryRow:
        entry = EntryRow(
            entry_id=new_id(),
            scope_id=self.scope.scope_id,
            generation=self.scope.generation,
            memory_key=key,
            topic=key,
            revision=0,
            status="active",
            source=source,
            observed_at=observed,
            confidence=confidence,
        )
        self.session.add(entry)
        return entry

    async def explicit(self, entry, *, key, category, content, now, expiry=None):
        """Manual writes and human-confirmed candidates share one revision boundary."""
        if entry is None:
            entry = self.create(key, "explicit", now, 1.0)
        else:
            entry.source, entry.status = "explicit", "active"
            entry.confidence, entry.observed_at = 1.0, now
        entry.revision += 1
        entry.category, entry.content = category, content
        entry.expires_at = self.memory.config.memory_retention.evaluate(now, expiry)
        await self.publish([(entry, now)])
        return entry

    async def publish(self, changes: list[tuple[EntryRow, datetime]]) -> None:
        """One flush and summary invalidation per scope; one ordered event per revision."""
        if not changes:
            return
        memory, session, access, scope = (
            self.memory,
            self.session,
            self.access,
            self.scope,
        )
        first = scope.revision + 1
        scope.revision += len(changes)
        await session.flush()
        if memory.config.memory_lexical_index != "scan":
            from ..retrieval.projection import project

            await project(session, [entry for entry, _ in changes])
        await session.execute(
            delete(SummaryRow).where(
                SummaryRow.scope_id == scope.scope_id,
                SummaryRow.generation == scope.generation,
            )
        )
        for revision, (entry, now) in enumerate(changes, first):
            schedule(session, memory, access, entry)
            add_event(
                session,
                memory,
                access,
                scope,
                "entry.changed",
                entry.entry_id,
                revision=revision,
                occurred_at=now,
            )


async def persist(
    memory,
    access: MemoryAccess,
    *,
    target: MemoryScope,
    memory_key: str,
    content: str,
    category: str,
    request_id: str,
    expected_revision: int | None,
    expires_at: datetime | None,
) -> MemoryEntry:
    expiry = as_utc(expires_at)
    if expiry is not None and expiry <= utc_now():
        raise ValueError("expiry must be in the future")
    if expected_revision is not None and (type(expected_revision) is not int or expected_revision < 0):
        raise ValueError("expected revision must be nonnegative")
    request = WriteRequest(
        memory,
        access,
        "remember",
        request_id,
        target=[target.namespace, target.key, memory_key],
        body=[
            content,
            category,
            expected_revision,
            expiry.isoformat() if expiry else None,
        ],
    )
    for attempt in range(2):
        await memory._authorize(access, "remember", target, write=True)
        try:
            async with orm.get_session() as session, session.begin():
                scope = await lock_scope(session, memory.config.memory_namespace, target, create=True)

                previous = await request.lookup(session)
                changes = EntryChanges(session, memory, access, scope)
                entry = await changes.lock(memory_key)
                if previous is not None:
                    if (
                        entry is None
                        or entry.status != "active"
                        or entry.entry_id != previous["entry_id"]
                        or entry.revision != previous["revision"]
                    ):
                        raise RevisionConflictError("original result is no longer current")
                else:
                    current_revision = entry.revision if entry is not None else 0
                    if expected_revision is not None and expected_revision != current_revision:
                        raise RevisionConflictError("entry revision changed")
                    now = utc_now()
                    entry = await changes.explicit(
                        entry,
                        key=memory_key,
                        category=category,
                        content=content,
                        now=now,
                        expiry=expiry,
                    )
                    session.add(
                        EvidenceRow(
                            evidence_id=new_id(),
                            entry_id=entry.entry_id,
                            entry_revision=entry.revision,
                            request_id=request_id,
                        )
                    )
                    request.save(
                        session,
                        {"entry_id": entry.entry_id, "revision": entry.revision},
                    )
                result = snapshot(entry, target)
            break
        except IntegrityError:
            if attempt:
                raise
    # Recheck authority before exposing even an idempotent result.
    await memory._authorize(access, "remember", target, write=True)
    await ensure_current(memory, result)
    return result
