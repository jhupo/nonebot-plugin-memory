"""Read current entries without exposing stale or shadowed revisions."""

from __future__ import annotations

import nonebot_plugin_orm as orm
from sqlalchemy import select

from ..exceptions import RevisionConflictError
from ..retrieval.visibility import unshadowed, visible
from ..scope import MemoryAccess, MemoryScope
from ..storage.models import EntryRow, ScopeRow
from ..types import MemoryEntry


def snapshot(entry: EntryRow, scope: MemoryScope) -> MemoryEntry:
    if entry.memory_key is None:
        raise RevisionConflictError("entry no longer has a memory key")
    return MemoryEntry(
        entry.entry_id,
        scope,
        entry.generation,
        entry.memory_key,
        entry.category,
        entry.content,
        entry.revision,
        entry.observed_at,
        entry.expires_at,
        entry.source,
    )


async def entry_scope(deployment: str, entry_id: str) -> MemoryScope | None:
    """Discover only the stored scope before requesting authority over the content."""
    async with orm.get_session() as session:
        row = (
            await session.execute(
                select(ScopeRow.namespace, ScopeRow.key)
                .join(EntryRow, EntryRow.scope_id == ScopeRow.scope_id)
                .where(EntryRow.entry_id == entry_id, ScopeRow.deployment == deployment)
            )
        ).first()
    return MemoryScope(*row) if row else None


def _current(deployment, scope, entry_id, earlier):
    stmt = (
        select(EntryRow)
        .join(ScopeRow, EntryRow.scope_id == ScopeRow.scope_id)
        .where(EntryRow.entry_id == entry_id, *visible(deployment, (scope,)))
    )
    return stmt.where(unshadowed(deployment, earlier)) if earlier else stmt


async def ensure_current(memory, result: MemoryEntry, *, earlier: tuple[MemoryScope, ...] = ()) -> None:
    """Recheck the exact scope, generation, revision and visibility after host I/O."""
    stmt = _current(memory.config.memory_namespace, result.scope, result.entry_id, earlier)
    async with orm.get_session() as session:
        current = await session.scalar(
            stmt.with_only_columns(EntryRow.entry_id).where(
                EntryRow.generation == result.generation,
                EntryRow.revision == result.revision,
            )
        )
    if current is None:
        raise RevisionConflictError("entry changed during authorization")


async def read(memory, access: MemoryAccess, scope: MemoryScope, *, entry_id: str) -> MemoryEntry | None:
    deployment = memory.config.memory_namespace
    earlier = access.readable_scopes[: access.readable_scopes.index(scope)]
    async with orm.get_session() as session:
        entry = await session.scalar(_current(deployment, scope, entry_id, earlier))
        if entry is None:
            return None
        result = snapshot(entry, scope)
    await memory._authorize(access, "get_entry", scope)
    await ensure_current(memory, result, earlier=earlier)
    return result
