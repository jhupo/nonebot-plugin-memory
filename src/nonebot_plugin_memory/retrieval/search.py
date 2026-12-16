"""Search: authorize scopes, fuse channels and validate against the source of truth."""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from sqlalchemy import select, tuple_

from .._utils import db_utc
from ..exceptions import RevisionConflictError
from ..retrieval.channels import pointers, recall
from ..retrieval.visibility import filtered, unshadowed, visible
from ..scope import MemoryAccess, MemoryScope
from ..storage.models import EntryRow, ScopeRow
from ..storage.scopes import scope_revisions
from ..types import MemoryQuery, SearchHit, SearchResult
from .lexical import fold

if TYPE_CHECKING:
    from ..memory import Memory


class Search:
    """Request-local scope priority and query, never shared across callers."""

    def __init__(self, memory: Memory, access: MemoryAccess, query: MemoryQuery):
        config = memory.config
        top_k = query.top_k or min(config.memory_search_top_k, config.memory_search_max_top_k)
        if top_k > config.memory_search_max_top_k:
            raise ValueError("top_k exceeds configured maximum")
        key = query.memory_key
        query = replace(
            query,
            mode=query.mode or config.memory_retrieval_mode,
            top_k=top_k,
            memory_key=config.memory_key_aliases.get(key, key) if key is not None else None,
        )
        requested = query.scopes or access.readable_scopes
        if len(set(requested)) != len(requested):
            raise ValueError("duplicate query scopes")
        self.memory, self.access, self.query = memory, access, query
        self.requested = requested
        self.scopes = tuple(scope for scope in access.readable_scopes if scope in requested)

    async def _rank(self, session, scores, reasons):
        deployment = self.memory.config.memory_namespace
        scopes, query = self.scopes, self.query
        builtin = {"keyword", "fulltext"} - self.memory._backends.keys()
        if not scores:
            return []
        stmt = (
            select(EntryRow, ScopeRow)
            .join(ScopeRow, EntryRow.scope_id == ScopeRow.scope_id)
            .where(
                *visible(deployment, scopes),
                EntryRow.entry_id.in_({key[0] for key in scores}),
            )
        )
        if len(scopes) > 1:
            stmt = stmt.where(unshadowed(deployment, scopes, ranked=True))
        eligible = {}
        for entry, owner in await session.execute(filtered(stmt, query)):
            key = (
                entry.entry_id,
                entry.revision,
                MemoryScope(owner.namespace, owner.key),
            )
            if key in scores:
                eligible[key] = entry
        # A stale external result is just a miss. A local row changing mid-call
        # invalidates the request's database snapshot, even without a scope bump.
        for key in scores.keys() - eligible.keys():
            if any(name in builtin for name, _ in reasons[key]):
                raise RevisionConflictError("search results changed during authorization")
        priority = {scope: i for i, scope in enumerate(scopes)}
        needle = fold(query.text or "")

        def order(item):
            key, entry = item
            return (
                needle != fold(entry.memory_key),
                -scores[key],
                priority[key[2]],
                -db_utc(entry.observed_at).timestamp(),
                key[0],
            )

        return sorted(eligible.items(), key=order)

    async def run(self) -> SearchResult:
        memory, query, scopes = self.memory, self.query, self.scopes
        config = memory.config
        await self.memory._authorize(self.access, "search", *self.requested)
        async with orm.get_session() as session:
            snapshot = await scope_revisions(session, scopes, config.memory_namespace)
            indexes = await pointers(session, memory, scopes)
        used, degraded, marks, scores, reasons = await recall(memory, query, scopes, snapshot, indexes)
        await self.memory._authorize(self.access, "search", *self.requested)
        async with orm.get_session() as session:
            ranked = await self._rank(session, scores, reasons)
        hits, remaining, truncated = [], query.content_budget, None
        for key, entry in ranked[: query.top_k]:
            if remaining <= 0:
                truncated = "content_budget"
                break
            excerpt = entry.content[:remaining]
            remaining -= len(excerpt)
            if len(excerpt) < len(entry.content):
                truncated = "content_budget"
            hits.append(
                SearchHit(
                    entry.entry_id,
                    entry.revision,
                    key[2],
                    entry.topic,
                    excerpt,
                    entry.source,
                    tuple(dict.fromkeys(reason for _, reason in reasons[key])),
                    scores[key],
                )
            )
        await self.memory._authorize(self.access, "search", *self.requested)
        async with orm.get_session() as session:
            if await scope_revisions(session, scopes, config.memory_namespace) != snapshot:
                raise RevisionConflictError("search scopes changed during authorization")
            latest = await pointers(session, memory, scopes)
            for name in set(used) & memory._writers.keys():
                if {v[0] for k, v in latest.items() if k[0] == name} != {
                    v[0] for k, v in indexes.items() if k[0] == name
                }:
                    raise RevisionConflictError("index changed during search")
            if hits:
                values = [(hit.entry_id, hit.revision) for hit in hits]
                current = await session.execute(
                    select(EntryRow.entry_id, EntryRow.revision)
                    .join(ScopeRow, EntryRow.scope_id == ScopeRow.scope_id)
                    .where(
                        *visible(config.memory_namespace, scopes),
                        tuple_(EntryRow.entry_id, EntryRow.revision).in_(values),
                    )
                )
                if set(current) != set(values):
                    raise RevisionConflictError("search results changed during authorization")
        return SearchResult(
            tuple(hits),
            tuple(used),
            tuple(degraded),
            marks,
            bool(degraded or truncated),
            truncated,
        )
