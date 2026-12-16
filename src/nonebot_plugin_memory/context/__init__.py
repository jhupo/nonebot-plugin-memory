"""Context operations for the Memory object."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm

from ..exceptions import (
    RevisionConflictError,
)
from ..monitoring import operation
from ..scope import MemoryAccess, MemoryScope
from ..storage.scopes import scope_revisions
from ..types import (
    ContextBudget,
    MemoryContext,
    MemorySummary,
)
from .composition import Composition
from .contributions import contributions
from .references import validate_references
from .summary import SummarySource

if TYPE_CHECKING:
    from ..memory import Memory


class Context:
    """Compose request-local snapshots and maintain summaries for one Memory."""

    def __init__(self, memory: Memory) -> None:
        self._memory = memory

    @operation
    async def summarize(self, access: MemoryAccess, scope: MemoryScope, *, request_id: str) -> MemorySummary:
        """Generate or reuse the summary for this scope, audience and policy."""
        if not isinstance(request_id, str) or not request_id.strip():
            raise ValueError("request_id is required")
        await self._memory._authorize(access, "context.summarize", scope)
        source, cached = await SummarySource.load(self._memory, access, scope)
        if cached is None:
            content, references = await source.compose(self._memory._model, request_id)
        else:
            content = cached.content
            references = tuple((ref.object_id, ref.revision) for ref in cached.references)
        await self._memory._authorize(access, "context.summarize", scope)
        return await source.commit(content, references)

    @operation
    async def compose(
        self,
        access: MemoryAccess,
        *,
        budget: ContextBudget,
        extension_inputs: Mapping[str, object] | None = None,
    ) -> MemoryContext:
        """Build a bounded, authorized snapshot for the host to render."""
        memory = self._memory
        if not callable(budget.count_tokens) or any(
            type(v) is not int or v < 0
            for v in (
                budget.total_tokens,
                budget.summary_tokens,
                *budget.extension_tokens.values(),
            )
        ):
            raise ValueError("invalid context budget")
        extension_inputs = dict(extension_inputs or {})
        if any(not isinstance(name, str) or not name for name in extension_inputs):
            raise ValueError("extension names must be nonempty strings")
        await self._memory._authorize(access, "context.compose", *access.readable_scopes)
        total_limit = min(budget.total_tokens, memory.config.memory_context_tokens)
        basic_limit = min(total_limit, budget.summary_tokens, memory.config.memory_summary_tokens)
        async with orm.get_session() as session:
            scope_snapshot = await scope_revisions(session, access.readable_scopes, memory.config.memory_namespace)
            composition = Composition(budget, basic_limit)
            await composition.load(session, memory, access)
        items, degraded_extensions = await contributions(memory, access, extension_inputs)
        composition.merge(memory, total_limit, items)
        await self._memory._authorize(access, "context.compose", *access.readable_scopes)
        async with orm.get_session() as session:
            if await scope_revisions(session, access.readable_scopes, memory.config.memory_namespace) != scope_snapshot:
                raise RevisionConflictError("context scopes changed during authorization")
            await validate_references(
                memory,
                session,
                composition.fragments,
                access=access,
                contributors={id(f): name for name, f in items},
            )
        return MemoryContext(
            tuple(composition.fragments),
            composition.used,
            tuple(composition.omissions),
            tuple(degraded_extensions),
        )
