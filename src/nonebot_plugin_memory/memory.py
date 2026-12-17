"""Host-facing long-term memory operations."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import nonebot_plugin_orm as orm
from nonebot import logger
from sqlalchemy.exc import SQLAlchemyError

from . import extraction, search
from .config import MemoryConfig, SearchMode
from .context import render
from .exceptions import MemoryNotReadyError
from .model import EmbeddingModel, LanguageModel
from .storage import conversations, entries
from .storage.models import Item
from .types import Candidate, MemoryEntry


class Memory:
    """Long-term memory for host-defined scopes, independent of any agent SDK."""

    def __init__(self, config: MemoryConfig):
        self.config = config
        self._model: LanguageModel | None = None
        self._embeddings: EmbeddingModel | None = None
        self._count: Callable[[str], int] = lambda s: len(s.encode())

    def use_model(self, model: LanguageModel) -> None:
        self._model = model

    def use_embeddings(self, model: EmbeddingModel) -> None:
        entries.required(model.model_id)
        self._embeddings = model

    def use_token_counter(self, count: Callable[[str], int]) -> None:
        self._count = count

    def _start(self, group):
        if self.config.memory_recall_mode in ("semantic", "hybrid") and self._embeddings is None:
            raise MemoryNotReadyError("Configure embeddings for vector recall")
        if self.config.memory_extraction_enabled:
            if self._model is None or not self.config.memory_turn_retention_days:
                raise MemoryNotReadyError("Automatic extraction requires a model and turn retention")
            group.start_soon(extraction.run, self.config, self._model)
        if self.config.memory_turn_retention_days or self._embeddings:
            group.start_soon(self._maintain)

    async def _maintain(self):
        while True:
            try:
                await conversations.cleanup()
            except SQLAlchemyError as error:
                logger.warning("Memory cleanup failed: {}", type(error).__name__)
            if self._embeddings:
                try:
                    await search.refresh(self._embeddings)
                except Exception as error:
                    logger.warning("Memory indexing failed: {}", type(error).__name__)
            await asyncio.sleep(30)

    async def remember(self, scope: str, content: str, *, key: str | None = None) -> MemoryEntry:
        async with entries.write(scope) as (db, space):
            return await entries.save(db, space, content, key=key)

    async def get(self, scope: str, entry_id: str) -> MemoryEntry | None:
        async with orm.get_session() as db:
            row = await entries.find(db, scope, entry_id)
            return row.entry() if row else None

    async def update(self, scope: str, entry_id: str, *, content: str) -> MemoryEntry:
        async with entries.write(scope) as (db, space):
            row = await entries.find(db, scope, entry_id)
            if not row:
                raise LookupError("Unknown memory")
            return await entries.save(db, space, content, item=row)

    async def forget(self, scope: str, entry_id: str) -> bool:
        return await entries.forget(scope, entry_id)

    async def clear(self, scope: str) -> None:
        await entries.clear(scope)

    async def search(
        self, scope: str, query: str, *, mode: SearchMode = "keyword", limit: int = 10
    ) -> list[MemoryEntry]:
        return await search.search(scope, query, mode, limit, self._embeddings)

    async def recall(self, scope: str, query: str, *, budget: int | None = None) -> str:
        if budget is None:
            budget = self.config.memory_context_budget
        if budget < 0:
            raise ValueError("Negative budget")
        if not budget:
            return ""
        hits = await self.search(scope, query, mode=self.config.memory_recall_mode)
        return render(hits, budget, self._count)

    async def record(
        self,
        conversation_id: str,
        *,
        user: str,
        assistant: str,
        scope: str | None = None,
        instructions: str | None = None,
        turn_id: str | None = None,
    ) -> None:
        await conversations.record(
            conversation_id if scope is None else scope,
            conversation_id,
            user,
            assistant,
            instructions,
            turn_id,
            self.config.memory_turn_retention_days,
        )

    async def extract(self, conversation_id: str, *, scope: str | None = None, instructions: str | None = None) -> None:
        if self._model is None:
            raise MemoryNotReadyError("Extraction requires a language model")
        await extraction.process(
            self.config,
            self._model,
            conversation_id if scope is None else scope,
            conversation_id,
            instructions,
            manual=True,
        )

    async def candidates(self, scope: str) -> list[Candidate]:
        return await extraction.candidates(scope)

    async def accept(self, scope: str, candidate_id: str) -> MemoryEntry:
        return await extraction.review(scope, candidate_id, True)

    async def reject(self, scope: str, candidate_id: str) -> None:
        await extraction.review(scope, candidate_id, False)

    async def list(self, scope: str, *, limit: int = 20) -> list[MemoryEntry]:
        if limit < 1:
            raise ValueError("Expected positive limit")
        async with orm.get_session() as db:
            rows = await db.scalars(entries.visible(scope).order_by(Item.updated_at.desc(), Item.id).limit(limit))
            return [row.entry() for row in rows]
