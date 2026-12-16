"""Retrieval providers return opaque IDs; Memory reauthorizes every result."""

from abc import abstractmethod
from dataclasses import dataclass
from typing import Protocol

from ..indexing import IndexPartition
from ..scope import MemoryScope
from ..types import MemoryQuery


@dataclass(frozen=True, slots=True)
class RetrievalMatch:
    entry_id: str
    revision: int
    scope: MemoryScope
    score: float
    reason: str


class RetrievalBackend(Protocol):
    modes: frozenset[str]

    @abstractmethod
    async def search(
        self,
        query: MemoryQuery,
        *,
        scopes: tuple[MemoryScope, ...],
        top_k: int,
        partitions: tuple[IndexPartition, ...] | None = None,
        query_vector: tuple[float, ...] | None = None,
    ) -> tuple[RetrievalMatch, ...]: ...


class EmbeddingProvider(Protocol):
    @abstractmethod
    async def embed(self, texts: tuple[str, ...]) -> tuple[tuple[float, ...], ...]: ...
