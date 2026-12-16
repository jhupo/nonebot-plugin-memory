"""Host index boundary. Partitions are immutable identities, not scope generations."""

from abc import abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from ..scope import MemoryScope


@dataclass(frozen=True, slots=True)
class IndexPartition:
    scope_id: str
    scope: MemoryScope
    generation: int
    model_id: str


@dataclass(frozen=True, slots=True)
class IndexDocument:
    entry_id: str
    revision: int
    scope_generation: int
    memory_key: str
    title: str
    category: str
    content: str
    observed_at: datetime
    expires_at: datetime | None

    def document_id(self, partition: IndexPartition, segment: int = 0) -> str:
        return f"{partition.scope_id}:{partition.generation}:{self.entry_id}:{self.revision}:{segment}"


class IndexWriter(Protocol):
    """Writes must be idempotent and fenced by scope revision, including deletes."""

    model_id: str

    @abstractmethod
    async def write(
        self,
        partition: IndexPartition,
        *,
        revision: int,
        documents: tuple[IndexDocument, ...],
    ) -> None:
        """Replace all segments per entry unless a newer write or purge won."""
        ...

    @abstractmethod
    async def erase(self, scope_id: str, *, revision: int, entry_ids: tuple[str, ...] | None) -> None:
        """Fence and purge across *all* partitions. None means the entire scope."""
        ...

    @abstractmethod
    async def verify(self, partition: IndexPartition, *, revision: int) -> bool:
        """Confirm the staged partition and its deletion fences are searchable."""
        ...

    @abstractmethod
    async def retire(self, partition: IndexPartition) -> None:
        """Stop accepting writes, drain in-flight readers, and remove this partition."""
        ...
