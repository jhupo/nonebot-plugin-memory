"""Public snapshots shared by the memory interfaces."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Literal

from .scope import MemoryScope

CATEGORIES = frozenset({"preference", "fact", "experience", "constraint", "procedure"})


@dataclass(frozen=True, slots=True)
class MemoryEntry:
    entry_id: str
    scope: MemoryScope
    generation: int
    memory_key: str
    category: str
    content: str
    revision: int
    observed_at: datetime
    expires_at: datetime | None
    source: str


@dataclass(frozen=True, slots=True)
class MemoryQuery:
    text: str | None = None
    memory_key: str | None = None
    categories: tuple[str, ...] = ()
    scopes: tuple[MemoryScope, ...] = ()
    observed_after: datetime | None = None
    observed_before: datetime | None = None
    mode: Literal["keyword", "fulltext", "semantic", "hybrid"] | None = None
    top_k: int | None = None
    content_budget: int = 4096

    def __post_init__(self) -> None:
        object.__setattr__(self, "categories", tuple(self.categories))
        object.__setattr__(self, "scopes", tuple(self.scopes))
        if self.mode is not None and self.mode not in {
            "keyword",
            "fulltext",
            "semantic",
            "hybrid",
        }:
            raise ValueError("invalid retrieval mode")
        if (
            (self.top_k is not None and (type(self.top_k) is not int or self.top_k <= 0))
            or type(self.content_budget) is not int
            or self.content_budget < 0
        ):
            raise ValueError("invalid query budget")
        for value in (self.observed_after, self.observed_before):
            if value is not None and (value.tzinfo is None or value.utcoffset() is None):
                raise ValueError("query datetimes must be timezone-aware")
        if self.observed_after and self.observed_before and self.observed_after > self.observed_before:
            raise ValueError("invalid query time range")
        if any(not isinstance(category, str) or not category for category in self.categories):
            raise ValueError("categories must be nonempty strings")


@dataclass(frozen=True, slots=True)
class SearchHit:
    entry_id: str
    revision: int
    scope: MemoryScope
    title: str
    excerpt: str
    source: str
    match_reasons: tuple[str, ...]
    score: float


@dataclass(frozen=True, slots=True)
class SearchResult:
    hits: tuple[SearchHit, ...]
    used_backends: tuple[str, ...]
    degraded_backends: tuple[str, ...]
    index_watermarks: Mapping[str, int]
    is_partial: bool
    truncation_reason: str | None

    def __post_init__(self) -> None:
        object.__setattr__(self, "hits", tuple(self.hits))
        object.__setattr__(self, "used_backends", tuple(self.used_backends))
        object.__setattr__(self, "degraded_backends", tuple(self.degraded_backends))
        object.__setattr__(self, "index_watermarks", MappingProxyType(dict(self.index_watermarks)))


@dataclass(frozen=True, slots=True)
class ContextReference:
    domain: str
    object_id: str
    scope: MemoryScope
    generation: int
    revision: int


@dataclass(frozen=True, slots=True)
class ContextFragment:
    fragment_id: str
    content: str
    source: str
    references: tuple[ContextReference, ...]
    precedence: Literal["normal", "override"] = "normal"
    anchor: str | None = None
    supersedes: tuple[str, ...] = ()
    applicability: str | None = None
    required: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "references", tuple(self.references))
        object.__setattr__(self, "supersedes", tuple(self.supersedes))


@dataclass(frozen=True, slots=True)
class ContextOmission:
    fragment_id: str
    reason: str


@dataclass(frozen=True, slots=True)
class MemorySummary:
    scope: MemoryScope
    generation: int
    source_revision: int
    content: str
    references: tuple[ContextReference, ...]
    valid_until: datetime | None

    def __post_init__(self) -> None:
        object.__setattr__(self, "references", tuple(self.references))
        if self.generation < 0 or self.source_revision < 0 or not self.content:
            raise ValueError("invalid memory summary")
        if self.valid_until is not None and (self.valid_until.tzinfo is None or self.valid_until.utcoffset() is None):
            raise ValueError("summary expiry must be timezone-aware")


@dataclass(frozen=True, slots=True)
class MemoryContext:
    fragments: tuple[ContextFragment, ...]
    tokens_used: int
    omissions: tuple[ContextOmission, ...]
    degraded_extensions: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "fragments", tuple(self.fragments))
        object.__setattr__(self, "omissions", tuple(self.omissions))
        object.__setattr__(self, "degraded_extensions", tuple(self.degraded_extensions))


@dataclass(frozen=True, slots=True)
class ContextBudget:
    total_tokens: int
    summary_tokens: int
    extension_tokens: Mapping[str, int]
    count_tokens: Callable[[str], int]

    def __post_init__(self) -> None:
        object.__setattr__(self, "extension_tokens", MappingProxyType(dict(self.extension_tokens)))


@dataclass(frozen=True, slots=True)
class ErasureReceipt:
    erasure_id: str
    inaccessible: bool
    job_ids: tuple[str, ...]


ErasureState = Literal["pending", "running", "partial", "completed", "failed"]


@dataclass(frozen=True, slots=True)
class ErasureStatus:
    erasure_id: str
    state: ErasureState
    pending_backends: tuple[str, ...]
    failed_backends: tuple[str, ...]
    backup_until: datetime | None = None


@dataclass(frozen=True, slots=True)
class MemoryCandidate:
    candidate_id: str
    scope: MemoryScope
    memory_key: str
    content: str
    revision: int
    status: Literal["pending", "needs_confirmation", "applied", "dismissed"]
    references: tuple[ContextReference, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "references", tuple(self.references))


@dataclass(frozen=True, slots=True)
class CandidatePage:
    items: tuple[MemoryCandidate, ...]
    next_cursor: str | None

    def __post_init__(self) -> None:
        object.__setattr__(self, "items", tuple(self.items))


@dataclass(frozen=True, slots=True)
class CandidateReceipt:
    candidate_id: str
    revision: int
    status: Literal["dismissed"]
