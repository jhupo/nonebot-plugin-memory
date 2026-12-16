"""Normalized turns supplied by the host."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Literal

TurnRole = Literal["user", "assistant", "tool"]


def _freeze(value: object) -> object:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_freeze(item) for item in value)
    return value


@dataclass(frozen=True, slots=True)
class TurnSegment:
    kind: str
    text: str | None
    reference_id: str | None = None
    tool_call_id: str | None = None
    allowed_domains: frozenset[str] = frozenset()
    outcome: Literal["success", "partial", "failed", "unknown", "not_applicable"] | None = None

    def __post_init__(self) -> None:
        if self.outcome not in {
            None,
            "success",
            "partial",
            "failed",
            "unknown",
            "not_applicable",
        }:
            raise ValueError("invalid terminal outcome")
        object.__setattr__(self, "allowed_domains", frozenset(self.allowed_domains))


@dataclass(frozen=True, slots=True)
class Turn:
    turn_id: str
    source_event_id: str
    role: TurnRole
    actor_id: str
    audience: tuple[str, ...]
    observed_at: datetime
    segments: tuple[TurnSegment, ...]
    run_id: str | None = None
    metadata: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "audience", tuple(self.audience))
        object.__setattr__(self, "segments", tuple(self.segments))
        object.__setattr__(self, "metadata", _freeze(self.metadata))


@dataclass(frozen=True, slots=True)
class TurnReceipt:
    turn_id: str
    trace_id: str
    sequence: int
    duplicate: bool


@dataclass(frozen=True, slots=True)
class TraceReceipt:
    trace_id: str
    revision: int
    status: Literal["sealed"]
    job_ids: tuple[str, ...]
