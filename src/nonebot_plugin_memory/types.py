from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class MemoryEntry:
    id: str
    content: str
    key: str | None
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class Candidate:
    id: str
    content: str
    target_id: str | None


def require_text(value: str) -> str:
    if not value.strip():
        raise ValueError("Expected non-empty text")
    return value
