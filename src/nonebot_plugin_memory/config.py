from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

SearchMode = Literal["keyword", "fulltext", "semantic", "hybrid"]


class MemoryConfig(BaseModel):
    model_config = ConfigDict(frozen=True)
    memory_extraction_enabled: bool = False
    memory_extraction_interval: int = Field(300, gt=0)
    memory_extraction_threshold: int = Field(10, gt=0)
    memory_extraction_instructions: str | None = None
    memory_review: Literal["auto", "manual"] = "auto"
    memory_turn_retention_days: int | None = Field(None, gt=0)
    memory_context_budget: int = Field(2048, ge=0)
    memory_recall_mode: SearchMode = "keyword"


POLL_SECONDS = 30
MODEL_TIMEOUT_SECONDS = 90
MAX_TURN_CHARS = 48_000
BATCH_SIZE = 32
