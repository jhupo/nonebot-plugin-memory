"""Plugin configuration read from the NoneBot configuration snapshot."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr, model_validator


class WorkerConfig(BaseModel):
    model_config = ConfigDict(frozen=True)
    poll_seconds: float = Field(default=1, gt=0)
    lease_seconds: int = Field(default=60, ge=3)
    renew_seconds: float = Field(default=15, gt=0)
    max_attempts: int = Field(default=5, gt=0)
    retry_seconds: float = Field(default=60, gt=0)
    shutdown_seconds: float = Field(default=5, ge=0)
    model_timeout_seconds: float = Field(default=90, gt=0)
    erasure_slots: int = Field(default=1, ge=1)
    general_slots: int = Field(default=1, ge=1)
    fast_slots: int = Field(default=1, ge=1)

    @model_validator(mode="after")
    def validate_renewal(self):
        if self.renew_seconds >= self.lease_seconds:
            raise ValueError("renew_seconds must be shorter than lease_seconds")
        return self


class BackendConfig(BaseModel):
    model_config = ConfigDict(frozen=True, allow_inf_nan=False)
    enabled: bool = True
    required: bool = False
    weight: float = Field(default=1, gt=0)
    timeout_seconds: float = Field(default=5, gt=0)
    candidates: int = Field(default=50, gt=0, le=1000)
    dimensions: int | None = Field(default=None, gt=0)
    model_id: str | None = None
    analyzer: str | None = None


class ExtensionConfig(BaseModel):
    model_config = ConfigDict(frozen=True, allow_inf_nan=False)
    required: bool = False
    priority: int = 0
    timeout_seconds: float = Field(default=5, gt=0)
    max_tokens: int | None = Field(default=None, ge=0)
    parameters: dict[str, object] = Field(default_factory=dict)


class ReviewPolicy(BaseModel):
    """Review of learned changes only. This never grants permission to publish."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    memory: Literal["auto", "manual"] = "auto"
    skill: Literal["auto", "manual"] = "auto"


class RetentionPolicy(BaseModel):
    """Upper bounds in days. Missing trace consent never implies permission."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    trace_days: int | None = Field(default=None, gt=0)
    candidate_days: int = Field(default=30, gt=0)
    entry_days: int | None = Field(default=None, gt=0)
    event_days: int = Field(default=30, gt=0)
    idempotency_days: int = Field(default=30, gt=0)
    backup_days: int | None = Field(default=None, gt=0)

    def evaluate(self, observed_at, expires_at=None):
        from datetime import timedelta

        if self.entry_days is None:
            return expires_at
        deadline = observed_at + timedelta(days=self.entry_days)
        return min(deadline, expires_at) if expires_at else deadline


class MemoryConfig(BaseModel):
    model_config = ConfigDict(frozen=True)
    memory_namespace: str = Field(default="default", min_length=1, max_length=128)
    memory_worker: WorkerConfig = Field(default_factory=WorkerConfig)
    memory_digest_key: SecretStr | None = None
    memory_extraction_max_chars: int = Field(default=48000, gt=0)
    memory_observation_window: int = Field(default=256, gt=0)
    memory_extraction_enabled: bool = False
    memory_restore_required: bool = False
    memory_skill_enabled: bool = False
    memory_skill_delivery_enabled: bool = False
    memory_skill_proposal_threshold: int | None = Field(default=None, gt=0)
    memory_review: ReviewPolicy = Field(default_factory=ReviewPolicy)
    memory_retention: RetentionPolicy = Field(default_factory=RetentionPolicy)
    memory_idle_timeout_minutes: int = Field(default=20, gt=0)
    memory_search_max_top_k: int = Field(default=50, gt=0)
    memory_context_tokens: int = Field(default=1500, ge=0)
    memory_summary_tokens: int = Field(default=500, ge=0)

    memory_extensions: dict[str, ExtensionConfig] = Field(default_factory=dict)
    memory_key_aliases: dict[str, str] = Field(default_factory=dict)
    memory_retrieval_backends: dict[Literal["keyword", "fulltext", "semantic"], BackendConfig] = Field(
        default_factory=dict
    )
    memory_lexical_index: Literal["scan", "shadow", "indexed"] = "scan"
    memory_rrf_k: int = Field(default=60, gt=0)
    memory_retrieval_mode: Literal["keyword", "fulltext", "semantic", "hybrid"] = "hybrid"
    memory_search_top_k: int = Field(default=10, gt=0)

    @model_validator(mode="after")
    def validate_retrieval(self):
        if any(
            not key.strip() or not value.strip() or value in self.memory_key_aliases
            for key, value in self.memory_key_aliases.items()
        ):
            raise ValueError("memory_key_aliases must map directly to nonempty canonical keys")
        for name, options in self.memory_retrieval_backends.items():
            if not options.enabled and (name == "keyword" or options.required):
                raise ValueError(f"required channel {name} cannot be disabled")
        return self
