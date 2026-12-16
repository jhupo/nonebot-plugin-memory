"""ORM mappings. Imported by the plugin after NoneBot has been initialized."""

from __future__ import annotations

from datetime import datetime

from nonebot_plugin_orm import Model
from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Mapped, mapped_column

from ..types import ErasureState


class ScopeRow(Model):
    __tablename__ = "memory_scopes"
    __table_args__ = (UniqueConstraint("deployment", "namespace", "key"),)
    scope_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    deployment: Mapped[str] = mapped_column(String(255), nullable=False)
    namespace: Mapped[str] = mapped_column(String(255), nullable=False)
    key: Mapped[str] = mapped_column(String(1024), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)


class EntryRow(Model):
    __tablename__ = "memory_entries"
    __table_args__ = (
        UniqueConstraint("scope_id", "generation", "memory_key"),
        Index("ix_memory_entries_scope_status", "scope_id", "generation", "status"),
        Index("ix_memory_lexical_grams", "lexical_grams", postgresql_using="gin"),
        Index("ix_memory_lexical_version", "lexical_version"),
    )
    entry_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    memory_key: Mapped[str | None] = mapped_column(String(512), nullable=True)
    topic: Mapped[str] = mapped_column(String(512), nullable=False)
    category: Mapped[str] = mapped_column(String(64), nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(String(64), nullable=False)
    confidence: Mapped[float] = mapped_column(Float, nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Optional, PostgreSQL-only search projection. Never load it with an entry snapshot.
    lexical_grams: Mapped[list[int] | None] = mapped_column(
        JSON().with_variant(ARRAY(SmallInteger), "postgresql"), deferred=True
    )
    lexical_version: Mapped[str | None] = mapped_column(String(64), deferred=True)
    last_accessed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class JobRow(Model):
    __tablename__ = "memory_jobs"
    __table_args__ = (
        UniqueConstraint("domain", "kind", "dedupe_key"),
        Index("ix_memory_jobs_claim", "state", "priority", "run_at"),
    )
    job_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    deployment: Mapped[str] = mapped_column(String(128), nullable=False, default="default")
    domain: Mapped[str] = mapped_column(String(128), nullable=False)
    kind: Mapped[str] = mapped_column(String(128), nullable=False)
    priority: Mapped[int] = mapped_column(Integer, nullable=False)
    dedupe_key: Mapped[str] = mapped_column(String(255), nullable=False)
    state: Mapped[str] = mapped_column(String(32), nullable=False)
    prompt_version: Mapped[str | None] = mapped_column(String(128))
    policy_version: Mapped[str] = mapped_column(String(128), nullable=False)
    result_schema_version: Mapped[int | None] = mapped_column(Integer)
    result: Mapped[dict | None] = mapped_column(JSON)
    source: Mapped[dict] = mapped_column(JSON, nullable=False)
    lease_owner: Mapped[str | None] = mapped_column(String(255))
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_token: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    run_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    error_kind: Mapped[str | None] = mapped_column(String(128))


class ObservationRow(Model):
    __tablename__ = "memory_observations"
    __table_args__ = (UniqueConstraint("extraction_id", "ordinal"),)
    observation_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    trace_id: Mapped[str] = mapped_column(ForeignKey("memory_traces.trace_id"), nullable=False)
    extraction_id: Mapped[str] = mapped_column(String(36), nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    memory_key: Mapped[str] = mapped_column(String(512), nullable=False)
    category: Mapped[str] = mapped_column(String(64), nullable=False, default="fact")
    content: Mapped[str] = mapped_column(Text, nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)


class EvidenceRow(Model):
    __tablename__ = "memory_evidence"
    evidence_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    entry_id: Mapped[str | None] = mapped_column(ForeignKey("memory_entries.entry_id"))
    entry_revision: Mapped[int | None] = mapped_column(BigInteger)
    observation_id: Mapped[str | None] = mapped_column(ForeignKey("memory_observations.observation_id"))
    turn_id: Mapped[str | None] = mapped_column(ForeignKey("memory_turns.turn_id"))
    segment_index: Mapped[int | None] = mapped_column(Integer)
    start: Mapped[int | None] = mapped_column(Integer)
    end: Mapped[int | None] = mapped_column(Integer)
    request_id: Mapped[str | None] = mapped_column(String(255))


class IdempotencyRow(Model):
    __tablename__ = "memory_idempotency"
    __table_args__ = (UniqueConstraint("namespace", "principal_id", "operation", "target_digest", "request_id"),)
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    request_id: Mapped[str] = mapped_column(String(255), nullable=False)
    namespace: Mapped[str] = mapped_column(String(128), nullable=False)
    principal_id: Mapped[str] = mapped_column(String(255), nullable=False)
    operation: Mapped[str] = mapped_column(String(128), nullable=False)
    target_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    request_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    result: Mapped[dict] = mapped_column(JSON, nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class ErasureRow(Model):
    __tablename__ = "memory_erasures"
    erasure_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    target_id: Mapped[str] = mapped_column(String(255), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    state: Mapped[ErasureState] = mapped_column(String(32), nullable=False)
    cutoff: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    key_digest: Mapped[str | None] = mapped_column(String(64))
    backend_receipts: Mapped[dict] = mapped_column(JSON, nullable=False)


class SummaryRow(Model):
    __tablename__ = "memory_summaries"
    __table_args__ = (UniqueConstraint("scope_id", "generation"),)
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    access_digest: Mapped[str | None] = mapped_column(String(64))
    entry_refs: Mapped[list] = mapped_column(JSON, nullable=False)
    valid_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class EventRow(Model):
    __tablename__ = "memory_events"
    event_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source: Mapped[str] = mapped_column(String(128), nullable=False)
    kind: Mapped[str] = mapped_column(String(128), nullable=False)
    schema_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    object_type: Mapped[str] = mapped_column(String(128), nullable=False)
    object_id: Mapped[str] = mapped_column(String(255), nullable=False)
    correlation_id: Mapped[str] = mapped_column(String(255), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class IndexStateRow(Model):
    __tablename__ = "memory_index_state"
    __table_args__ = (UniqueConstraint("scope_id", "backend", "generation"),)
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    backend: Mapped[str] = mapped_column(String(128), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    model_id: Mapped[str | None] = mapped_column(String(255))
    applied_revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)


# Importing this module registers all built-in ORM mappings with NoneBot ORM.
from .skill_models import (  # noqa: E402,F401
    SkillActivationRow,
    SkillCandidateRow,
    SkillDeliveryRow,
    SkillOverrideRow,
    SkillProposalRow,
    SkillRuleRow,
)
from .trace_models import StreamRow, TraceRow, TurnRow  # noqa: E402,F401
