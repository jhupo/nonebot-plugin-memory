"""ORM mappings for optional Skill memory data."""

from __future__ import annotations

from datetime import datetime

from nonebot_plugin_orm import Model
from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from .._utils import utc_now
from ..skills.types import OverrideStatus


class SkillCandidateRow(Model):
    __tablename__ = "memory_skill_candidates"
    __table_args__ = (UniqueConstraint("extraction_id", "ordinal"),)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        default=utc_now,
        nullable=False,
    )
    candidate_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    extraction_id: Mapped[str] = mapped_column(String(36), nullable=False)
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    skill_key: Mapped[str] = mapped_column(String(255), nullable=False)
    rule_key: Mapped[str] = mapped_column(String(255), nullable=False)
    condition: Mapped[str] = mapped_column(Text, nullable=False)
    old_behavior: Mapped[str] = mapped_column(Text, nullable=False)
    new_behavior: Mapped[str] = mapped_column(Text, nullable=False)
    evidence: Mapped[list] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)


class SkillOverrideRow(Model):
    __tablename__ = "memory_skill_overrides"
    override_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    revision: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    skill_key: Mapped[str] = mapped_column(String(255), nullable=False)
    rule_key: Mapped[str] = mapped_column(String(255), nullable=False)
    condition: Mapped[str] = mapped_column(Text, nullable=False)
    old_behavior: Mapped[str] = mapped_column(Text, nullable=False)
    new_behavior: Mapped[str] = mapped_column(Text, nullable=False)
    evidence: Mapped[list] = mapped_column(JSON, nullable=False)
    status: Mapped[OverrideStatus] = mapped_column(String(32), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        default=utc_now,
        nullable=False,
    )
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SkillRuleRow(Model):
    __tablename__ = "memory_skill_rules"
    __table_args__ = (UniqueConstraint("scope_id", "generation", "skill_key", "rule_key"),)
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    scope_id: Mapped[str] = mapped_column(ForeignKey("memory_scopes.scope_id"), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    skill_key: Mapped[str] = mapped_column(String(255), nullable=False)
    rule_key: Mapped[str] = mapped_column(String(255), nullable=False)
    current_override_id: Mapped[str | None] = mapped_column(String(36))
    current_override_revision: Mapped[int | None] = mapped_column(BigInteger)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False)


class SkillProposalRow(Model):
    __tablename__ = "memory_skill_proposals"
    proposal_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    target: Mapped[dict] = mapped_column(JSON, nullable=False)
    skill_key: Mapped[str] = mapped_column(String(255), nullable=False)
    base_artifact_id: Mapped[str] = mapped_column(String(255), nullable=False)
    expected_activation_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    override_refs: Mapped[list] = mapped_column(JSON, nullable=False)
    content_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)


class SkillDeliveryRow(Model):
    __tablename__ = "memory_skill_deliveries"
    proposal_id: Mapped[str] = mapped_column(ForeignKey("memory_skill_proposals.proposal_id"), primary_key=True)
    external_request_id: Mapped[str] = mapped_column(String(255), nullable=False)
    target_id: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    status_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    candidate_digest: Mapped[str | None] = mapped_column(String(255))
    result_refs: Mapped[list] = mapped_column(JSON, nullable=False, default=list)
    failure_reason: Mapped[str | None] = mapped_column(Text)
    checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SkillActivationRow(Model):
    __tablename__ = "memory_skill_activations"
    __table_args__ = (UniqueConstraint("partition_key", "target_id", "skill_key"),)
    partition_key: Mapped[str] = mapped_column(String(64), nullable=False, server_default="")
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    target_id: Mapped[str] = mapped_column(String(255), nullable=False)
    skill_key: Mapped[str] = mapped_column(String(255), nullable=False)
    activation_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    artifact_id: Mapped[str] = mapped_column(String(255), nullable=False)
    artifact_digest: Mapped[str] = mapped_column(String(255), nullable=False)
    override_refs: Mapped[list] = mapped_column(JSON, nullable=False)
