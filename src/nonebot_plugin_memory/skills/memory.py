"""Skill-specific memory extension; base memory APIs remain independent."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import get_args

from ..exceptions import (
    ConfigurationError,
    ExtensionUnavailableError,
)
from ..extensions import MemoryExtension
from ..memory import Memory
from ..monitoring import operation
from ..scope import MemoryAccess, MemoryScope
from ..types import ContextFragment, ContextReference
from .context import SkillContext
from .delivery import Delivery
from .distillation.model import used_skills
from .overrides import Overrides
from .proposals import Proposals
from .rules import Correction
from .types import (
    DeliveryReceipt,
    DeliveryTarget,
    OverrideStatus,
    ProposalValidation,
    SkillActivation,
    SkillDelivery,
    SkillOverride,
    SkillOverridePage,
    SkillProposal,
    SkillProposalStatus,
    SkillRunContext,
)


class SkillMemory(MemoryExtension):
    """Optional domain extension. Only the host decides how to deliver a proposal."""

    name = "skill"

    def __init__(self, memory: Memory) -> None:
        self._memory = memory
        self._delivery: SkillDelivery | None = None
        if not memory.config.memory_skill_enabled:
            raise ConfigurationError("Skill memory is disabled")
        memory.register_extension(self)

    @staticmethod
    def validate_turn_metadata(metadata: Mapping[str, object]) -> None:
        used_skills(metadata)

    def use_delivery(self, delivery: SkillDelivery) -> None:
        """Set the host-owned approval and deployment boundary before startup."""
        config = self._memory.config
        if not config.memory_skill_delivery_enabled:
            raise ConfigurationError("Skill delivery is explicitly disabled")
        if self._memory._frozen:
            raise ConfigurationError("Skill delivery cannot change after startup")
        if self._delivery is not None:
            raise ConfigurationError("Skill delivery is already configured")
        if not all(callable(getattr(delivery, name, None)) for name in ("submit", "get_delivery", "get_activation")):
            raise TypeError("delivery adapter does not implement SkillDelivery")
        self._delivery = delivery

    def _delivery_for(self, access: MemoryAccess, proposal_id: str) -> Delivery:
        if self._delivery is None:
            raise ExtensionUnavailableError("Skill delivery adapter is not configured")
        self._memory._require_ready()
        return Delivery(Proposals(self._memory, access), self._delivery, proposal_id)

    @operation
    async def correct(
        self,
        access: MemoryAccess,
        *,
        target: MemoryScope,
        skill_key: str,
        rule_key: str,
        condition: str,
        old_behavior: str,
        new_behavior: str,
        evidence: tuple[ContextReference, ...],
        request_id: str,
        expected_revision: int | None = None,
        expires_at: datetime | None = None,
    ) -> SkillOverride:
        change = Correction(skill_key, rule_key, condition, old_behavior, new_behavior)
        if not isinstance(request_id, str) or not request_id.strip():
            raise ValueError("request_id is required")
        if not evidence or any(not isinstance(ref, ContextReference) for ref in evidence):
            raise ValueError("skill corrections require evidence references")
        if expires_at is not None and (expires_at.tzinfo is None or expires_at.utcoffset() is None):
            raise ValueError("expires_at must be timezone-aware")
        if expected_revision is not None and (type(expected_revision) is not int or expected_revision < 0):
            raise ValueError("expected_revision must be a nonnegative integer")
        return await Overrides(self._memory, access).save(
            target,
            change,
            evidence=evidence,
            request_id=request_id,
            expected_revision=expected_revision,
            expires_at=expires_at,
        )

    @operation
    async def get_override(
        self,
        access: MemoryAccess,
        *,
        override_id: str,
    ) -> SkillOverride | None:
        return await Overrides(self._memory, access).read(override_id=override_id)

    @operation
    async def list_overrides(
        self,
        access: MemoryAccess,
        *,
        target: MemoryScope,
        skill_key: str | None = None,
        status: str | None = None,
        limit: int = 20,
        cursor: str | None = None,
    ) -> SkillOverridePage:
        if status is not None and status not in get_args(OverrideStatus):
            raise ValueError("invalid skill override status")
        return await Overrides(self._memory, access).page(
            target=target,
            skill_key=skill_key,
            status=status,
            limit=limit,
            cursor=cursor,
        )

    @operation
    async def accept(
        self,
        access: MemoryAccess,
        *,
        override_id: str,
        expected_revision: int,
        request_id: str,
    ) -> SkillOverride:
        return await Overrides(self._memory, access).decide(
            override_id=override_id,
            expected_revision=expected_revision,
            request_id=request_id,
            accept=True,
        )

    @operation
    async def reject(
        self,
        access: MemoryAccess,
        *,
        override_id: str,
        expected_revision: int,
        request_id: str,
    ) -> SkillOverride:
        return await Overrides(self._memory, access).decide(
            override_id=override_id,
            expected_revision=expected_revision,
            request_id=request_id,
            accept=False,
        )

    @operation
    async def contribute(self, access: MemoryAccess, *, run: SkillRunContext) -> tuple[ContextFragment, ...]:
        return await SkillContext(self._memory, access, run).fragments()

    @operation
    async def propose(
        self,
        access: MemoryAccess,
        *,
        target: DeliveryTarget,
        skill_key: str,
        base_artifact_id: str,
        expected_activation_generation: int,
        override_refs: tuple[tuple[str, int], ...],
        request_id: str,
    ) -> SkillProposal:
        return await Proposals(self._memory, access).save(
            target,
            skill_key,
            base_artifact_id,
            expected_activation_generation,
            override_refs,
            request_id,
        )

    @operation
    async def propose_if_ready(
        self, access: MemoryAccess, *, activation: SkillActivation, request_id: str
    ) -> SkillProposal | None:
        """Evaluate a single host-provided target. Never submit or publish the draft."""
        return await Proposals(self._memory, access).when_ready(activation, request_id)

    @operation
    async def validate_proposal(self, access: MemoryAccess, *, proposal_id: str) -> ProposalValidation:
        self._memory._require_ready()
        return await Proposals(self._memory, access).validate(proposal_id)

    @operation
    async def get_proposal(self, access: MemoryAccess, *, proposal_id: str) -> SkillProposalStatus | None:
        self._memory._require_ready()
        return await Proposals(self._memory, access).status(proposal_id)

    @operation
    async def submit(self, access: MemoryAccess, *, proposal_id: str) -> DeliveryReceipt:
        delivery = self._delivery_for(access, proposal_id)
        return await delivery.submit()

    @operation
    async def sync_delivery(self, access: MemoryAccess, *, proposal_id: str) -> SkillProposalStatus:
        delivery = self._delivery_for(access, proposal_id)
        return await delivery.sync()
