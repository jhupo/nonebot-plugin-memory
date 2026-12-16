"""Skill memory extension types and entry point."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from ..exceptions import ExtensionUnavailableError

if TYPE_CHECKING:
    from .memory import SkillMemory
from .types import (
    DeliveryReceipt,
    DeliveryRequest,
    DeliveryStatus,
    DeliveryTarget,
    ProposalValidation,
    SkillActivation,
    SkillDelivery,
    SkillOverride,
    SkillOverridePage,
    SkillProposal,
    SkillProposalStatus,
    SkillRunContext,
)


def __getattr__(name: str):
    if name == "SkillMemory":
        from .memory import SkillMemory

        return SkillMemory
    raise AttributeError(name)


__all__ = (
    "get_skill_memory",
    "DeliveryReceipt",
    "DeliveryRequest",
    "DeliveryStatus",
    "DeliveryTarget",
    "ProposalValidation",
    "SkillActivation",
    "SkillDelivery",
    "SkillMemory",
    "SkillOverride",
    "SkillOverridePage",
    "SkillProposal",
    "SkillProposalStatus",
    "SkillRunContext",
)


def get_skill_memory() -> SkillMemory:
    """Retrieve the single Skill extension registered on the plugin instance."""
    from .. import get_memory

    skill = get_memory()._extensions.instances.get("skill")
    if skill is None:
        raise ExtensionUnavailableError("Skill extension is disabled; set memory_skill_enabled=True")
    return cast("SkillMemory", skill)
