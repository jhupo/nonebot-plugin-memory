"""Public values for Skill corrections and host delivery."""

from __future__ import annotations

from abc import abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol

from ..scope import MemoryScope
from ..types import ContextReference


@dataclass(frozen=True, slots=True)
class DeliveryTarget:
    target_id: str
    namespace: str
    scope: MemoryScope


OverrideStatus = Literal["pending", "active", "superseded", "rejected", "expired", "forgotten"]


@dataclass(frozen=True, slots=True)
class SkillOverride:
    override_id: str
    revision: int
    scope: MemoryScope
    generation: int
    skill_key: str
    rule_key: str
    condition: str
    old_behavior: str
    new_behavior: str
    evidence: tuple[ContextReference, ...]
    status: OverrideStatus
    expires_at: datetime | None

    def __post_init__(self) -> None:
        object.__setattr__(self, "evidence", tuple(self.evidence))


@dataclass(frozen=True, slots=True)
class SkillOverridePage:
    items: tuple[SkillOverride, ...]
    next_cursor: str | None

    def __post_init__(self) -> None:
        object.__setattr__(self, "items", tuple(self.items))


@dataclass(frozen=True, slots=True)
class DeliveryRequest:
    proposal_id: str
    request_id: str
    target: DeliveryTarget
    skill_key: str
    base_artifact_id: str
    expected_activation_generation: int
    override_refs: tuple[tuple[str, int], ...]
    content_digest: str
    content: str


@dataclass(frozen=True, slots=True)
class DeliveryReceipt:
    proposal_id: str
    external_request_id: str
    state: Literal["submitted"] = "submitted"


@dataclass(frozen=True, slots=True)
class DeliveryStatus:
    external_request_id: str
    status_sequence: int
    state: Literal["submitted", "reviewing", "validating", "rejected", "failed", "completed"]
    candidate_digest: str | None = None
    result_refs: tuple[str, ...] = ()
    failure_reason: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "result_refs", tuple(self.result_refs))


@dataclass(frozen=True, slots=True)
class SkillActivation:
    target: DeliveryTarget
    skill_key: str
    artifact_id: str
    artifact_digest: str
    activation_generation: int
    included_overrides: tuple[tuple[str, int], ...]
    observed_at: datetime

    def __post_init__(self) -> None:
        refs = tuple(tuple(ref) for ref in self.included_overrides)
        if (
            type(self.activation_generation) is not int
            or self.activation_generation < 0
            or not self.artifact_id
            or not self.artifact_digest
            or not self.skill_key
            or self.observed_at.tzinfo is None
            or self.observed_at.utcoffset() is None
            or len(set(refs)) != len(refs)
            or any(
                len(ref) != 2 or not isinstance(ref[0], str) or not ref[0] or type(ref[1]) is not int or ref[1] < 1
                for ref in refs
            )
        ):
            raise ValueError("invalid Skill activation snapshot")
        object.__setattr__(self, "included_overrides", refs)


@dataclass(frozen=True, slots=True)
class SkillRunContext:
    skill_keys: tuple[str, ...]
    anchors: dict[str, str]
    target: DeliveryTarget | None = None
    activations: tuple[SkillActivation, ...] = ()

    def __post_init__(self) -> None:
        from types import MappingProxyType

        object.__setattr__(self, "skill_keys", tuple(self.skill_keys))
        object.__setattr__(self, "anchors", MappingProxyType(dict(self.anchors)))
        object.__setattr__(self, "activations", tuple(self.activations))


@dataclass(frozen=True, slots=True)
class SkillProposal:
    proposal_id: str
    idempotency_key: str
    target: DeliveryTarget
    skill_key: str
    base_artifact_id: str
    expected_activation_generation: int
    override_refs: tuple[tuple[str, int], ...]
    content_digest: str
    content: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "override_refs", tuple(tuple(ref) for ref in self.override_refs))


@dataclass(frozen=True, slots=True)
class ProposalValidation:
    valid: bool
    reasons: tuple[str, ...]
    checked_at: datetime

    def __post_init__(self) -> None:
        object.__setattr__(self, "reasons", tuple(self.reasons))


@dataclass(frozen=True, slots=True)
class SkillProposalStatus:
    proposal: SkillProposal
    local_state: str
    delivery: DeliveryStatus | None = None
    checked_at: datetime | None = None


class SkillDelivery(Protocol):
    @abstractmethod
    async def submit(self, request: DeliveryRequest) -> str: ...

    @abstractmethod
    async def get_delivery(self, external_request_id: str) -> DeliveryStatus: ...

    @abstractmethod
    async def get_activation(self, target: DeliveryTarget, *, skill_key: str) -> SkillActivation | None: ...
