"""Durable Skill submission intent; the host owns approval and activation."""

from __future__ import annotations

from dataclasses import dataclass

import nonebot_plugin_orm as orm
from sqlalchemy import select

from .._utils import keyed_digest, new_id, utc_now
from ..exceptions import RevisionConflictError
from ..storage.models import SkillActivationRow, SkillDeliveryRow
from .proposals import Proposals
from .snapshots import (
    _proposal,
    current_proposal,
    delivery_status,
)
from .types import (
    DeliveryReceipt,
    DeliveryRequest,
    SkillActivation,
    SkillDelivery,
    SkillProposalStatus,
)


@dataclass(frozen=True, slots=True)
class Delivery:
    """Submit or reconcile one immutable proposal, never within a host I/O transaction."""

    proposals: Proposals
    adapter: SkillDelivery
    proposal_id: str

    async def _query(self, action, *, write=False):
        query = await self.proposals.authorized(self.proposal_id, action, write=write)
        if query is None:
            raise ValueError("proposal does not exist")
        return query

    async def submit(self) -> DeliveryReceipt:
        memory, access = self.proposals.memory, self.proposals.access
        proposal_id, adapter = self.proposal_id, self.adapter
        query = await self._query("skill_submit", write=True)
        async with orm.get_session() as session:
            row, existing = await self.proposals.with_delivery(session, query, required=True)
            proposal = _proposal(row)
        target = proposal.target
        if existing is not None and existing.status != "submitting":
            return DeliveryReceipt(proposal_id, existing.external_request_id)
        if existing is None:
            activation = await adapter.get_activation(target, skill_key=proposal.skill_key)
            if (
                activation is None
                or activation.target != target
                or activation.skill_key != proposal.skill_key
                or activation.artifact_id != proposal.base_artifact_id
                or activation.activation_generation != proposal.expected_activation_generation
            ):
                raise RevisionConflictError("the base Skill artifact changed before submission")
        await memory._authorize(access, "skill_submit", target.scope, write=True)
        async with orm.get_session() as session, session.begin():
            row = await current_proposal(session, memory, proposal_id, lock=True)
            if not row or _proposal(row) != proposal:
                raise RevisionConflictError("proposal changed before submission")
            reasons = await self.proposals.reasons(session, proposal)
            if reasons:
                raise RevisionConflictError("proposal is no longer valid: " + ", ".join(reasons))
            intent = await session.get(SkillDeliveryRow, proposal_id, with_for_update=True)
            if intent is None:
                # One immutable proposal maps to one host request across callers and retries.
                key = keyed_digest(
                    memory._key,
                    [
                        "skill-submit",
                        memory.config.memory_namespace,
                        proposal.idempotency_key,
                    ],
                )
                session.add(
                    SkillDeliveryRow(
                        proposal_id=proposal_id,
                        target_id=target.target_id,
                        external_request_id=key,
                        status="submitting",
                        status_sequence=0,
                        result_refs=[],
                    )
                )
                row.status = "submitting"
            elif intent.status == "submitting":
                key = intent.external_request_id
            else:
                return DeliveryReceipt(proposal_id, intent.external_request_id)
        external_id = await adapter.submit(
            DeliveryRequest(
                proposal_id=proposal_id,
                request_id=key,
                target=target,
                skill_key=proposal.skill_key,
                base_artifact_id=proposal.base_artifact_id,
                expected_activation_generation=proposal.expected_activation_generation,
                override_refs=proposal.override_refs,
                content_digest=proposal.content_digest,
                content=proposal.content,
            )
        )
        if not isinstance(external_id, str) or not external_id.strip() or len(external_id) > 255:
            raise TypeError("SkillDelivery.submit must return a nonempty request ID")
        await memory._authorize(access, "skill_submit", target.scope, write=True)
        async with orm.get_session() as session, session.begin():
            row = await current_proposal(session, memory, proposal_id, lock=True)
            intent = await session.get(SkillDeliveryRow, proposal_id, with_for_update=True)
            if not row or _proposal(row) != proposal or not intent:
                raise RevisionConflictError("proposal changed during submission")
            if intent.status == "submitting" and intent.external_request_id == key:
                intent.external_request_id = external_id
                intent.status = row.status = "submitted"
                intent.checked_at = utc_now()
            elif intent.external_request_id != external_id:
                raise RevisionConflictError("delivery adapter returned inconsistent request IDs")
        return DeliveryReceipt(proposal_id, external_id)

    async def sync(self) -> SkillProposalStatus:
        memory, access = self.proposals.memory, self.proposals.access
        proposal_id, adapter = self.proposal_id, self.adapter
        query = await self._query("skill_sync")
        async with orm.get_session() as session:
            row, delivery_row = await self.proposals.with_delivery(session, query, required=True)
            proposal = _proposal(row)
            if delivery_row is None or delivery_row.status == "submitting":
                raise RevisionConflictError("proposal has not been submitted")
            external_id = delivery_row.external_request_id
        delivery = await adapter.get_delivery(external_id)
        activation: SkillActivation | None = await adapter.get_activation(proposal.target, skill_key=proposal.skill_key)
        if delivery.external_request_id != external_id:
            raise RevisionConflictError("delivery adapter returned a different request")
        if type(delivery.status_sequence) is not int or delivery.status_sequence < 0:
            raise ValueError("delivery status sequence must be a nonnegative integer")
        if delivery.state not in {
            "submitted",
            "reviewing",
            "validating",
            "rejected",
            "failed",
            "completed",
        }:
            raise ValueError("delivery adapter returned an unknown state")
        if delivery.candidate_digest is not None and (
            not isinstance(delivery.candidate_digest, str)
            or not delivery.candidate_digest
            or len(delivery.candidate_digest) > 255
        ):
            raise ValueError("delivery candidate digest is invalid")
        if delivery.failure_reason is not None and not isinstance(delivery.failure_reason, str):
            raise ValueError("delivery failure reason must be text")
        if len(delivery.result_refs) > 256 or any(
            not isinstance(ref, str) or not ref or len(ref) > 2048 for ref in delivery.result_refs
        ):
            raise ValueError("delivery result references are invalid")
        await memory._authorize(access, "skill_sync", proposal.target.scope)
        async with orm.get_session() as session, session.begin():
            proposal_row = await current_proposal(session, memory, proposal_id, lock=True)
            saved = await session.get(SkillDeliveryRow, proposal_id, with_for_update=True)
            if saved is None or proposal_row is None:
                raise RevisionConflictError("proposal disappeared during synchronization")
            if _proposal(proposal_row) != proposal or saved.external_request_id != external_id:
                raise RevisionConflictError("delivery changed during synchronization")
            latest = await self._reconcile(session, proposal_row, saved, delivery, activation)
        await memory._authorize(access, "skill_sync", proposal.target.scope)
        async with orm.get_session() as session:
            current = await current_proposal(session, memory, proposal_id)
            if current is None or _proposal(current) != proposal:
                raise RevisionConflictError("proposal changed during authorization")
        return latest

    async def _reconcile(self, session, proposal_row, saved, delivery, activation):
        if delivery.status_sequence > saved.status_sequence:
            saved.status = delivery.state
            saved.status_sequence = delivery.status_sequence
            saved.candidate_digest = delivery.candidate_digest
            saved.result_refs = list(delivery.result_refs)
            saved.failure_reason = delivery.failure_reason
            saved.checked_at = utc_now()
            if delivery.state in {"rejected", "failed", "completed"}:
                proposal_row.status = delivery.state
        elif delivery.status_sequence == saved.status_sequence:
            if delivery_status(saved) != delivery:
                raise RevisionConflictError("conflicting delivery results at the same status sequence")
            saved.checked_at = utc_now()
        if activation is not None:
            await self._record_activation(session, proposal_row, activation)
        return SkillProposalStatus(
            _proposal(proposal_row),
            proposal_row.status,
            delivery_status(saved),
            saved.checked_at,
        )

    async def _record_activation(self, session, proposal_row, activation):
        memory = self.proposals.memory
        proposal = _proposal(proposal_row)
        if activation.target != proposal.target or activation.skill_key != proposal.skill_key:
            raise RevisionConflictError("activation snapshot does not match proposal")
        partition_key = keyed_digest(
            memory._key,
            [
                memory.config.memory_namespace,
                proposal.target.namespace,
                proposal.target.scope,
                proposal_row.target.get("generation"),
            ],
        )
        identity = dict(
            partition_key=partition_key,
            target_id=proposal.target.target_id,
            skill_key=proposal.skill_key,
        )
        old = await session.scalar(select(SkillActivationRow).filter_by(**identity).with_for_update())
        if old is None:
            old = SkillActivationRow(id=new_id(), **identity)
            session.add(old)
        if old.activation_generation is None or activation.activation_generation > old.activation_generation:
            old.activation_generation = activation.activation_generation
            old.artifact_id = activation.artifact_id
            old.artifact_digest = activation.artifact_digest
            old.override_refs = list(map(list, activation.included_overrides))
        elif activation.activation_generation == old.activation_generation and (
            activation.artifact_id != old.artifact_id
            or activation.artifact_digest != old.artifact_digest
            or set(activation.included_overrides) != {tuple(x) for x in old.override_refs}
        ):
            raise RevisionConflictError("conflicting activation at the same generation")
