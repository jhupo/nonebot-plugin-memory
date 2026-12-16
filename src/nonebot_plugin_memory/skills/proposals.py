"""Create and inspect immutable Skill proposals from authorized, active rules."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from sqlalchemy import select, tuple_

from .._utils import keyed_digest, new_id, utc_now
from ..context.references import Sources
from ..distillation.source import validate_content
from ..exceptions import RevisionConflictError
from ..scope import MemoryAccess, MemoryScope
from ..storage.idempotency import WriteRequest
from ..storage.models import ScopeRow, SkillDeliveryRow, SkillProposalRow
from ..storage.models import SkillOverrideRow as Override
from ..storage.scopes import lock_scope
from .rules import active_overrides
from .snapshots import (
    _proposal,
    _target_json,
    current_proposal,
    delivery_status,
    evidence_refs,
    proposal_query,
)
from .types import (
    DeliveryTarget,
    ProposalValidation,
    SkillProposal,
    SkillProposalStatus,
)

if TYPE_CHECKING:
    from ..memory import Memory


@dataclass(frozen=True, slots=True)
class Proposals:
    memory: Memory
    access: MemoryAccess

    async def authorized(self, proposal_id, action, *, write=False):
        query = proposal_query(self.memory, proposal_id)
        async with orm.get_session() as session:
            identity = (
                await session.execute(
                    query.with_only_columns(
                        ScopeRow.namespace,
                        ScopeRow.key,
                        SkillProposalRow.idempotency_key,
                    )
                )
            ).first()
        if not identity:
            return None
        ns, key, digest = identity
        await self.memory._authorize(self.access, action, MemoryScope(ns, key), write=write)
        return query.where(
            SkillProposalRow.idempotency_key == digest,
            ScopeRow.namespace == ns,
            ScopeRow.key == key,
        )

    @staticmethod
    async def with_delivery(session, query, *, required=False):
        joined = query.add_columns(SkillDeliveryRow).outerjoin(
            SkillDeliveryRow,
            SkillDeliveryRow.proposal_id == SkillProposalRow.proposal_id,
        )
        pair = (await session.execute(joined)).first()
        if required and not pair:
            raise RevisionConflictError("proposal changed during authorization")
        return pair

    async def validate(self, proposal_id: str) -> ProposalValidation:
        query = await self.authorized(proposal_id, "skill_validate")
        reasons = ("proposal_unavailable",)
        if query is not None:
            async with orm.get_session() as session:
                row = await session.scalar(query)
                if row is not None:
                    reasons = await self.reasons(session, _proposal(row))
        return ProposalValidation(not reasons, reasons, utc_now())

    async def status(self, proposal_id: str) -> SkillProposalStatus | None:
        query = await self.authorized(proposal_id, "skill_read")
        if query is None:
            return None
        async with orm.get_session() as session:
            pair = await self.with_delivery(session, query)
            if not pair:
                return None
            row, delivery = pair
            proposal = _proposal(row)
            status = SkillProposalStatus(
                proposal,
                row.status,
                delivery_status(delivery),
                delivery.checked_at if delivery else None,
            )
        await self.memory._authorize(self.access, "skill_read", proposal.target.scope)
        async with orm.get_session() as session:
            current = await session.scalar(query)
            if not current or _proposal(current) != proposal or await self.reasons(session, proposal):
                return None
        return status

    async def reasons(self, session, proposal):
        _, reasons = await self.sources(session, proposal.target.scope, proposal.skill_key, proposal.override_refs)
        return reasons

    async def sources(self, session, target, skill_key, refs=None):
        query = active_overrides().where(
            ScopeRow.deployment == self.memory.config.memory_namespace,
            ScopeRow.namespace == target.namespace,
            ScopeRow.key == target.key,
            Override.skill_key == skill_key,
        )
        if refs is not None:
            query = query.where(tuple_(Override.override_id, Override.revision).in_(refs))
        rows = {(row.override_id, row.revision): row for row in await session.scalars(query)}
        groups = {key: (target, row.generation, evidence_refs(row)) for key, row in rows.items()}
        sources = await Sources.load(self.memory, self.access, session, groups.values(), domains="skill")
        reasons, overrides = [], {}
        for key in rows if refs is None else refs:
            if key not in rows:
                reasons.append(f"override_unavailable:{key[0]}:{key[1]}")
            elif not sources.valid(*groups[key]):
                reasons.append(f"override_evidence_invalid:{key[0]}:{key[1]}")
            else:
                overrides[key] = rows[key]
        return overrides, tuple(reasons)

    async def when_ready(self, activation, request_id):
        threshold = self.memory.config.memory_skill_proposal_threshold
        if not threshold:
            return None
        scope = activation.target.scope
        await self.memory._authorize(self.access, "skill_propose", scope, write=True)
        await self.memory._authorize(self.access, "skill_read", scope)
        async with orm.get_session() as session:
            rows, _ = await self.sources(session, scope, activation.skill_key)
        refs = rows.keys() - set(activation.included_overrides)
        await self.memory._authorize(self.access, "skill_read", scope)
        if len(refs) < threshold:
            return None
        return await self.save(
            activation.target,
            activation.skill_key,
            activation.artifact_id,
            activation.activation_generation,
            refs,
            request_id,
        )

    async def save(
        self,
        target,
        skill_key,
        base_artifact_id,
        expected_activation_generation,
        override_refs,
        request_id,
    ) -> SkillProposal:
        memory, access = self.memory, self.access
        if not isinstance(target, DeliveryTarget) or not all(
            (
                target.target_id,
                target.namespace,
                target.scope.namespace,
                target.scope.key,
            )
        ):
            raise ValueError("a complete delivery target is required")
        if not all(isinstance(value, str) and value.strip() for value in (skill_key, base_artifact_id)):
            raise ValueError("skill and artifact identifiers are required")
        if type(expected_activation_generation) is not int or expected_activation_generation < 0:
            raise ValueError("activation generation must be a nonnegative integer")
        refs = tuple(sorted((oid, rev) for oid, rev in override_refs))
        if (
            not refs
            or len(set(refs)) != len(refs)
            or any(not override_id or type(revision) is not int or revision < 1 for override_id, revision in refs)
        ):
            raise ValueError("proposal requires unique override revisions")
        if not isinstance(request_id, str) or not request_id.strip():
            raise ValueError("request_id is required")
        await memory._authorize(access, "skill_propose", target.scope, write=True)
        identity = [
            memory.config.memory_namespace,
            target.target_id,
            target.namespace,
            target.scope.namespace,
            target.scope.key,
            skill_key,
            base_artifact_id,
            expected_activation_generation,
            refs,
        ]
        snapshot_key = keyed_digest(memory._key, identity)
        proposal: SkillProposal
        async with orm.get_session() as session, session.begin():
            scope_row = await lock_scope(session, memory.config.memory_namespace, target.scope)

            request = WriteRequest(
                memory,
                access,
                "skill_propose",
                request_id,
                target=identity,
                body=[snapshot_key],
            )
            idem = await request.lookup(session)
            if idem is not None:
                row = await current_proposal(session, memory, idem["proposal_id"])
                if row is None:
                    raise RevisionConflictError("the original Skill proposal was erased")
                proposal = _proposal(row)
                if await self.reasons(session, proposal):
                    raise RevisionConflictError("the original Skill proposal is stale")
            else:
                rows, reasons = await self.sources(session, target.scope, skill_key, refs)
                if reasons:
                    raise RevisionConflictError("inactive or stale proposal sources: " + ", ".join(reasons))
                fields = (
                    "override_id",
                    "revision",
                    "rule_key",
                    "condition",
                    "old_behavior",
                    "new_behavior",
                )
                overrides = [{field: getattr(row, field) for field in fields} for row in rows.values()]
                content = json.dumps(
                    {"skill": skill_key, "changes": overrides},
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                )
                content_digest = hashlib.sha256(content.encode("utf-8")).hexdigest()

                validate_content(overrides)
                idempotency_key = keyed_digest(
                    memory._key,
                    ["proposal", snapshot_key, scope_row.generation, content_digest],
                )
                row = await session.scalar(
                    select(SkillProposalRow).where(SkillProposalRow.idempotency_key == idempotency_key)
                )
                if row is None:
                    row = SkillProposalRow(
                        proposal_id=new_id(),
                        idempotency_key=idempotency_key,
                        target={
                            **_target_json(target),
                            "scope_id": scope_row.scope_id,
                            "generation": scope_row.generation,
                        },
                        skill_key=skill_key,
                        base_artifact_id=base_artifact_id,
                        expected_activation_generation=expected_activation_generation,
                        override_refs=list(map(list, refs)),
                        content_digest=content_digest,
                        content=content,
                        status="draft",
                    )
                    session.add(row)
                    await session.flush()
                elif row.status == "invalidated":
                    raise RevisionConflictError("proposal was invalidated")
                request.save(session, {"proposal_id": row.proposal_id})
                proposal = _proposal(row)
        await memory._authorize(access, "skill_propose", target.scope, write=True)
        return proposal
