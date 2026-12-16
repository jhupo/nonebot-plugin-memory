"""Immutable Skill snapshots and their persistence formats."""

from __future__ import annotations

from sqlalchemy import BigInteger, Select, cast, select

from ..scope import MemoryScope
from ..storage.models import (
    ScopeRow,
    SkillOverrideRow,
    SkillProposalRow,
)
from ..types import ContextReference
from .types import (
    DeliveryStatus,
    DeliveryTarget,
    SkillOverride,
    SkillProposal,
)


def _snapshot(row: SkillOverrideRow, scope: MemoryScope) -> SkillOverride:
    return SkillOverride(
        row.override_id,
        row.revision,
        scope,
        row.generation,
        row.skill_key,
        row.rule_key,
        row.condition,
        row.old_behavior,
        row.new_behavior,
        evidence_refs(row),
        row.status,
        row.expires_at,
    )


def evidence_refs(row: SkillOverrideRow) -> tuple[ContextReference, ...]:
    return tuple(
        ContextReference(
            item["domain"],
            item["object_id"],
            MemoryScope(*item["scope"]),
            item["generation"],
            item["revision"],
        )
        for item in row.evidence
    )


def _ref_json(ref: ContextReference) -> dict[str, object]:
    return {
        "domain": ref.domain,
        "object_id": ref.object_id,
        "scope": [ref.scope.namespace, ref.scope.key],
        "generation": ref.generation,
        "revision": ref.revision,
    }


def _target_json(target: DeliveryTarget) -> dict[str, object]:
    return {
        "target_id": target.target_id,
        "namespace": target.namespace,
        "scope": [target.scope.namespace, target.scope.key],
    }


def _target_from_json(value: dict) -> DeliveryTarget:
    return DeliveryTarget(value["target_id"], value["namespace"], MemoryScope(*value["scope"]))


def _proposal(row: SkillProposalRow) -> SkillProposal:
    return SkillProposal(
        row.proposal_id,
        row.idempotency_key,
        _target_from_json(row.target),
        row.skill_key,
        row.base_artifact_id,
        row.expected_activation_generation,
        tuple((item[0], item[1]) for item in row.override_refs),
        row.content_digest,
        row.content,
    )


def delivery_status(row):
    if row is None or row.status == "submitting":
        return None
    return DeliveryStatus(
        row.external_request_id,
        row.status_sequence,
        row.status,
        row.candidate_digest,
        tuple(row.result_refs or ()),
        row.failure_reason,
    )


def proposal_query(memory, proposal_id) -> Select[SkillProposalRow]:
    """Resolve the first source, deployment and generation in one round trip."""
    p, o, s = SkillProposalRow, SkillOverrideRow, ScopeRow
    first = p.override_refs[0]
    return (
        select(p)
        .select_from(p)
        .join(
            o,
            (o.override_id == first[0].as_string()) & (o.revision == cast(first[1].as_string(), BigInteger)),
        )
        .join(s, o.scope_id == s.scope_id)
        .where(
            p.proposal_id == proposal_id,
            p.status != "invalidated",
            s.deployment == memory.config.memory_namespace,
            s.generation == o.generation,
            p.target["scope_id"].as_string() == s.scope_id,
            cast(p.target["generation"].as_string(), BigInteger) == s.generation,
            p.target["scope"][0].as_string() == s.namespace,
            p.target["scope"][1].as_string() == s.key,
        )
    )


async def current_proposal(session, memory, proposal_id, *, lock=False):
    query = proposal_query(memory, proposal_id)
    if lock:
        query = query.with_for_update(of=SkillProposalRow)
    return await session.scalar(query)
