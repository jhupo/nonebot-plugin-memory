"""Authorized Skill extraction and consolidation jobs."""

from __future__ import annotations

from functools import partial

from sqlalchemy import select

from ..._utils import new_id
from ...distillation.workflow import TraceJob
from ...exceptions import RevisionConflictError
from ...storage.models import (
    SkillCandidateRow,
    TurnRow,
)
from . import PROMPT_VERSION
from .model import RULE_FIELDS, SkillExtraction, skill_keys_from_metadata


async def extraction_input(session, trace):
    """Only explicitly Skill-visible turns can trigger learning."""
    turns = await session.execute(
        select(TurnRow.metadata_json, TurnRow.content).where(
            TurnRow.trace_id == trace.trace_id,
            TurnRow.scope_id == trace.scope_id,
            TurnRow.generation == trace.generation,
            TurnRow.purged_at.is_(None),
        )
    )
    keys = {
        key
        for metadata, content in turns
        if any(
            "skill" in part.get("allowed_domains", ()) and isinstance(part.get("text"), str) and part["text"].strip()
            for part in content
        )
        for key in skill_keys_from_metadata(metadata)
    }
    return {"skill_keys": sorted(keys)} if keys else None


def _trace_reference(evidence, scope, generation, trace_revision):
    return {
        "domain": "trace",
        "object_id": evidence.turn_id,
        "scope": [scope.namespace, scope.key],
        "generation": generation,
        "revision": trace_revision,
        "segment_index": evidence.segment_index,
        "start": evidence.start,
        "end": evidence.end,
        "quote": evidence.quote,
    }


async def prepare(memory, lease):
    source = lease.source
    if lease.prompt_version != PROMPT_VERSION or lease.domain != "skill":
        raise RevisionConflictError("unsupported Skill job version")
    if not memory.config.memory_skill_enabled or "skill" not in memory._extensions.instances:
        raise RevisionConflictError("Skill extension is disabled")
    if memory.config.memory_retention.trace_days is None:
        raise RevisionConflictError("Skill trace retention is disabled")
    skill_keys = tuple(source.get("skill_keys", ()))
    if not skill_keys or len(set(skill_keys)) != len(skill_keys):
        raise RevisionConflictError("Skill job has invalid Skill keys")
    job = await TraceJob.open(memory, lease)
    access = await job.authorize()
    if lease.kind == "skill_consolidate":
        from .consolidation import SkillBatch

        return await SkillBatch.prepare(job, access)
    if lease.kind != "skill_extract":
        raise RevisionConflictError("unsupported Skill task kind")

    requested = frozenset(skill_keys)

    def included(turn):
        return not requested.isdisjoint(skill_keys_from_metadata(turn.metadata_json))

    return await job.extract(access, partial(SkillExtraction, skill_keys=skill_keys), save, include=included)


async def save(job, session, scope, outputs, times, access):
    candidates = (c for batch in outputs for c in batch)
    candidate_ids = []
    for ordinal, candidate in enumerate(candidates):
        candidate_id = new_id()
        candidate_ids.append(candidate_id)
        session.add(
            SkillCandidateRow(
                candidate_id=candidate_id,
                extraction_id=job.lease.job_id,
                ordinal=ordinal,
                scope_id=scope.scope_id,
                generation=scope.generation,
                **{field: getattr(candidate, field) for field in RULE_FIELDS},
                evidence=[
                    _trace_reference(
                        evidence,
                        job.target,
                        scope.generation,
                        job.lease.source["revision"],
                    )
                    for evidence in candidate.evidence
                ],
                status="pending",
            )
        )
    if candidate_ids:
        job.follow_up(session, "skill_consolidate", candidate_ids=candidate_ids)
    return {"candidate_ids": candidate_ids}
