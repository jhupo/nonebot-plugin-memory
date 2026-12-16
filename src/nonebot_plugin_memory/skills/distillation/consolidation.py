"""Consolidate one authorized Skill batch; recheck it under the commit lock."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import nonebot_plugin_orm as orm
from sqlalchemy import select, update

from ..._utils import utc_now
from ...distillation.workflow import TraceJob
from ...exceptions import AccessDeniedError, RevisionConflictError
from ...scope import MemoryAccess, MemoryScope
from ...storage.models import SkillCandidateRow
from ...types import ContextReference
from ..rules import Rule
from .model import RULE_FIELDS, SkillRuleDecision, consolidate, skill_keys_from_metadata


@dataclass(frozen=True, slots=True)
class SkillBatch:
    job: TraceJob
    candidates: dict[str, dict[str, str]]
    evidence: dict[str, tuple[dict, ...]]

    @classmethod
    async def prepare(cls, job: TraceJob, access: MemoryAccess):
        async with orm.get_session() as session:
            scope, trace = await job.current(session)
            batch = await cls._read(job, access, session, scope, trace, lock=False)
        return await batch._consolidate(access)

    @classmethod
    async def _read(cls, job, access, session, scope, trace, *, lock):
        ids = job.lease.source.get("candidate_ids")
        if (
            not isinstance(ids, list)
            or not ids
            or any(not isinstance(i, str) or not i for i in ids)
            or len(set(ids)) != len(ids)
        ):
            raise RevisionConflictError("Skill consolidation batch is malformed")
        cutoff = utc_now() - timedelta(days=job.memory.config.memory_retention.candidate_days)
        query = (
            select(SkillCandidateRow)
            .where(
                SkillCandidateRow.candidate_id.in_(ids),
                SkillCandidateRow.scope_id == scope.scope_id,
                SkillCandidateRow.generation == scope.generation,
                SkillCandidateRow.status == "pending",
                SkillCandidateRow.created_at > cutoff,
            )
            .order_by(SkillCandidateRow.candidate_id)
        )
        rows = (await session.scalars(query.with_for_update() if lock else query)).all()
        if len(rows) != len(ids):
            raise RevisionConflictError("Skill candidates are no longer pending")
        candidates, supported = {}, set()
        evidence = {row.candidate_id: tuple(row.evidence or ()) for row in rows}
        cited = {
            item.get("object_id")
            for items in evidence.values()
            for item in items
            if isinstance(item, dict) and isinstance(item.get("object_id"), str)
        }
        snapshot = await job.visible(session, trace, access, turn_ids=cited)
        skills = {key: skill_keys_from_metadata(meta) for key, meta in snapshot.metadata.items()}
        for row in rows:
            cid = row.candidate_id
            candidates[cid] = {key: getattr(row, key) for key in RULE_FIELDS}
            for item in evidence[cid]:
                ref = reference(item)
                if (ref.scope, ref.generation, ref.revision) != (
                    job.target,
                    scope.generation,
                    trace.revision,
                ):
                    raise RevisionConflictError("Skill evidence belongs to another trace revision")
                turn = ref.object_id
                segment = snapshot.sources.get((turn, item["segment_index"]))
                start, end = item["start"], item["end"]
                if (
                    not segment
                    or row.skill_key not in job.lease.source["skill_keys"]
                    or row.skill_key not in skills.get(turn, ())
                    or not any(span.start <= start < end <= span.end for span in segment.visible)
                    or segment.text[start:end] != item["quote"]
                ):
                    raise RevisionConflictError("Skill evidence no longer matches the cited segment")
                if segment.role == "user":
                    supported.add(cid)
        if len(supported) != len(candidates):
            raise RevisionConflictError("Skill candidates lost their user evidence")
        return cls(job, candidates, evidence)

    async def _automatic(self, access: MemoryAccess) -> bool:
        memory = self.job.memory
        if memory.config.memory_review.skill == "manual" or "skill_auto_accept" not in access.actions:
            return False
        try:
            await memory._authorize(access, "skill_auto_accept", self.job.target, write=True)
        except AccessDeniedError:
            # A consolidation grant alone permits pending corrections, not activation.
            return False
        return True

    def _references(self, decision: SkillRuleDecision) -> list[dict]:
        refs = {}
        for cid in decision.candidate_ids:
            for ref in self.evidence[cid]:
                key = tuple(ref[k] for k in ("object_id", "revision", "segment_index", "start", "end"))
                refs[key] = ref
        return list(refs.values())

    async def _consolidate(self, initial: MemoryAccess):
        job = self.job
        automatic = await self._automatic(initial)
        decisions, _ = await consolidate(
            job.model,
            candidates=self.candidates,
            policy_version=job.lease.policy_version,
        )
        access = await job.authorize()
        automatic = automatic and await self._automatic(access)

        async def apply(session):
            scope, trace = await job.current(session, committing=access)
            if await self._read(job, access, session, scope, trace, lock=True) != self:
                raise RevisionConflictError("Skill candidates changed during consolidation")
            assigned: set[str] = set()
            created = activated = 0
            for decision in decisions:
                rule = await Rule.lock(session, scope, decision.skill_key, decision.rule_key, create=True)
                row = await rule.learn(
                    decision,
                    self._references(decision),
                    expires_at=job.memory.config.memory_retention.evaluate(utc_now()),
                    automatic=automatic,
                )
                if row is not None:
                    assigned.update(decision.candidate_ids)
                    created += 1
                    activated += int(row.status == "active")
            dismissed = self.candidates.keys() - assigned
            for status, ids in (("applied", assigned), ("dismissed", dismissed)):
                if ids:
                    await session.execute(
                        update(SkillCandidateRow).where(SkillCandidateRow.candidate_id.in_(ids)).values(status=status)
                    )
            return {
                "created_rules": created,
                "activated_rules": activated,
                "dismissed_candidates": len(dismissed),
            }

        return apply


def reference(value: object) -> ContextReference:
    if (
        not isinstance(value, dict)
        or value.get("domain") != "trace"
        or not isinstance(value.get("object_id"), str)
        or not isinstance(value.get("scope"), list)
        or len(value["scope"]) != 2
        or any(not isinstance(part, str) or not part for part in value["scope"])
        or type(value.get("generation")) is not int
        or type(value.get("revision")) is not int
        or type(value.get("segment_index")) is not int
        or value["segment_index"] < 0
        or type(value.get("start")) is not int
        or value["start"] < 0
        or type(value.get("end")) is not int
        or value["end"] <= value["start"]
        or not isinstance(value.get("quote"), str)
        or not value["quote"]
    ):
        raise RevisionConflictError("Skill candidate has malformed evidence")
    return ContextReference(
        value["domain"],
        value["object_id"],
        MemoryScope(*value["scope"]),
        value["generation"],
        value["revision"],
    )
