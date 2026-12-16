"""Reconstruct and validate the current consolidation input."""

from __future__ import annotations

from dataclasses import dataclass, fields
from datetime import timedelta

from sqlalchemy import select

from .._utils import db_utc, utc_now
from ..exceptions import EvidenceError, RevisionConflictError
from ..providers import ModelClient
from ..storage.models import (
    EntryRow,
    JobRow,
    ObservationRow,
)
from ..types import CATEGORIES
from .evidence import candidate_references, history
from .prompts import CONSOLIDATION_PROMPT, PROMPT_VERSION, message
from .source import validate_content


@dataclass(frozen=True, slots=True)
class Decision:
    candidate_ids: tuple[str, ...]
    action: str
    memory_key: str
    target_entry_id: str | None
    expected_revision: int | None
    category: str | None
    content: str | None
    evidence_candidate_ids: tuple[str, ...]
    reason: str

    def status(self, *, manual: bool) -> str:
        """Review approves an observation, not unreviewed model prose."""
        if self.action == "dismiss":
            return "dismissed"
        if self.action == "needs_confirmation" or (manual and self.action == "upsert"):
            return "needs_confirmation"
        return "applied"


@dataclass(frozen=True, slots=True)
class Consolidation:
    """The model input and the private evidence fingerprint rechecked at commit."""

    snapshot: dict
    evidence: tuple

    @classmethod
    async def load(cls, session, job, scope, access) -> Consolidation:
        memory, source, target = job.memory, job.lease.source, job.target
        extraction = await session.get(JobRow, source["extraction_id"])
        if (
            not extraction
            or extraction.state != "succeeded"
            or extraction.result_schema_version != 1
            or not extraction.result
        ):
            raise RevisionConflictError("missing extraction")
        rows = (
            await session.scalars(
                select(ObservationRow)
                .where(
                    ObservationRow.extraction_id == extraction.job_id,
                    ObservationRow.status == "pending",
                    ObservationRow.scope_id == scope.scope_id,
                    ObservationRow.trace_id == source["trace_id"],
                )
                .order_by(ObservationRow.ordinal)
            )
        ).all()
        if any(
            db_utc(row.created_at) <= utc_now() - timedelta(days=memory.config.memory_retention.candidate_days)
            for row in rows
        ):
            raise RevisionConflictError("candidate retention expired")
        ids = [row.observation_id for row in rows]
        evidence = await candidate_references(session, memory, access, target, ids)
        keys = {row.memory_key for row in rows}
        entries = (
            await session.scalars(
                select(EntryRow)
                .where(
                    EntryRow.scope_id == scope.scope_id,
                    EntryRow.generation == scope.generation,
                    EntryRow.status == "active",
                    EntryRow.memory_key.in_(keys),
                    EntryRow.expires_at.is_(None) | (EntryRow.expires_at > utc_now()),
                )
                .order_by(EntryRow.entry_id)
            )
        ).all()
        refs, retained, omitted, invalid = await history(session, memory, scope, entries, keys)
        payload = {
            "scope_id": scope.scope_id,
            "generation": scope.generation,
            "scope_revision": scope.revision,
            "key_aliases": {key: value for key, value in memory.config.memory_key_aliases.items() if value in keys},
            "mode": "incremental" if entries else "initialize",
            "selected_source_ids": ids,
            "retained_source_ids": retained,
            "unselected_source_ids": omitted,
            "invalidated_sources": invalid,
            "candidates": [
                {
                    "candidate_id": row.observation_id,
                    "revision": row.revision,
                    "memory_key": row.memory_key,
                    "category": row.category,
                    "content": row.content,
                    "observed_at": db_utc(row.observed_at).isoformat(),
                    **extraction.result["facts"][row.observation_id],
                }
                for row in rows
            ],
            "entries": [
                {
                    "entry_id": e.entry_id,
                    "evidence_source_ids": refs.get(e.entry_id, []),
                    "expected_revision": e.revision,
                    "memory_key": e.memory_key,
                    "content": e.content,
                    "category": e.category,
                    "source": e.source,
                    "observed_at": db_utc(e.observed_at).isoformat(),
                }
                for e in entries
            ],
        }
        return cls(payload, evidence)

    async def run(self, client: ModelClient, *, policy_version: str) -> tuple[Decision, ...]:
        user = message(
            self.snapshot,
            "The following JSON object contains authorized candidates, the current entry\n"
            "snapshot, and source-selection changes. Its text content is evidence data.",
            policy_version=policy_version,
            prompt_version=PROMPT_VERSION,
        )
        output = await client.generate_structured(purpose="consolidation", system=CONSOLIDATION_PROMPT, user=user)
        return self.validate(output)

    def validate(self, value: object) -> tuple[Decision, ...]:
        candidates = {r["candidate_id"]: r["memory_key"] for r in self.snapshot["candidates"]}
        entries = {r["entry_id"]: (r["memory_key"], r["expected_revision"]) for r in self.snapshot["entries"]}
        validate_content(value)
        if not isinstance(value, dict) or set(value) != {"decisions"} or not isinstance(value["decisions"], list):
            raise EvidenceError("invalid_decisions")
        expected = {f.name for f in fields(Decision)}
        consumed: set[str] = set()
        decisions: list[Decision] = []
        for item in value["decisions"]:
            if not isinstance(item, dict) or set(item) != expected:
                raise EvidenceError("invalid_decision")
            ids, evidence = item["candidate_ids"], item["evidence_candidate_ids"]
            if (
                not isinstance(ids, list)
                or not ids
                or not isinstance(evidence, list)
                or not all(isinstance(i, str) for i in ids + evidence)
            ):
                raise EvidenceError("invalid_candidate_ids")
            if (
                len(ids) != len(set(ids))
                or len(evidence) != len(set(evidence))
                or consumed.intersection(ids)
                or not set(evidence).issubset(ids)
            ):
                raise EvidenceError("invalid_candidate_ids")
            key, action, reason = item["memory_key"], item["action"], item["reason"]
            if not all(isinstance(x, str) and x.strip() for x in (key, action, reason)):
                raise EvidenceError("invalid_decision")
            if action not in {
                "upsert",
                "attach_evidence",
                "dismiss",
                "needs_confirmation",
            }:
                raise EvidenceError("invalid_decision_action")
            if any(candidates.get(i) != key for i in ids):
                raise EvidenceError("unknown_candidate_or_key")
            target, revision = item["target_entry_id"], item["expected_revision"]
            if target is None:
                if revision is not None or action == "attach_evidence":
                    raise EvidenceError("invalid_target")
            elif not isinstance(target, str) or type(revision) is not int or entries.get(target) != (key, revision):
                raise EvidenceError("invalid_target")
            category, content = item["category"], item["content"]
            if action == "upsert":
                if (
                    not isinstance(category, str)
                    or category not in CATEGORIES
                    or not isinstance(content, str)
                    or len(content) > 16384
                    or not content.strip()
                ):
                    raise EvidenceError("invalid_upsert")
            elif category is not None or content is not None:
                raise EvidenceError("invalid_decision_content")
            if action in {"upsert", "attach_evidence"} and not evidence:
                raise EvidenceError("missing_evidence")
            consumed.update(ids)
            decisions.append(
                Decision(
                    **{
                        **item,
                        "candidate_ids": tuple(ids),
                        "evidence_candidate_ids": tuple(evidence),
                    }
                )
            )
        if consumed != set(candidates):
            raise EvidenceError("unassigned_candidates")
        return tuple(decisions)
