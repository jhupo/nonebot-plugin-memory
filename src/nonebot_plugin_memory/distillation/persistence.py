"""Transactional persistence steps for validated distillation results."""

from __future__ import annotations

from sqlalchemy import case, func, select, update

from .._utils import db_utc, keyed_digest, new_id, utc_now
from ..entries.write import EntryChanges
from ..exceptions import EvidenceError, RevisionConflictError
from ..storage.events import add_event
from ..storage.models import (
    ErasureRow,
    EvidenceRow,
    JobRow,
    ObservationRow,
)
from .evidence import EvidenceBatch
from .extraction import ExtractionResult


async def _cutoffs(session, memory, scope, keys):
    """Read the newest scope and per-key erasure fences under the scope lock."""
    digests = {keyed_digest(memory._key, [key]): key for key in keys}
    if not digests:
        return {}
    whole = ErasureRow.target_id == "scope"
    group = case((whole, None), else_=ErasureRow.key_digest)
    rows = await session.execute(
        select(group, func.max(ErasureRow.cutoff))
        .where(
            ErasureRow.scope_id == scope.scope_id,
            whole | ErasureRow.key_digest.in_(digests.keys()),
        )
        .group_by(group)
    )
    dates = {digest: db_utc(date) for digest, date in rows}
    return {
        key: max(dates[k] for k in (None, digest) if k in dates)
        for digest, key in digests.items()
        if None in dates or digest in dates
    }


def _check_cutoff(cutoffs, key, observed):
    if key in cutoffs and observed <= cutoffs[key]:
        raise RevisionConflictError("source predates erasure")


class StaleBatch(Exception):
    """Refresh the model input on retry rather than reusing an old decision."""


async def save_extraction(job, session, scope, outputs, times, access):
    memory, lease, source = job.memory, job.lease, job.lease.source
    batches = [out for out in outputs if out.candidates]
    if not batches:
        return {"candidate_ids": []}
    result = ExtractionResult(
        "\n".join(b.rollout_summary for b in batches),
        batches[0].rollout_slug,
        "\n".join(b.raw_memory for b in batches),
        tuple(c for b in batches for c in b.candidates),
    )
    if len(result.candidates) > 256:
        raise EvidenceError("too_many_candidates")
    facts = {}
    aliases = memory.config.memory_key_aliases
    keys = [aliases.get(c.memory_key, c.memory_key) for c in result.candidates]
    cutoffs = await _cutoffs(session, memory, scope, set(keys))
    for ordinal, candidate in enumerate(result.candidates):
        if len(candidate.memory_key) > 512 or len(candidate.content) > 16384:
            raise EvidenceError("candidate_too_large")
        key = keys[ordinal]
        dates = {times[ref.turn_id] for ref in candidate.evidence}
        if candidate.observed_at is not None and candidate.observed_at not in dates:
            raise EvidenceError("unsupported_timestamp")
        _check_cutoff(cutoffs, key, min(dates))
        cid = new_id()
        facts[cid] = {
            "basis": candidate.basis,
            "outcome": candidate.outcome,
            "confidence": candidate.confidence,
            "fallback": candidate.observed_at is None,
        }
        session.add(
            ObservationRow(
                observation_id=cid,
                scope_id=scope.scope_id,
                trace_id=source["trace_id"],
                extraction_id=lease.job_id,
                revision=1,
                ordinal=ordinal,
                created_at=utc_now(),
                memory_key=key,
                category=candidate.category,
                content=candidate.content,
                observed_at=candidate.observed_at or max(dates),
                status="pending",
            )
        )
    # Flush parents once before inserting their dependent evidence rows.
    await session.flush()
    for cid, candidate in zip(facts, result.candidates, strict=True):
        add_event(session, memory, access, scope, "observation.created", cid)
        for ref in candidate.evidence:
            session.add(
                EvidenceRow(
                    evidence_id=new_id(),
                    observation_id=cid,
                    turn_id=ref.turn_id,
                    segment_index=ref.segment_index,
                    start=ref.start,
                    end=ref.end,
                )
            )
    await session.execute(update(JobRow).where(JobRow.job_id == lease.job_id).values(result_schema_version=1))
    job.follow_up(session, "consolidate", extraction_id=lease.job_id)
    return {
        "facts": facts,
        "rollout_summary": result.rollout_summary,
        "rollout_slug": result.rollout_slug,
        "raw_memory": result.raw_memory,
    }


def _conflicts(entry, decision, observed) -> bool:
    if entry is None:
        if decision.target_entry_id is not None:
            raise StaleBatch
        return False
    if (
        entry.entry_id != decision.target_entry_id
        or entry.revision != decision.expected_revision
        or entry.status != "active"
        or (entry.expires_at and db_utc(entry.expires_at) <= utc_now())
    ):
        return True
    return (
        decision.action == "upsert"
        and (entry.content, entry.category) != (decision.content, decision.category)
        and (entry.source == "explicit" or db_utc(entry.observed_at) >= observed)
    )


async def apply_decisions(session, memory, source, scope, decisions, access):
    extraction = await session.get(JobRow, source["extraction_id"])
    facts = extraction.result["facts"]
    changes = EntryChanges(session, memory, access, scope)
    ids = [oid for d in decisions for oid in d.candidate_ids]
    observations = {
        r.observation_id: r
        for r in await session.scalars(
            select(ObservationRow)
            .where(
                ObservationRow.observation_id.in_(ids),
                ObservationRow.extraction_id == source["extraction_id"],
                ObservationRow.scope_id == scope.scope_id,
                ObservationRow.status == "pending",
            )
            .order_by(ObservationRow.observation_id)
            .with_for_update()
        )
    }
    if len(observations) != len(ids):
        raise StaleBatch
    manual = memory.config.memory_review.memory == "manual"
    keys = {d.memory_key for d in decisions if d.status(manual=manual) == "applied"}
    cutoffs = await _cutoffs(session, memory, scope, keys)
    entries = await changes.lock_many(keys)
    support_rows = await EvidenceBatch.load(session, entries.values(), ids)
    changed = set()
    updates = []
    statuses = {}
    for decision in decisions:
        rows = [observations[oid] for oid in decision.candidate_ids]
        status = decision.status(manual=manual)
        if status == "applied":
            key = decision.memory_key
            if key in changed:
                raise EvidenceError("duplicate_target")
            changed.add(key)
            support = decision.evidence_candidate_ids
            dates = [db_utc(observations[oid].observed_at) for oid in support]
            observed = max(dates)
            _check_cutoff(cutoffs, key, min(dates))
            entry = entries.get(key)
            if _conflicts(entry, decision, observed):
                status = "needs_confirmation"
            else:
                confidence = max(facts[oid]["confidence"] for oid in support)
                if not entry:
                    entry = changes.create(key, "inferred", observed, confidence)
                if support_rows.merge(entry, decision):
                    if decision.action == "upsert" and entry.source != "explicit":
                        entry.content, entry.category = (
                            decision.content,
                            decision.category,
                        )
                        entry.observed_at, entry.confidence = (
                            max(db_utc(entry.observed_at), observed),
                            confidence,
                        )
                        entry.expires_at = memory.config.memory_retention.evaluate(
                            entry.observed_at,
                            db_utc(entry.expires_at) if entry.expires_at else None,
                        )
                    updates.append((entry, utc_now()))
        for row in rows:
            row.status = status
            row.revision += 1
            statuses[row.observation_id] = status
    await changes.publish(updates)
    session.add_all(support_rows.pending)
    extraction.result = None
    return {"statuses": statuses}
