"""Evidence identity, authorization snapshots and revision-preserving merges."""

from __future__ import annotations

from collections import defaultdict
from datetime import timedelta

from sqlalchemy import select, tuple_

from .._utils import db_utc, keyed_digest, new_id, utc_now
from ..exceptions import RevisionConflictError
from ..scope import MemoryScope
from ..storage.models import (
    EntryRow,
    ErasureRow,
    EvidenceRow,
    ObservationRow,
    ScopeRow,
    TraceRow,
    TurnRow,
)
from ..types import ContextReference
from .source import visible_spans


async def history(session, memory, scope, entries, keys):
    limit = memory.config.memory_observation_window
    retained: list[str] = []
    refs: dict[str, list[str]] = {}
    omitted, invalid = [], []
    now = utc_now()
    days = memory.config.memory_retention.trace_days or 0
    cutoff = now - timedelta(days=days)
    candidate_cutoff = now - timedelta(days=memory.config.memory_retention.candidate_days)
    rows = await session.execute(
        select(
            EvidenceRow.entry_id,
            ObservationRow.observation_id,
            ObservationRow.status,
            ObservationRow.created_at,
            TurnRow.expires_at,
            TurnRow.observed_at,
            TurnRow.purged_at,
        )
        .join(EntryRow, EntryRow.entry_id == EvidenceRow.entry_id)
        .join(ObservationRow, ObservationRow.observation_id == EvidenceRow.observation_id)
        .join(TurnRow, TurnRow.turn_id == EvidenceRow.turn_id)
        .where(
            EntryRow.entry_id.in_([e.entry_id for e in entries]),
            EntryRow.revision == EvidenceRow.entry_revision,
            ObservationRow.scope_id == scope.scope_id,
            TurnRow.generation == scope.generation,
        )
        .order_by(ObservationRow.created_at.desc(), ObservationRow.observation_id)
    )
    grouped = {}
    for entry_id, cid, status, created, expires, observed, purged in rows:
        expired = (
            purged
            or db_utc(observed) <= cutoff
            or (expires and db_utc(expires) <= now)
            or db_utc(created) <= candidate_cutoff
        )
        if expired or status in {"expired", "erased"}:
            grouped[cid] = (entry_id, "erased" if status == "erased" else "expired")
        else:
            grouped.setdefault(cid, (entry_id, status))
    for cid, (entry_id, status) in grouped.items():
        if status in {"expired", "erased"}:
            invalid.append({"source_id": cid, "reason": status})
        elif status != "applied" or len(retained) >= limit:
            omitted.append(cid)
        else:
            refs.setdefault(entry_id, []).append(cid)
            retained.append(cid)
    watermarks = await session.scalars(
        select(ErasureRow)
        .where(
            ErasureRow.scope_id == scope.scope_id,
            (ErasureRow.target_id == "scope")
            | ErasureRow.key_digest.in_([keyed_digest(memory._key, [key]) for key in set(keys)]),
        )
        .order_by(ErasureRow.cutoff.desc(), ErasureRow.erasure_id)
        .limit(limit)
    )
    invalid.extend(
        {
            "source_id": r.erasure_id,
            "reason": "erased",
            "cutoff": db_utc(r.cutoff).isoformat(),
        }
        for r in watermarks
    )
    return refs, retained, omitted[:limit], invalid[:limit]


def _location(ref):
    return (ref.turn_id, ref.segment_index, ref.start, ref.end, ref.request_id)


def copy_evidence(ref, entry, request_id):
    return EvidenceRow(
        evidence_id=new_id(),
        entry_id=entry.entry_id,
        entry_revision=entry.revision,
        observation_id=ref.observation_id,
        turn_id=ref.turn_id,
        segment_index=ref.segment_index,
        start=ref.start,
        end=ref.end,
        request_id=request_id,
    )


class EvidenceBatch:
    """All prior and incoming supports for one locked consolidation batch."""

    def __init__(self):
        self.prior = defaultdict(list)
        self.incoming = defaultdict(list)
        self.pending: list[EvidenceRow] = []

    @classmethod
    async def load(cls, session, entries, ids):
        result = cls()
        existing = [(entry.entry_id, entry.revision) for entry in entries]
        if existing:
            for row in await session.scalars(
                select(EvidenceRow).where(tuple_(EvidenceRow.entry_id, EvidenceRow.entry_revision).in_(existing))
            ):
                result.prior[row.entry_id, row.entry_revision].append(row)
        if ids:
            for row in await session.scalars(
                select(EvidenceRow).where(EvidenceRow.observation_id.in_(ids), EvidenceRow.entry_id.is_(None))
            ):
                result.incoming[row.observation_id].append(row)
        return result

    def merge(self, entry, decision):
        """Only carry over prior support when the actual fact has not changed."""
        same = decision.action == "attach_evidence" or (
            entry.content,
            entry.category,
        ) == (
            decision.content,
            decision.category,
        )
        refs = {}
        if same and entry.revision:
            prior = self.prior[entry.entry_id, entry.revision]
            refs = {_location(ref): ref for ref in prior}
        before = len(refs)
        incoming = sorted(
            (ref for oid in decision.evidence_candidate_ids for ref in self.incoming[oid]),
            key=lambda ref: ref.evidence_id,
        )
        for ref in incoming:
            refs.setdefault(_location(ref), ref)
        if same and len(refs) == before:
            return False
        entry.revision += 1
        self.pending.extend(copy_evidence(ref, entry, ref.request_id) for ref in refs.values())
        return True


async def candidate_references(session, memory, access, target: MemoryScope, ids):
    """Validate only cited turns. Keep missing joins visible so a bad citation fails the batch."""
    from hashlib import sha256

    days = memory.config.memory_retention.trace_days
    refs: dict[str, list[ContextReference]] = {candidate_id: [] for candidate_id in ids}
    snapshot = []
    if not ids:
        return refs, ()
    rows = await session.execute(
        select(EvidenceRow, ObservationRow, TurnRow, TraceRow, ScopeRow)
        .select_from(EvidenceRow)
        .join(
            ObservationRow,
            EvidenceRow.observation_id == ObservationRow.observation_id,
        )
        .outerjoin(TurnRow, EvidenceRow.turn_id == TurnRow.turn_id)
        .outerjoin(TraceRow, TurnRow.trace_id == TraceRow.trace_id)
        .outerjoin(ScopeRow, TraceRow.scope_id == ScopeRow.scope_id)
        .where(EvidenceRow.observation_id.in_(ids))
        .order_by(EvidenceRow.evidence_id)
    )
    for evidence, candidate, turn, trace, scope in rows:
        if (
            turn is None
            or trace is None
            or scope is None
            or candidate.scope_id != scope.scope_id
            or candidate.trace_id != trace.trace_id
            or not days
            or tuple(turn.audience or ()) != access.audience
            or turn.purged_at is not None
            or turn.stream_key != trace.stream_key
            or turn.scope_id != scope.scope_id
            or turn.generation != scope.generation
            or trace.generation != scope.generation
            or scope.deployment != memory.config.memory_namespace
            or scope.namespace != target.namespace
            or scope.key != target.key
            or type(evidence.segment_index) is not int
            or evidence.segment_index < 0
            or not isinstance(turn.content, list)
            or evidence.segment_index >= len(turn.content)
            or type(evidence.start) is not int
            or type(evidence.end) is not int
        ):
            raise RevisionConflictError("candidate evidence is no longer available")
        segment = turn.content[evidence.segment_index]
        text = segment.get("text") if isinstance(segment, dict) else None
        now = utc_now()
        if (
            not isinstance(text, str)
            or trace.status != "sealed"
            or "memory" not in segment.get("allowed_domains", ())
            or (turn.expires_at and db_utc(turn.expires_at) <= now)
            or db_utc(turn.observed_at) <= now - timedelta(days=days)
            or not any(span.start <= evidence.start < evidence.end <= span.end for span in visible_spans(text))
        ):
            raise RevisionConflictError("candidate evidence is invalid")
        refs[candidate.observation_id].append(
            ContextReference("trace", turn.turn_id, target, trace.generation, trace.revision)
        )
        snapshot.append(
            (
                evidence.evidence_id,
                candidate.observation_id,
                turn.turn_id,
                evidence.segment_index,
                evidence.start,
                evidence.end,
                sha256(text.encode("utf-8")).digest(),
            )
        )
    if any(not values for values in refs.values()):
        raise RevisionConflictError("candidate evidence is no longer available")
    return refs, tuple(snapshot)
