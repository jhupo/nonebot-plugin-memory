"""Scrub previously isolated data in a background transaction."""

from sqlalchemy import delete, select, update

from .._utils import utc_now
from ..exceptions import RevisionConflictError
from .derived import invalidate_proposals
from .models import (
    EntryRow,
    ErasureRow,
    EvidenceRow,
    JobRow,
    ObservationRow,
    ScopeRow,
    SkillCandidateRow,
    SkillOverrideRow,
    SkillRuleRow,
    SummaryRow,
    TraceRow,
    TurnRow,
)
from .receipts import acknowledge


async def scrub(session, deployment: str, erasure_id: str) -> dict:
    erasure = await session.get(ErasureRow, erasure_id)
    if erasure is None:
        raise RevisionConflictError("erasure missing")
    scope = await session.get(ScopeRow, erasure.scope_id, with_for_update=True)
    if scope is None or scope.deployment != deployment:
        raise RevisionConflictError("scope missing")
    generation = erasure.generation

    def within(table):
        return (table.scope_id == scope.scope_id) & (table.generation == generation)

    entries = select(EntryRow.entry_id).where(within(EntryRow))
    traces = select(TraceRow.trace_id).where(within(TraceRow))
    candidates = select(ObservationRow.observation_id).where(ObservationRow.trace_id.in_(traces))
    if erasure.target_id == "scope":
        await invalidate_proposals(session, scope.scope_id, generation)
        if scope.generation <= generation:
            raise RevisionConflictError("scope has not advanced")
        await session.execute(
            update(EntryRow).where(within(EntryRow)).values(status="forgotten", memory_key=None, topic="", content="")
        )
        await session.execute(
            update(TurnRow)
            .where(within(TurnRow))
            .values(
                content=[],
                metadata_json={},
                actor_id="",
                audience=[],
                run_id=None,
                purged_at=utc_now(),
            )
        )
        await session.execute(
            update(TraceRow).where(within(TraceRow)).values(status="erased", end_reason=None, origin=None)
        )
        for table in (
            SummaryRow,
            SkillRuleRow,
            SkillOverrideRow,
            SkillCandidateRow,
        ):
            await session.execute(delete(table).where(within(table)))
    else:
        entries = entries.where(EntryRow.entry_id == erasure.target_id, EntryRow.status == "forgotten")
        candidates = candidates.where(ObservationRow.status == "erased")
    extractions = select(ObservationRow.extraction_id).where(ObservationRow.observation_id.in_(candidates))
    await session.execute(
        update(JobRow).where(JobRow.deployment == deployment, JobRow.job_id.in_(extractions)).values(result=None)
    )
    await session.execute(
        delete(EvidenceRow).where(EvidenceRow.entry_id.in_(entries) | EvidenceRow.observation_id.in_(candidates))
    )
    await session.execute(delete(ObservationRow).where(ObservationRow.observation_id.in_(candidates)))

    await acknowledge(session, {"erasure_id": erasure_id}, "completed")
    return {"erasure_id": erasure_id}
