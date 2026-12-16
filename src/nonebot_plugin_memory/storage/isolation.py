"""Quarantine shared evidence while preserving independently supported facts."""

from collections import defaultdict

from sqlalchemy import delete, select, tuple_, update

from .._utils import utc_now
from .derived import scrub_copies
from .models import EntryRow, EvidenceRow, ObservationRow, SummaryRow, TraceRow, TurnRow


async def _redact(session, entry, copies):
    locations = await session.execute(
        select(EvidenceRow.turn_id, EvidenceRow.segment_index).where(
            EvidenceRow.turn_id.is_not(None),
            (EvidenceRow.entry_id == entry.entry_id) | EvidenceRow.observation_id.in_(copies),
        )
    )
    indices = defaultdict(set)
    for turn_id, index in locations:
        indices[turn_id].add(index)
    whole: set[str] = set()
    partial: set[tuple[str, int]] = set()
    if not indices:
        return whole, partial
    turns = await session.scalars(
        select(TurnRow)
        .where(
            TurnRow.scope_id == entry.scope_id,
            TurnRow.generation == entry.generation,
            TurnRow.turn_id.in_(indices),
        )
        .with_for_update()
    )
    for turn in turns:
        removed = indices[turn.turn_id]
        # Never renumber surviving segments: their evidence uses original indices.
        if any(i is None or not 0 <= i < len(turn.content) for i in removed):
            turn.content = []
        else:
            content = [{} if i in removed else part for i, part in enumerate(turn.content)]
            turn.content = content if any(content) else []
        turn.metadata_json = {}
        if turn.content:
            partial.update((turn.turn_id, i) for i in removed)
        else:
            turn.actor_id, turn.audience, turn.run_id, turn.purged_at = (
                "",
                [],
                None,
                utc_now(),
            )
            whole.add(turn.turn_id)
    return whole, partial


async def isolate(session, entry: EntryRow) -> tuple[str, ...]:
    """Within the locked scope, quarantine any inseparable shared sources."""
    copies = (
        select(ObservationRow.observation_id)
        .join(TraceRow)
        .where(
            ObservationRow.scope_id == entry.scope_id,
            TraceRow.generation == entry.generation,
            ObservationRow.memory_key == entry.memory_key,
        )
    )
    whole, partial = await _redact(session, entry, copies)
    isolated = ()
    if whole or partial:
        touched = {turn for turn, _ in partial}
        matches = (
            EvidenceRow.turn_id.in_(whole)
            | tuple_(EvidenceRow.turn_id, EvidenceRow.segment_index).in_(partial)
            | (EvidenceRow.turn_id.in_(touched) & EvidenceRow.segment_index.is_(None))
        )
        related = (
            select(EvidenceRow.entry_id)
            .where(
                matches,
                EvidenceRow.entry_revision == EntryRow.revision,
            )
            .correlate(EntryRow)
        )
        linked = select(EvidenceRow.observation_id).where(matches, EvidenceRow.observation_id.is_not(None))
        # A second complete observation (or an explicit write) independently supports
        # the current fact. A fragment of a multi-turn observation is insufficient.
        independent = (
            select(EvidenceRow.entry_id)
            .outerjoin(
                ObservationRow,
                ObservationRow.observation_id == EvidenceRow.observation_id,
            )
            .where(
                EvidenceRow.entry_revision == EntryRow.revision,
                EvidenceRow.request_id.is_not(None)
                | (
                    (~EvidenceRow.observation_id.in_(linked))
                    & (ObservationRow.status == "applied")
                    & (ObservationRow.content == EntryRow.content)
                    & (ObservationRow.category == EntryRow.category)
                ),
            )
            .correlate(EntryRow)
        )
        isolated = tuple(
            await session.scalars(
                update(EntryRow)
                .returning(EntryRow.entry_id)
                .where(
                    EntryRow.scope_id == entry.scope_id,
                    EntryRow.generation == entry.generation,
                    EntryRow.entry_id != entry.entry_id,
                    EntryRow.status == "active",
                    EntryRow.entry_id.in_(related),
                    ~EntryRow.entry_id.in_(independent.where(EvidenceRow.entry_id.is_not(None))),
                )
                .values(
                    status="isolated",
                    content="",
                    topic="",
                    memory_key=None,
                    revision=EntryRow.revision + 1,
                )
                .execution_options(synchronize_session=False)
            )
        )
        await session.execute(
            update(ObservationRow)
            .where(
                ObservationRow.scope_id == entry.scope_id,
                ObservationRow.observation_id.in_(linked),
            )
            .values(
                status="erased",
                content="",
                memory_key="",
                revision=ObservationRow.revision + 1,
            )
            .execution_options(synchronize_session=False)
        )
    await scrub_copies(
        session,
        entry.scope_id,
        entry.generation,
        entries={entry.entry_id, *isolated},
        turns=whole,
        segments=partial,
    )
    await session.execute(
        delete(SummaryRow).where(
            SummaryRow.scope_id == entry.scope_id,
            SummaryRow.generation == entry.generation,
        )
    )
    return isolated
