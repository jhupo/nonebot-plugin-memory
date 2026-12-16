"""Remove Skill copies even when the optional Skill runtime is not loaded."""

from sqlalchemy import BigInteger, cast, select, tuple_, update

from .._utils import batches, db_utc
from .skill_models import (
    SkillCandidateRow,
    SkillOverrideRow,
    SkillProposalRow,
    SkillRuleRow,
)


async def invalidate_proposals(session, scope_id, generation, revisions=None):
    """A scope wipe is set-based; a partial erasure inspects only proposals in that generation."""
    if revisions is not None and not revisions:
        return
    proposal = SkillProposalRow
    filters = (
        proposal.status != "invalidated",
        proposal.target["scope_id"].as_string() == scope_id,
        cast(proposal.target["generation"].as_string(), BigInteger) == generation,
    )
    invalidate = (
        update(proposal)
        .where(*filters)
        .values(status="invalidated", content="", content_digest="", override_refs=[])
        .execution_options(synchronize_session=False)
    )
    if revisions is None:
        await session.execute(invalidate)
        return
    rows = await session.execute(select(proposal.proposal_id, proposal.override_refs).where(*filters))
    ids = (key for key, refs in rows if any(tuple(ref) in revisions for ref in refs))
    for group in batches(ids, 500):
        await session.execute(invalidate.where(proposal.proposal_id.in_(group)))


async def scrub_copies(session, scope_id, generation, *, entries=(), turns=(), segments=(), now=None):
    partial_turns = {turn for turn, _ in segments}

    def affected(row):
        return any(
            (ref.get("domain") == "memory" and ref.get("object_id") in entries)
            or (
                ref.get("domain") == "trace"
                and (
                    ref.get("object_id") in turns
                    or (ref.get("object_id"), ref.get("segment_index")) in segments
                    or (ref.get("object_id") in partial_turns and type(ref.get("segment_index")) is not int)
                )
            )
            for ref in row.evidence or ()
            if isinstance(ref, dict)
        )

    invalid = set()
    for model in (SkillCandidateRow, SkillOverrideRow):
        rows = await session.scalars(
            select(model)
            .where(
                model.scope_id == scope_id,
                model.generation == generation,
                model.status.not_in(("erased", "forgotten", "expired")),
            )
            .with_for_update()
        )
        for row in rows:
            override = isinstance(row, SkillOverrideRow)
            if not affected(row) and not (now and override and row.expires_at and db_utc(row.expires_at) <= now):
                continue
            row.condition = row.old_behavior = row.new_behavior = ""
            row.evidence = []
            row.status = "expired" if now else ("forgotten" if override else "erased")
            if override:
                invalid.add((row.override_id, row.revision))
    for group in batches(invalid, 400):
        await session.execute(
            update(SkillRuleRow)
            .where(
                SkillRuleRow.scope_id == scope_id,
                SkillRuleRow.generation == generation,
                tuple_(
                    SkillRuleRow.current_override_id,
                    SkillRuleRow.current_override_revision,
                ).in_(group),
            )
            .values(
                current_override_id=None,
                current_override_revision=None,
                revision=SkillRuleRow.revision + 1,
            )
            .execution_options(synchronize_session=False)
        )
    await invalidate_proposals(session, scope_id, generation, invalid)
