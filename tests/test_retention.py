"""Retention, evidence replay and physical cleanup against the real ORM schema."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import select, update
from workflow_fixtures import enqueue

from nonebot_plugin_memory import MemoryConfig
from nonebot_plugin_memory.distillation.evidence import EvidenceBatch, history
from nonebot_plugin_memory.storage.models import (
    EntryRow,
    EventRow,
    EvidenceRow,
    IdempotencyRow,
    JobRow,
    ObservationRow,
    ScopeRow,
    TurnRow,
)
from nonebot_plugin_memory.tasks.retention import sweep


def test_retention_caps_never_extend_an_earlier_deadline():
    config = MemoryConfig(
        memory_retention={"trace_days": 3, "entry_days": 4, "idempotency_days": 5},
    )
    assert (
        config.memory_retention.trace_days == 3
        and config.memory_retention.idempotency_days == 5
    )
    now = datetime.now(timezone.utc)
    assert config.memory_retention.evaluate(
        now, now + timedelta(hours=1)
    ) == now + timedelta(hours=1)
    assert config.memory_retention.evaluate(now) == now + timedelta(days=4)


@pytest.mark.asyncio
async def test_expired_source_stops_distillation_and_scrubs_intermediate_results(
    running,
):
    memory, host, sessions = running
    receipt = await enqueue(memory, host)
    assert await memory._runtime.run_one("general")
    past = datetime.now(timezone.utc) - timedelta(days=45)
    async with sessions.begin() as db:
        turn = await db.get(TurnRow, "t1")
        turn.metadata_json = {"note": "private"}
        turn.expires_at = past
        await db.execute(update(IdempotencyRow).values(expires_at=past))
        await db.execute(update(EventRow).values(occurred_at=past))
    await sweep(memory)
    await sweep(memory)
    assert await memory._runtime.run_one("general")
    assert host.calls == ["extraction"]
    async with sessions() as db:
        turn = await db.get(TurnRow, "t1")
        assert turn.purged_at and not turn.content and not turn.metadata_json
        assert not turn.actor_id and not turn.audience
        assert (await db.get(JobRow, receipt.job_ids[0])).result is None
        candidate = await db.scalar(select(ObservationRow))
        assert candidate.status == "expired" and not candidate.content
        assert not await db.scalar(select(EntryRow))
        assert not await db.scalar(select(IdempotencyRow))
        assert not await db.scalar(select(EventRow))


@pytest.mark.asyncio
async def test_evidence_reattach_is_noop_and_expired_history_is_not_selected(running):
    memory, host, sessions = running
    await enqueue(memory, host)
    for _ in range(2):
        assert await memory._runtime.run_one("general")
    async with sessions.begin() as db:
        entry = await db.scalar(select(EntryRow))
        scope = await db.get(ScopeRow, entry.scope_id)
        obs = await db.scalar(select(ObservationRow))
        cid = obs.observation_id
        batch = await EvidenceBatch.load(db, [entry], [cid])
        assert not batch.merge(
            entry,
            SimpleNamespace(action="attach_evidence", evidence_candidate_ids=[cid]),
        )
        assert entry.revision == 1
        refs, retained, omitted, invalid = await history(
            db, memory, scope, [entry], ["lang"]
        )
        assert (
            refs == {entry.entry_id: [cid]}
            and retained == [cid]
            and not omitted
            and not invalid
        )
        obs.status = "archived"
        assert (await history(db, memory, scope, [entry], ["lang"]))[2] == [cid]
        (await db.get(TurnRow, "t1")).expires_at = datetime.now(
            timezone.utc
        ) - timedelta(hours=1)
        refs, retained, omitted, invalid = await history(
            db, memory, scope, [entry], ["lang"]
        )
        assert (
            not refs
            and not retained
            and not omitted
            and invalid == [{"source_id": cid, "reason": "expired"}]
        )
        assert await db.scalar(
            select(EvidenceRow).where(EvidenceRow.entry_id == entry.entry_id)
        )


@pytest.mark.asyncio
async def test_compensate_missing_expiry_job(running):
    memory, host, sessions = running
    entry = await memory.remember(
        host.access,
        target=host.scope,
        memory_key="old",
        content="data",
        category="fact",
        request_id="one",
    )
    async with sessions.begin() as db:
        (await db.get(EntryRow, entry.entry_id)).expires_at = datetime.now(
            timezone.utc
        ) - timedelta(hours=1)
    await sweep(memory)
    async with sessions() as db:
        row = await db.get(EntryRow, entry.entry_id)
        assert row.status == "expired" and not row.content
        assert await db.scalar(select(EventRow).where(EventRow.kind == "entry.expired"))


@pytest.mark.asyncio
async def test_rebuild_pins_only_needed_change_events(running):
    from nonebot_plugin_memory.storage.models import IndexStateRow

    memory, host, sessions = running
    entry = await memory.remember(
        host.access,
        target=host.scope,
        memory_key="a",
        content="a",
        category="fact",
        request_id="change",
    )
    async with sessions.begin() as db:
        scope_id = (await db.get(EntryRow, entry.entry_id)).scope_id
        state = IndexStateRow(
            id="building",
            scope_id=scope_id,
            backend="semantic",
            generation=2,
            applied_revision=0,
            status="building",
        )
        db.add(state)
        await db.execute(
            update(EventRow).values(
                occurred_at=datetime.now(timezone.utc) - timedelta(days=60)
            )
        )
    await sweep(memory)
    async with sessions.begin() as db:
        assert await db.scalar(select(EventRow).where(EventRow.kind == "entry.changed"))
        (await db.get(IndexStateRow, "building")).status = "active"
    await sweep(memory)
    async with sessions() as db:
        assert not await db.scalar(select(EventRow))
