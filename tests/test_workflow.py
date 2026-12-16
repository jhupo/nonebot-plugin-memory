"""Integration coverage for durable processing, without network model calls."""

import asyncio

import pytest
from sqlalchemy import select
from workflow_fixtures import enqueue

from nonebot_plugin_memory import Memory, MemoryConfig, MemoryQuery
from nonebot_plugin_memory.exceptions import RevisionConflictError
from nonebot_plugin_memory.storage.models import (
    EvidenceRow,
    JobRow,
    ObservationRow,
    TurnRow,
)


@pytest.mark.asyncio
async def test_restart_consolidation_and_scrub(running):
    memory, host, sessions = running
    receipt = await enqueue(memory, host)
    assert await memory._runtime.run_one("general")
    async with sessions() as s:
        job = await s.get(JobRow, receipt.job_ids[0])
        assert job.state == "succeeded", job.error_kind
        assert job.result["raw_memory"] == "notes"
        ref = await s.scalar(select(EvidenceRow))
        assert (ref.start, ref.end) == (3, 7)
    await memory.stop()
    await memory.start()
    assert await memory._runtime.run_one("general")
    assert not await memory._runtime.run_one("general")
    assert host.calls == ["extraction", "consolidation"]
    result = await memory.search(host.access, MemoryQuery(text="Rust"))
    assert result.hits
    entry_id = result.hits[0].entry_id
    erasure = await memory.forget(host.access, entry_id=entry_id, request_id="erase")
    new = await memory.remember(
        host.access,
        target=host.scope,
        memory_key="lang",
        content="Go",
        category="fact",
        request_id="new",
    )
    assert await memory._runtime.run_one("erasure")
    status = await memory.get_erasure_status(host.access, erasure_id=erasure.erasure_id)
    assert status.state == "completed"
    assert (await memory.get_entry(host.access, entry_id=new.entry_id)).content == "Go"
    async with sessions() as s:
        parts = (await s.get(TurnRow, "t1")).content
        assert parts[0]["text"] == "private" and parts[1] == {}
        assert (await s.get(JobRow, receipt.job_ids[0])).result is None
        assert await s.scalar(select(ObservationRow)) is None


@pytest.mark.asyncio
async def test_revocation_during_model_call(running):
    memory, host, sessions = running
    receipt = await enqueue(memory, host)

    async def revoke():
        host.revoked = True

    host.hook = revoke
    await memory._runtime.run_one("general")
    async with sessions() as s:
        assert (await s.get(JobRow, receipt.job_ids[0])).state == "cancelled"
        assert await s.scalar(select(ObservationRow)) is None


@pytest.mark.asyncio
async def test_explicit_correction_beats_inference(running):
    memory, host, sessions = running
    await enqueue(memory, host)
    await memory._runtime.run_one("general")
    await memory.remember(
        host.access,
        target=host.scope,
        memory_key="lang",
        content="Go",
        category="fact",
        request_id="new",
    )
    await memory._runtime.run_one("general")
    assert (await memory.search(host.access, MemoryQuery())).hits[0].excerpt == "Go"
    candidates = await memory.list_candidates(host.access, target=host.scope)
    assert candidates.items[0].status == "needs_confirmation"


@pytest.mark.asyncio
async def test_clear_while_model_is_running(running):
    memory, host, sessions = running
    receipt = await enqueue(memory, host)

    async def clear():
        await memory.clear_scope(
            host.access, target=host.scope, expected_generation=0, request_id="clear"
        )

    host.hook = clear
    await memory._runtime.run_one("general")
    await memory._runtime.run_one("erasure")
    async with sessions() as s:
        assert (await s.get(JobRow, receipt.job_ids[0])).state == "cancelled"
        turn = await s.get(TurnRow, "t1")
        assert turn.content == [] and turn.purged_at
        assert not turn.actor_id and not turn.audience and not turn.run_id
        assert await s.scalar(select(ObservationRow)) is None


@pytest.mark.asyncio
async def test_background_loop_forgets_without_explicit_claim(running):
    original, host, sessions = running
    await original.stop()
    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="secret",
            memory_extraction_enabled=True,
            memory_retention={"trace_days": 10},
            memory_worker={"poll_seconds": 0.03},
        )
    )
    memory.use_model(host)
    memory.use_access_policy(host)
    await memory.start()
    try:
        await enqueue(memory, host)

        async def wait_for_background_work():
            while True:
                try:
                    result = await memory.search(host.access, MemoryQuery())
                except RevisionConflictError:
                    await asyncio.sleep(0.05)
                    continue
                if result.hits:
                    break
                await asyncio.sleep(0.05)
            receipt = await memory.forget(
                host.access, entry_id=result.hits[0].entry_id, request_id="forget"
            )
            while (
                await memory.get_erasure_status(
                    host.access, erasure_id=receipt.erasure_id
                )
            ).state != "completed":
                await asyncio.sleep(0.05)

        await asyncio.wait_for(wait_for_background_work(), timeout=5)
        assert host.calls == ["extraction", "consolidation"]
    finally:
        await memory.stop()
    assert not memory._runtime.tasks
