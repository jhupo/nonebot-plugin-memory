from dataclasses import replace

import nonebot_plugin_orm as orm
import pytest
from sqlalchemy.exc import SQLAlchemyError
from workflow_fixtures import enqueue

from nonebot_plugin_memory import AccessDeniedError, MemoryQuery
from nonebot_plugin_memory.exceptions import EvidenceError, StorageError
from nonebot_plugin_memory.monitoring import snapshot


@pytest.mark.asyncio
async def test_diagnostics_are_scoped_and_do_not_label_requests(running, monkeypatch):
    memory, host, _ = running
    await enqueue(memory, host)
    await memory.search(host.access, MemoryQuery(text="private query"))
    with pytest.raises(AccessDeniedError) as denied:
        await memory.remember(
            replace(host.access, actions=frozenset()),
            target=host.scope,
            memory_key="lang",
            content="private fact",
            category="fact",
            request_id="private-request",
        )
    assert denied.value.request_id == "private-request"
    assert denied.value.code == "access_denied" and not denied.value.retryable
    assert "private" not in denied.value.message()

    def unavailable():
        raise SQLAlchemyError("private driver data")

    with monkeypatch.context() as patch:
        patch.setattr(orm, "get_session", unavailable)
        with pytest.raises(StorageError) as failure:
            await memory.search(host.access, MemoryQuery(text="private query"))
    assert (
        failure.value.retryable
        and failure.value.request_id == host.access.correlation_id
    )
    assert "private" not in str(failure.value)
    metrics = await snapshot(memory)
    assert metrics["calls.search"] == 2 and metrics["seconds.search"] > 0
    assert metrics["errors.storage"] == metrics["errors.access_denied"] == 1
    assert metrics["jobs.memory.extract.pending"] == 1
    assert metrics["jobs.memory.extract.pending.oldest_seconds"] >= 0
    assert metrics["erasures.unconfirmed"] == 0
    assert "private" not in str(metrics)
    assert EvidenceError("private driver data").reason == "invalid_evidence"


@pytest.mark.asyncio
async def test_noop_extraction_is_a_terminal_success(running):
    from sqlalchemy import select

    from nonebot_plugin_memory.storage.models import JobRow

    memory, host, sessions = running

    from nonebot_plugin_memory.providers import ModelResult

    async def noop(**kwargs):
        return ModelResult(
            {
                "rollout_summary": "",
                "rollout_slug": "",
                "raw_memory": "",
                "candidates": [],
            },
            12,
            5,
        )

    host.generate_structured = noop
    await enqueue(memory, host)
    assert await memory._runtime.run_one("general")
    assert not await memory._runtime.run_one("general")
    async with sessions() as db:
        jobs = (await db.scalars(select(JobRow))).all()
        assert [(job.kind, job.state) for job in jobs] == [("extract", "succeeded")]
    assert not (await memory.search(host.access, MemoryQuery())).hits
    metrics = await snapshot(memory)
    assert metrics["model.extraction.input_tokens"] == 12
    assert metrics["model.extraction.output_tokens"] == 5
    assert metrics["model.extraction.calls"] == 1
