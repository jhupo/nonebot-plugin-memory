from datetime import datetime, timedelta, timezone

import pytest
from nonebot_plugin_orm import Model
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


@pytest.mark.asyncio
@pytest.mark.asyncio
@pytest.mark.asyncio
async def test_forget_hides_entry_and_retains_pending_cleanup(monkeypatch):
    import nonebot_plugin_orm

    from nonebot_plugin_memory.config import MemoryConfig
    from nonebot_plugin_memory.memory import Memory
    from nonebot_plugin_memory.scope import MemoryAccess, MemoryScope
    from nonebot_plugin_memory.types import MemoryQuery

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Model.metadata.create_all)
    monkeypatch.setattr(
        nonebot_plugin_orm,
        "get_session",
        async_sessionmaker(engine, expire_on_commit=False),
    )

    class Policy:
        async def check(self, access, *, action, scope):
            pass

    scope = MemoryScope("a", "b")
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (scope,),
        (scope,),
        frozenset({"remember", "search", "get_entry", "forget", "get_erasure_status"}),
        "v",
        "g",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "r",
    )
    memory = Memory(config=MemoryConfig(memory_digest_key="test"))
    memory.use_access_policy(Policy())
    await memory.start()
    entry = await memory.remember(
        access,
        target=scope,
        memory_key="x",
        content="secret",
        category="fact",
        request_id="r1",
    )
    receipt = await memory.forget(
        access, entry_id=entry.entry_id, request_id="r2", expected_revision=1
    )
    assert receipt.inaccessible and receipt.job_ids
    assert await memory.get_entry(access, entry_id=entry.entry_id) is None
    assert not (await memory.search(access, MemoryQuery())).hits
    assert (
        await memory.get_erasure_status(access, erasure_id=receipt.erasure_id)
    ).state == "pending"
    assert (
        await memory.forget(
            access, entry_id=entry.entry_id, request_id="r2", expected_revision=1
        )
        == receipt
    )
    await engine.dispose()


@pytest.mark.asyncio
async def test_record_and_seal_trace(monkeypatch):
    import nonebot_plugin_orm

    from nonebot_plugin_memory.config import MemoryConfig
    from nonebot_plugin_memory.exceptions import (
        IdempotencyConflictError,
        RevisionConflictError,
    )
    from nonebot_plugin_memory.memory import Memory
    from nonebot_plugin_memory.scope import MemoryAccess, MemoryScope
    from nonebot_plugin_memory.traces import Turn, TurnSegment

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Model.metadata.create_all)
    monkeypatch.setattr(
        nonebot_plugin_orm,
        "get_session",
        async_sessionmaker(engine, expire_on_commit=False),
    )

    class Policy:
        async def check(self, access, *, action, scope):
            pass

    target = MemoryScope("test", "trace")
    now = datetime.now(timezone.utc)
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (target,),
        (target,),
        frozenset({"record_turn", "seal_trace"}),
        "v",
        "g",
        now + timedelta(hours=1),
        "r",
    )
    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="secret", memory_retention={"trace_days": 30}
        )
    )
    memory.use_access_policy(Policy())
    await memory.start()
    turn = Turn(
        "t1", "event1", "user", "p", ("p",), now, (TurnSegment("text", "hello"),)
    )
    first = await memory.record_turn(access, turn, target=target, request_id="r1")
    assert (
        await memory.record_turn(access, turn, target=target, request_id="r1") == first
    )
    duplicate = await memory.record_turn(access, turn, target=target, request_id="r2")
    assert duplicate.duplicate and duplicate.trace_id == first.trace_id
    receipt = await memory.seal_trace(
        access, trace_id=first.trace_id, reason="done", request_id="s1"
    )
    assert receipt.revision == 1 and receipt.job_ids == ()
    assert (
        await memory.seal_trace(
            access, trace_id=first.trace_id, reason="done", request_id="s1"
        )
        == receipt
    )
    with pytest.raises(IdempotencyConflictError):
        await memory.seal_trace(
            access, trace_id=first.trace_id, reason="other", request_id="s1"
        )
    next_turn = Turn(
        "t2", "event2", "user", "p", ("p",), now, (TurnSegment("text", "next"),)
    )
    with pytest.raises(RevisionConflictError):
        await memory.record_turn(
            access, next_turn, target=target, trace_id=first.trace_id, request_id="r3"
        )
    second = await memory.record_turn(access, next_turn, target=target, request_id="r4")
    assert second.trace_id != first.trace_id and second.sequence == 1
    await memory.stop()
    await engine.dispose()


@pytest.mark.asyncio
async def test_components_remain_frozen_after_stop():
    from nonebot_plugin_memory.config import MemoryConfig
    from nonebot_plugin_memory.exceptions import ConfigurationError
    from nonebot_plugin_memory.memory import Memory

    class Policy:
        async def check(self, access, *, action, scope):
            pass

    memory = Memory(config=MemoryConfig(memory_digest_key="secret"))
    memory.use_access_policy(Policy())
    await memory.start()
    await memory.stop()
    with pytest.raises(ConfigurationError):
        memory.use_model(object())
