from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import nonebot_plugin_orm as orm
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import (
    ContextBudget,
    Memory,
    MemoryAccess,
    MemoryConfig,
    MemoryScope,
)
from nonebot_plugin_memory.exceptions import (
    ExtensionUnavailableError,
)
from nonebot_plugin_memory.types import ContextFragment, ContextReference

pytestmark = pytest.mark.asyncio


class Policy:
    async def check(self, access, *, action, scope):
        pass


class Contributor:
    def __init__(self, name, log, *, fail=False):
        self.name = name
        self.log = log
        self.fail = fail

    async def start(self, context):
        if self.fail:
            raise RuntimeError("startup")
        self.log.append(self.name)

    async def stop(self, context):
        self.log.append("-" + self.name)

    async def contribute(self, access, *, run):
        if self.name == "slow":
            await asyncio.Event().wait()
        return (ContextFragment(self.name, "short", self.name, (run,)),)


async def test_lifecycle_registration_order_and_startup_rollback():
    log = []
    memory = Memory(config=MemoryConfig(memory_digest_key="test"))
    memory.use_access_policy(Policy())
    parent = Contributor("parent", log)
    child = Contributor("child", log, fail=True)
    memory.register_extension(parent)
    memory.register_extension(child)
    with pytest.raises(RuntimeError, match="startup"):
        await memory.start()
    assert log == ["parent", "-parent"]
    child.fail = False
    await memory.start()
    await memory.stop()
    assert log[-4:] == ["parent", "child", "-child", "-parent"]


@pytest.mark.parametrize("required", [True, False])
async def test_context_timeout_isolated_and_required_fails_closed(
    monkeypatch, required
):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as db:
        await db.run_sync(orm.Model.metadata.create_all)
    monkeypatch.setattr(
        orm, "get_session", async_sessionmaker(engine, expire_on_commit=False)
    )
    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="test",
            memory_extensions={"slow": {"required": required, "timeout_seconds": 0.01}},
        )
    )
    memory.use_access_policy(Policy())
    memory.register_extension(Contributor("slow", []))
    memory.register_extension(Contributor("fast", []))
    await memory.start()
    try:
        target = MemoryScope("scope", "one")
        access = MemoryAccess(
            "u",
            "c",
            ("u",),
            (target,),
            (target,),
            frozenset({"remember", "context.compose"}),
            "v",
            "g",
            datetime.now(timezone.utc) + timedelta(minutes=1),
            "req",
        )
        entry = await memory.remember(
            access,
            target=target,
            memory_key="key",
            content="value",
            category="fact",
            request_id="one",
        )
        ref = ContextReference("memory", entry.entry_id, target, 0, 1)
        result = memory.context.compose(
            access,
            budget=ContextBudget(500, 100, {"fast": 50, "slow": 50}, len),
            extension_inputs={"fast": ref, "slow": ref},
        )
        if required:
            with pytest.raises(ExtensionUnavailableError):
                await result
        else:
            context = await result
            assert context.degraded_extensions == ("slow",)
            assert context.fragments[-1].source == "fast"
    finally:
        await memory.stop()
        await engine.dispose()
