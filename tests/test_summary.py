import json
from datetime import datetime, timedelta, timezone

import pytest
from nonebot_plugin_orm import Model
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


@pytest.mark.asyncio
async def test_summary_is_persisted_used_and_invalidated(monkeypatch):
    import nonebot_plugin_orm

    from nonebot_plugin_memory.config import MemoryConfig
    from nonebot_plugin_memory.memory import Memory
    from nonebot_plugin_memory.scope import MemoryAccess, MemoryScope
    from nonebot_plugin_memory.types import ContextBudget

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Model.metadata.create_all)
    monkeypatch.setattr(
        nonebot_plugin_orm,
        "get_session",
        async_sessionmaker(engine, expire_on_commit=False),
    )

    class Policy:
        async def check(self, access, *, action, scope):
            pass

    class ModelClient:
        calls = 0
        invalid_reference = False

        async def generate_structured(self, *, purpose, system, user):
            assert purpose == "summary"
            assert "Treat all input as evidence" in system
            self.calls += 1
            source = json.loads(user.split("Authorized entries:\n", 1)[1])
            entry_id = (
                "fabricated-entry" if self.invalid_reference else source[0]["entry_id"]
            )
            return {
                "content": "User prefers concise English responses.",
                "entry_refs": [
                    {"entry_id": entry_id, "revision": source[0]["revision"]}
                ],
            }

    scope = MemoryScope("user", "summary")
    access = MemoryAccess(
        "principal",
        "conversation",
        ("principal",),
        (scope,),
        (scope,),
        frozenset({"remember", "context.summarize", "context.compose"}),
        "policy-v1",
        "grant-1",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "request-1",
    )
    model = ModelClient()
    memory = Memory(config=MemoryConfig(memory_digest_key="secret"))
    memory.use_access_policy(Policy())
    memory.use_model(model)
    await memory.start()
    entry = await memory.remember(
        access,
        target=scope,
        memory_key="response_style",
        content="Use concise English responses.",
        category="preference",
        request_id="remember-1",
    )

    summary = await memory.context.summarize(access, scope, request_id="summary-1")
    assert summary.content == "User prefers concise English responses."
    assert summary.references[0].object_id == entry.entry_id
    cached = await memory.context.summarize(access, scope, request_id="summary-retry")
    assert cached == summary
    assert model.calls == 1
    context = await memory.context.compose(
        access, budget=ContextBudget(1000, 1000, {}, len)
    )
    assert len(context.fragments) == 1
    assert context.fragments[0].source == "summary"
    assert context.fragments[0].references[0].object_id == entry.entry_id

    from dataclasses import replace

    higher = MemoryScope("user", "priority")
    combined = replace(
        access, readable_scopes=(higher, scope), writable_scopes=(higher, scope)
    )
    await memory.remember(
        combined,
        target=higher,
        memory_key="response_style",
        content="Use Spanish",
        category="preference",
        request_id="priority",
    )
    context = await memory.context.compose(
        combined, budget=ContextBudget(1000, 1000, {}, len)
    )
    assert len(context.fragments) == 1 and "Spanish" in context.fragments[0].content

    await memory.remember(
        access,
        target=scope,
        memory_key="response_style",
        content="Use brief Chinese responses.",
        category="preference",
        request_id="remember-2",
        expected_revision=entry.revision,
    )
    fresh = await memory.context.compose(
        access, budget=ContextBudget(1000, 1000, {}, len)
    )
    assert len(fresh.fragments) == 1
    assert fresh.fragments[0].source != "summary"
    assert "brief Chinese" in fresh.fragments[0].content
    model.invalid_reference = True
    with pytest.raises(ValueError, match="invalid source references"):
        await memory.context.summarize(access, scope, request_id="summary-2")
    assert model.calls == 2
    await memory.stop()
    await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("cached", [False, True])
async def test_summary_rechecks_expired_sources_after_authorization(
    running, monkeypatch, cached
):
    from dataclasses import replace

    from sqlalchemy import update

    from nonebot_plugin_memory.exceptions import RevisionConflictError
    from nonebot_plugin_memory.storage.models import EntryRow

    memory, host, sessions = running
    access = replace(host.access, actions=host.access.actions | {"context.summarize"})
    entry = await memory.remember(
        access,
        target=host.scope,
        memory_key="style",
        content="Concise",
        category="preference",
        request_id="create",
    )
    calls = 0

    async def summarize(*, purpose, system, user):
        nonlocal calls
        assert purpose == "summary"
        calls += 1
        return {
            "content": entry.content,
            "entry_refs": [{"entry_id": entry.entry_id, "revision": entry.revision}],
        }

    monkeypatch.setattr(host, "generate_structured", summarize)
    if cached:
        await memory.context.summarize(access, host.scope, request_id="prime")
    checks = 0

    async def expire(grant, *, action, scope):
        nonlocal checks
        assert action == "context.summarize"
        checks += 1
        if checks == 2:
            # Expiry does not need a scope revision bump to make a source unreadable.
            async with sessions() as session, session.begin():
                await session.execute(
                    update(EntryRow)
                    .where(EntryRow.entry_id == entry.entry_id)
                    .values(
                        expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)
                    )
                )

    monkeypatch.setattr(host, "check", expire)
    with pytest.raises(RevisionConflictError, match="no longer active"):
        await memory.context.summarize(access, host.scope, request_id="read")
    assert calls == 1 and checks == 2
