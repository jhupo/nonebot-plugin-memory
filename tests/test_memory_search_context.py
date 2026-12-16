from datetime import datetime, timedelta, timezone
from uuid import uuid4

import nonebot_plugin_orm as orm
import pytest
import pytest_asyncio
from sqlalchemy import update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import (
    AccessDeniedError,
    ContextBudget,
    Memory,
    MemoryAccess,
    MemoryConfig,
    MemoryQuery,
    MemoryScope,
)
from nonebot_plugin_memory.exceptions import (
    ExtensionUnavailableError,
    RevisionConflictError,
)
from nonebot_plugin_memory.storage.models import EntryRow, ScopeRow

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def sessions(monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(orm.Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(orm, "get_session", sessions)
    try:
        yield sessions
    finally:
        await engine.dispose()


async def test_search_respects_scope_order_and_authorization(sessions):
    class Policy:
        async def check(self, access, *, action, scope):
            pass

    first, second = MemoryScope("a", "1"), MemoryScope("a", "2")
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (first, second),
        (first, second),
        frozenset({"remember", "search", "get_entry"}),
        "v",
        "g",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "r",
    )
    memory = Memory(config=MemoryConfig(memory_digest_key="test"))
    memory.use_access_policy(Policy())
    await memory.start()
    for scope, value in ((first, "hello first"), (second, "hello second")):
        await memory.remember(
            access,
            target=scope,
            memory_key="key",
            content=value,
            category="fact",
            request_id=scope.key,
        )
    result = await memory.search(access, MemoryQuery(text="hello"))
    assert len(result.hits) == 1 and result.hits[0].excerpt == "hello first"
    reversed_subset = await memory.search(
        access, MemoryQuery(text="hello", scopes=(second, first))
    )
    assert (
        len(reversed_subset.hits) == 1
        and reversed_subset.hits[0].excerpt == "hello first"
    )
    assert (
        await memory.get_entry(access, entry_id=result.hits[0].entry_id)
    ).content == "hello first"
    with pytest.raises(AccessDeniedError):
        await memory.search(access, MemoryQuery(scopes=(MemoryScope("a", "private"),)))
    await memory.stop()


async def test_hybrid_reports_missing_semantic_backend(sessions):
    class Policy:
        async def check(self, access, *, action, scope):
            pass

    scope = MemoryScope("test", "hybrid")
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (scope,),
        (scope,),
        frozenset({"search"}),
        "v",
        "g",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "r",
    )
    memory = Memory(config=MemoryConfig(memory_digest_key="secret"))
    memory.use_access_policy(Policy())
    await memory.start()
    result = await memory.search(access, MemoryQuery(mode="hybrid"))
    assert result.used_backends == ("keyword",)
    assert result.degraded_backends == ("semantic",) and result.is_partial
    await memory.stop()


async def test_context_budget_scope_order_and_recheck(sessions):
    class Policy:
        def __init__(self):
            self.calls = []

        async def check(self, access, *, action, scope):
            self.calls.append((action, scope))

    policy = Policy()
    first, second = MemoryScope("test", "personal"), MemoryScope("test", "shared")
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (first, second),
        (first, second),
        frozenset({"remember", "context.compose"}),
        "v",
        "g",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "r",
    )
    memory = Memory(config=MemoryConfig(memory_digest_key="secret"))
    memory.use_access_policy(policy)
    await memory.start()
    await memory.remember(
        access,
        target=first,
        memory_key="language",
        content="Chinese",
        category="preference",
        request_id="a",
    )
    await memory.remember(
        access,
        target=second,
        memory_key="language",
        content="English",
        category="preference",
        request_id="b",
    )
    budget = ContextBudget(1000, 1000, {}, len)
    context = await memory.context.compose(access, budget=budget)
    assert len(context.fragments) == 1 and "Chinese" in context.fragments[0].content
    assert context.fragments[0].references[0].scope == first
    assert context.tokens_used == len(context.fragments[0].content)
    assert (
        sum(
            1
            for action, scope in policy.calls
            if action == "context.compose" and scope == first
        )
        == 2
    )
    short = await memory.context.compose(access, budget=ContextBudget(1, 1, {}, len))
    assert not short.fragments and short.omissions[0].reason == "budget"
    with pytest.raises(ExtensionUnavailableError):
        await memory.context.compose(
            access, budget=budget, extension_inputs={"skill": {}}
        )
    await memory.stop()


async def test_search_rejects_entry_forgotten_during_authorization(sessions):
    class Policy:
        searches = 0

        async def check(self, access, *, action, scope):
            if action == "search":
                self.searches += 1
                if self.searches == 2:
                    async with sessions.begin() as session:
                        await session.execute(
                            update(EntryRow).values(status="forgotten", content="")
                        )

    scope = MemoryScope("test", "race")
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (scope,),
        (scope,),
        frozenset({"remember", "search"}),
        "v",
        "g",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "r",
    )
    memory = Memory(config=MemoryConfig(memory_digest_key="secret"))
    memory.use_access_policy(Policy())
    await memory.start()
    await memory.remember(
        access,
        target=scope,
        memory_key="key",
        content="value",
        category="fact",
        request_id="one",
    )
    with pytest.raises(RevisionConflictError):
        await memory.search(access, MemoryQuery())
    await memory.stop()


async def test_search_rechecks_scope_even_when_no_hit(sessions):
    class Policy:
        calls = 0

        async def check(self, access, *, action, scope):
            self.calls += 1
            if self.calls == 2:
                async with sessions.begin() as session:
                    session.add(
                        ScopeRow(
                            scope_id=str(uuid4()),
                            deployment="default",
                            namespace=scope.namespace,
                            key=scope.key,
                            generation=0,
                            revision=0,
                        )
                    )

    scope = MemoryScope("test", "new")
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (scope,),
        (),
        frozenset({"search"}),
        "v",
        "g",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "r",
    )
    memory = Memory(config=MemoryConfig(memory_digest_key="secret"))
    memory.use_access_policy(Policy())
    await memory.start()
    with pytest.raises(RevisionConflictError, match="scopes changed"):
        await memory.search(access, MemoryQuery(text="missing"))
    await memory.stop()


async def test_many_hits_are_authorized_once_per_scope_per_phase(sessions):
    from collections import Counter
    from dataclasses import replace

    from workflow_fixtures import Host

    host = Host()
    scopes = (host.scope, MemoryScope("team", "other"))
    access = replace(host.access, readable_scopes=scopes, writable_scopes=scopes)
    checks = Counter()

    async def check(access, *, scope, action):
        if action == "search":
            checks[scope] += 1

    host.check = check
    memory = Memory(config=MemoryConfig(memory_digest_key="test"))
    memory.use_access_policy(host)
    await memory.start()
    try:
        for i in range(30):
            await memory.remember(
                access,
                target=scopes[i % 2],
                memory_key=f"key-{i}",
                content=f"hello {i}",
                category="fact",
                request_id=f"write-{i}",
            )
        for _ in range(2):
            checks.clear()
            result = await memory.search(
                access, MemoryQuery(text="hello", top_k=30, mode="keyword")
            )
            assert len(result.hits) == 30
            assert checks == {scope: 3 for scope in scopes}
    finally:
        await memory.stop()
