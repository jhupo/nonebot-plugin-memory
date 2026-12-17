import pytest

from nonebot_plugin_memory import Memory, MemoryConfig

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("sessions")]


async def test_scope_crud_and_budget():
    m = Memory(MemoryConfig())
    item = await m.remember("a", "先查 trace_id", key="logs")
    assert (await m.remember("a", "先查 trace_id", key="logs")) == item
    assert (await m.remember("a", "先查 trace_id 关联订单", key="logs")).id == item.id
    assert await m.get("b", item.id) is None
    assert not await m.forget("b", item.id)
    with pytest.raises(LookupError):
        await m.update("b", item.id, content="bad")
    assert await m.search("b", "trace_id") == []
    assert (await m.search("a", "如何关联订单"))[0].id == item.id
    assert "trace_id" in await m.recall("a", "logs")
    assert await m.recall("a", "logs", budget=4) == ""
    assert await m.forget("a", item.id)
    assert await m.list("a") == []


class Vectors:
    model_id = "test-2"

    async def embed(self, texts):
        return [[1, 0] if "dog" in s or "puppy" in s else [0, 1] for s in texts]


async def test_vector_revision_and_fallback():
    m = Memory(MemoryConfig())
    from unittest.mock import AsyncMock

    from nonebot_plugin_memory.search import refresh

    model = Vectors()
    model.embed = AsyncMock(wraps=model.embed)
    m.use_embeddings(model)
    entry = await m.remember("a", "dog")
    assert not await m.search("a", "puppy", mode="semantic")
    model.embed.assert_awaited_once_with(["puppy"])
    assert await m.search("a", "dog", mode="hybrid") == [entry]
    await refresh(model)
    for mode in ("semantic", "hybrid"):
        assert await m.search("a", "puppy", mode=mode) == [entry]
    await m.update("a", entry.id, content="cat")
    assert await m.search("a", "puppy", mode="semantic") == []
    with pytest.raises(RuntimeError):
        await m.search("a", "cat", mode="fulltext")
    await m.clear("a")
    assert not await m.search("a", "cat", mode="hybrid")


async def test_hybrid_outage_and_custom_budget():
    class Offline(Vectors):
        async def embed(self, texts):
            raise TimeoutError

    m = Memory(MemoryConfig())
    m.use_embeddings(Offline())
    item = await m.remember("local", "数据库迁移")
    assert await m.search("local", "迁移", mode="hybrid") == [item]
    with pytest.raises(TimeoutError):
        await m.search("local", "迁移", mode="semantic")
    m.use_token_counter(lambda text: len(text))
    context = await m.recall("local", "迁移")
    assert await m.recall("local", "迁移", budget=len(context) - 1) == ""
    assert await m.recall("local", "迁移", budget=len(context)) == context


async def test_streaming_rank_and_multiple_observations(sessions):
    from datetime import timedelta

    from nonebot_plugin_memory.extraction.prompts import Observation
    from nonebot_plugin_memory.search import related
    from nonebot_plugin_memory.storage.conversations import claim
    from nonebot_plugin_memory.storage.models import MemoryRecord, now

    m = Memory(MemoryConfig(memory_turn_retention_days=1))
    await m.remember("s", "rare phrase")
    async with sessions.begin() as db:
        db.add_all(
            MemoryRecord(scope="s", content=f"common {i}", updated_at=now() + timedelta(seconds=i)) for i in range(300)
        )
    assert (await m.search("s", "rare phrase", limit=1))[0].content == "rare phrase"
    await m.record("s", user="common rare phrase", assistant="ok")
    batch = await claim("s", "s", True)
    observations = [
        Observation(content=text, quote=text, role="user", turn_id=batch.turns[0]["turn_id"])
        for text in ("common", "rare phrase")
    ]
    results = await related(batch, observations)
    assert results[1].content == "rare phrase"
    assert len(results) <= 48


async def test_background_index_rejects_stale_vectors():
    from nonebot_plugin_memory.search import refresh

    memory = Memory(MemoryConfig())
    dog = await memory.remember("s", "dog")
    puppy = await memory.remember("s", "puppy")

    class ConcurrentEdit(Vectors):
        async def embed(self, texts):
            await memory.update("s", dog.id, content="cat")
            return await super().embed(texts)

    memory.use_embeddings(Vectors())
    await refresh(ConcurrentEdit())
    assert await memory.search("s", "dog", mode="semantic") == [puppy]
