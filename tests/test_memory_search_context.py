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
    m.use_embeddings(Vectors())
    entry = await m.remember("a", "dog")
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
