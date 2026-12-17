import json

import pytest

from nonebot_plugin_memory import Memory, MemoryConfig
from nonebot_plugin_memory.exceptions import ConflictError
from nonebot_plugin_memory.storage.conversations import pending

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("sessions")]


class Model:
    def __init__(self, hook=None):
        self.calls = []
        self.hook = hook

    async def generate(self, *, instructions, input, schema):
        data = json.loads(input)
        self.calls.append(data)
        if "turns" in data:
            if self.hook:
                await self.hook()
            t = data["turns"][0]
            return {
                "candidates": []
                if t["user"] == "skip"
                else [dict(content="prefer Rust", turn_id=t["turn_id"], role="user", quote="Rust")]
            }
        target = data["memories"][0]["id"] if data["memories"] else None
        return {
            "decisions": [
                dict(action="update" if target else "add", target_id=target, content="prefer Rust", candidate_ids=[0])
            ]
        }


def memory(model, review="auto"):
    m = Memory(MemoryConfig(memory_turn_retention_days=1, memory_extraction_threshold=1, memory_review=review))
    m.use_model(model)
    return m


async def test_dedup_and_extract():
    model = Model()
    m = memory(model)
    for _ in range(2):
        await m.record("c", scope="s", turn_id="1", user="Rust", assistant="ok", instructions="code")
    with pytest.raises(ConflictError):
        await m.record("c", scope="s", turn_id="1", user="other", assistant="ok")
    assert await pending(m.config) == [("s", "c")]
    await m.extract("c", scope="s")
    await m.extract("c", scope="s")
    assert len(model.calls) == 2 and model.calls[0]["guidance"] == ["code"]
    assert (await m.list("s"))[0].content == "prefer Rust"
    assert not await pending(m.config)


async def test_review_conflict_and_rejection():
    m = memory(Model(), "manual")
    item = await m.remember("a", "prefer Python")
    await m.record("a", user="Rust", assistant="ok")
    await m.extract("a")
    (suggestion,) = await m.candidates("a")
    assert await m.get("a", item.id) == item
    await m.update("a", item.id, content="prefer C")
    with pytest.raises(ConflictError):
        await m.accept("a", suggestion.id)
    await m.reject("a", suggestion.id)
    await m.record("a", user="Rust", assistant="ok")
    await m.extract("a")
    accepted = await m.accept("a", (await m.candidates("a"))[0].id)
    assert accepted.id == item.id and accepted.content == "prefer Rust"


async def test_clear_during_inference():
    m = memory(Model(lambda: m.clear("a")))
    await m.record("a", user="Rust", assistant="ok")
    with pytest.raises(ConflictError):
        await m.extract("a")
    assert not await m.list("a") and not await pending(m.config)


async def test_late_turn_and_empty_result():
    model = Model()
    m = memory(model)
    model.hook = lambda: m.record("a", user="skip", assistant="ok")
    await m.record("a", user="Rust", assistant="ok")
    await m.extract("a")
    assert await pending(m.config) == [("a", "a")]
    model.hook = None
    await m.extract("a")
    assert len(model.calls) == 3 and not await pending(m.config)


async def test_ambiguous_evidence():
    m = memory(Model())
    await m.record("a", user="Rust Rust", assistant="ok")
    with pytest.raises(ValueError, match="unique"):
        await m.extract("a")
    assert not await m.list("a")


async def test_forget_revokes_pending_source_and_other_scopes_survive():
    m = memory(Model())
    entry = await m.remember("a", "Rust")
    await m.remember("b", "Rust")
    await m.record("a", user="Use Rust", assistant="ok")
    assert await m.forget("a", entry.id)
    await m.extract("a")
    assert not await m.list("a")
    assert len(await m.list("b")) == 1


async def test_auto_worker_threshold_and_retention(sessions):
    import asyncio
    from datetime import timedelta

    from sqlalchemy import select, update

    from nonebot_plugin_memory.extraction import learning
    from nonebot_plugin_memory.storage.conversations import cleanup
    from nonebot_plugin_memory.storage.models import Turn, now

    model = Model()
    m = memory(model)
    await m.record("auto", user="Rust", assistant="ok")
    task = asyncio.create_task(learning.run(m.config, model))
    try:
        async with asyncio.timeout(5):
            while not await m.list("auto"):
                await asyncio.sleep(0.02)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    async with sessions.begin() as db:
        await db.execute(update(Turn).values(expires_at=now() - timedelta(days=1)))
    await cleanup()
    async with sessions() as db:
        assert not await db.scalar(select(Turn))
    assert await m.list("auto")


async def test_reclaim_after_restart_and_reject_stale_writer(sessions):
    from datetime import timedelta

    from sqlalchemy import update

    from nonebot_plugin_memory.storage.conversations import claim, commit
    from nonebot_plugin_memory.storage.models import Conversation, now

    m = memory(Model())
    await m.record("c", user="Rust", assistant="ok")
    first = await claim("c", "c", False)
    with pytest.raises(ConflictError):
        await m.extract("c")
    async with sessions.begin() as db:
        await db.execute(update(Conversation).values(available=now() - timedelta(seconds=1)))
    await m.extract("c")
    with pytest.raises(ConflictError):
        await commit(first, [], [], False)
    assert len(await m.list("c")) == 1


async def test_failed_batch_does_not_block_another_conversation():
    m = memory(Model())
    await m.record("bad", user="no evidence", assistant="ok")
    await m.record("good", user="Rust", assistant="ok")
    with pytest.raises(ValueError):
        await m.extract("bad")
    assert await pending(m.config) == [("good", "good")]
    await m.extract("good")
    assert not await m.list("bad") and len(await m.list("good")) == 1


async def test_forget_does_not_erase_unrelated_turns(sessions):
    from sqlalchemy import select

    from nonebot_plugin_memory.storage.models import Turn

    m = memory(Model())
    item = await m.remember("s", "Go")
    await m.record("chat", scope="s", user="Google Calendar", assistant="ok")
    await m.forget("s", item.id)
    async with sessions() as db:
        assert await db.scalar(select(Turn.user)) == "Google Calendar"


async def test_preserve_expiry_on_edit(sessions):
    from datetime import timedelta

    from sqlalchemy import select, update

    from nonebot_plugin_memory.storage import models

    m = memory(Model())
    entry = await m.remember("s", "original", key="k")
    table = models.MemoryRecord
    deadline = models.now() + timedelta(hours=1)
    async with sessions.begin() as db:
        await db.execute(update(table).values(expires_at=deadline))
    await m.update("s", entry.id, content="new")
    await m.remember("s", "different", key="k")
    async with sessions() as db:
        assert await db.scalar(select(table.expires_at)) == deadline.replace(tzinfo=None)
    async with sessions.begin() as db:
        await db.execute(update(table).values(expires_at=models.now() - timedelta(days=1)))
    replacement = await m.remember("s", "different", key="k")
    assert replacement.id != entry.id and await m.get("s", entry.id) is None


async def test_forget_during_learning_blocks_replay_but_not_new_instruction():
    model = Model()
    m = memory(model)
    item = await m.remember("s", "prefer Rust")
    await m.record("s", user="Use Rust", assistant="ok")
    model.hook = lambda: m.forget("s", item.id)
    with pytest.raises(ConflictError):
        await m.extract("s")
    model.hook = None
    await m.extract("s")
    assert not await m.list("s")
    await m.record("s", user="Rust", assistant="ok")
    await m.extract("s")
    assert len(await m.list("s")) == 1


async def test_redacted_turn_keeps_other_text_and_replay_identity(sessions):
    from sqlalchemy import select

    from nonebot_plugin_memory.storage.models import Turn

    m = memory(Model())
    await m.record("s", user="Rust and Go", assistant="ok", turn_id="one")
    await m.extract("s")
    await m.forget("s", (await m.list("s"))[0].id)
    await m.record("s", user="Rust and Go", assistant="ok", turn_id="one")
    with pytest.raises(ConflictError):
        await m.record("s", user="rust and Go", assistant="ok", turn_id="one")
    async with sessions() as db:
        assert await db.scalar(select(Turn.user)) == "     and Go"
    assert not await pending(m.config)


async def test_retry_isolated_from_new_turns_and_recovers_after_five_failures(sessions):
    from sqlalchemy import update

    from nonebot_plugin_memory.extraction.learning import process
    from nonebot_plugin_memory.storage.models import Turn, now

    class Unavailable(Model):
        async def generate(self, **kwargs):
            raise TimeoutError

    m = memory(Unavailable())
    await m.record("s", user="Rust", assistant="ok")
    for _ in range(5):
        with pytest.raises(TimeoutError):
            await m.extract("s")
    assert not await pending(m.config)
    await m.record("s", user="skip", assistant="ok")
    assert await pending(m.config) == [("s", "s")]
    model = Model()
    await process(m.config, model, "s", "s")
    assert not await m.list("s") and not await pending(m.config)
    async with sessions.begin() as db:
        await db.execute(update(Turn).where(~Turn.processed).values(retry_at=now()))
    assert await pending(m.config) == [("s", "s")]
    await process(m.config, model, "s", "s")
    assert (await m.list("s"))[0].content == "prefer Rust"
