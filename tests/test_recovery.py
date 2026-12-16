"""Exercise restore using a database image taken before the erasure."""

from datetime import datetime, timedelta, timezone

import nonebot_plugin_orm as orm
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import Memory, MemoryAccess, MemoryConfig, MemoryScope
from nonebot_plugin_memory.exceptions import ConfigurationError, MemoryNotReadyError
from nonebot_plugin_memory.recovery import export_manifest


@pytest.mark.asyncio
@pytest.mark.parametrize("clear", [False, True])
async def test_restore_blocks_until_external_checkpoint_replayed(
    tmp_path, monkeypatch, clear
):
    primary = tmp_path / "primary.db"
    snapshot = tmp_path / "backup.db"
    engine = create_async_engine("sqlite+aiosqlite:///" + primary.as_posix())
    async with engine.begin() as db:
        await db.run_sync(orm.Model.metadata.create_all)
    monkeypatch.setattr(orm, "get_session", async_sessionmaker(engine))
    a, b = MemoryScope("user", "a"), MemoryScope("user", "b")
    access = MemoryAccess(
        "person",
        "chat",
        ("person",),
        (a, b),
        (a, b),
        frozenset(
            {
                "remember",
                "forget",
                "clear_scope",
                "get_entry",
                "get_erasure_status",
                "context.summarize",
            }
        ),
        "v",
        "g",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "c",
    )

    class Policy:
        async def check(self, access, *, action, scope):
            pass

    def instance(restoring):
        memory = Memory(
            config=MemoryConfig(
                memory_digest_key="secret",
                memory_restore_required=restoring,
                memory_retention={"entry_days": 14},
                memory_worker={"poll_seconds": 60},
            )
        )
        memory.use_access_policy(Policy())
        return memory

    memory = instance(False)
    await memory.start()
    try:
        entries = [
            await memory.remember(
                access,
                target=target,
                memory_key="color" + target.key,
                content="private" + target.key,
                category="fact",
                request_id=target.key,
            )
            for target in (a, b)
        ]
        summary = await memory.context.summarize(access, a, request_id="summary")
        assert summary.content == "colora: privatea" and entries[0].expires_at
        import shutil

        await engine.dispose()
        shutil.copyfile(primary, snapshot)
        if clear:
            receipt = await memory.clear_scope(
                access, target=a, expected_generation=0, request_id="clear"
            )
        else:
            receipt = await memory.forget(
                access, entry_id=entries[0].entry_id, request_id="forget"
            )
        manifest, digest = await export_manifest(memory)
        assert "privatea" not in manifest
    finally:
        await memory.stop()
        await engine.dispose()
    engine = create_async_engine("sqlite+aiosqlite:///" + snapshot.as_posix())
    monkeypatch.setattr(orm, "get_session", async_sessionmaker(engine))
    restored = instance(True)
    try:
        with pytest.raises(ConfigurationError, match="independent"):
            await restored.start()
        with pytest.raises(MemoryNotReadyError):
            await restored.get_entry(access, entry_id=entries[0].entry_id)
        stale = instance(True)
        old, _ = await export_manifest(stale)
        stale.use_restore_manifest(old, expected_digest=digest)
        with pytest.raises(ConfigurationError, match="checkpoint"):
            await stale.start()
        restored.use_restore_manifest(manifest, expected_digest=digest)
        for _ in range(2):
            await restored.start()
            assert (
                await restored.get_entry(access, entry_id=entries[0].entry_id) is None
            )
            assert (
                await restored.get_entry(access, entry_id=entries[1].entry_id)
            ).content == "privateb"
            assert (
                await restored.get_erasure_status(access, erasure_id=receipt.erasure_id)
            ).state == "completed"
            await restored.stop()
    finally:
        await restored.stop()
        await engine.dispose()
