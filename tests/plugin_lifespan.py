"""An isolated NoneBot host, using only a temporary SQLite database."""

import asyncio
import os
import sys
from argparse import Namespace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import nonebot
from sqlalchemy.util import greenlet_spawn

nonebot.init(
    driver="~fastapi",
    localstore_data_dir=Path.cwd() / "data",
    sqlalchemy_database_url="sqlite+aiosqlite:///memory.sqlite3",
    alembic_startup_check=True,
    memory_digest_key="test-key",
    memory_namespace="isolated",
    memory_skill_enabled=os.environ.get("TEST_SKILL_ENABLED") == "1",
)
from tarina.lang import lang

selected = "en-US" if os.environ["TEST_SKILL_ENABLED"] == "1" else "zh-CN"
lang.select(selected)
module = nonebot.require("nonebot_plugin_memory")
assert lang.current == selected
assert module.__plugin_meta__.name == ("Memory" if selected == "en-US" else "记忆")
assert module is nonebot.require("nonebot_plugin_memory")
from nonebot_plugin_orm import get_session, migrate

from nonebot_plugin_memory import MemoryAccess, MemoryConfig, MemoryScope, get_memory
from nonebot_plugin_memory.exceptions import (
    ExtensionUnavailableError,
    MemoryNotReadyError,
)
from nonebot_plugin_memory.skills import get_skill_memory

plugin = nonebot.get_plugin_by_module_name(module.__name__)
assert plugin.metadata.type == "library" and plugin.metadata.config is MemoryConfig
assert not plugin.matcher
memory = get_memory()
assert memory is module.get_memory() and memory.config.memory_namespace == "isolated"
if os.environ.get("TEST_SKILL_ENABLED") == "1":
    assert get_skill_memory() is not None
else:
    assert "nonebot_plugin_memory.skills.memory" not in sys.modules
    try:
        get_skill_memory()
    except ExtensionUnavailableError:
        pass
    else:
        raise AssertionError("Skill extension must be opt-in")


class Policy:
    async def check(self, access, *, action, scope):
        assert action in {"get_entry", "remember"}


async def main():
    target = MemoryScope("host", "test")
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (target,),
        (target,),
        frozenset({"remember", "get_entry"}),
        "v",
        "grant",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "r",
    )
    memory.use_access_policy(Policy())

    async def assert_not_ready():
        try:
            await memory.get_entry(access, entry_id="missing")
        except MemoryNotReadyError:
            return
        raise AssertionError(
            "business operations must be unavailable outside the lifespan"
        )

    await assert_not_ready()
    async with get_session():
        with migrate.AlembicConfig(
            cmd_opts=Namespace(cmd=(migrate.upgrade, [], []))
        ) as config:
            await greenlet_spawn(migrate.upgrade, config)
    app = nonebot.get_asgi()
    async with app.router.lifespan_context(app):
        entry = await memory.remember(
            access,
            target=target,
            memory_key="test",
            content="ok",
            category="fact",
            request_id="one",
        )
        assert (await memory.get_entry(access, entry_id=entry.entry_id)).content == "ok"
    await assert_not_ready()


asyncio.run(main())
