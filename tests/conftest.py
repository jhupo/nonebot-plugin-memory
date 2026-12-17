import importlib
from pathlib import Path

import nonebot
import pytest_asyncio
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

nonebot.init()
nonebot.require("nonebot_plugin_memory")


def migrate(connection):
    root = Path(__file__).parents[1] / "src/nonebot_plugin_memory/migrations"
    with Operations.context(MigrationContext.configure(connection)):
        for file in sorted(root.glob("[0-9]*.py")):
            importlib.import_module(f"nonebot_plugin_memory.migrations.{file.stem}").upgrade()


@pytest_asyncio.fixture
async def sessions(monkeypatch):
    import nonebot_plugin_orm as orm

    from nonebot_plugin_memory.storage.models import MemoryScope

    engine = create_async_engine("sqlite+aiosqlite://")
    async with engine.begin() as conn:
        await conn.run_sync(MemoryScope.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(orm, "get_session", factory)
    yield factory
    await engine.dispose()
