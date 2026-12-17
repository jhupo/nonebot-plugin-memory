"""Serialize short writes per scope, never across a model call."""

from contextlib import asynccontextmanager

import nonebot_plugin_orm as orm
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from ..types import require_text
from .models import MemoryScope


@asynccontextmanager
async def write(scope: str):
    async with orm.get_session() as db, db.begin():
        dialect = db.get_bind(mapper=MemoryScope).dialect.name
        insert = pg_insert if dialect == "postgresql" else sqlite_insert
        await db.execute(insert(MemoryScope).values(scope=require_text(scope)).on_conflict_do_nothing())
        space = await db.get(MemoryScope, scope, with_for_update=True)
        yield db, space
