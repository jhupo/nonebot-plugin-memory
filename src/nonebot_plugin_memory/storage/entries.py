"""Serialize short writes per scope, never across a model call."""

from binascii import crc_hqx
from contextlib import asynccontextmanager
from unicodedata import normalize

import nonebot_plugin_orm as orm
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from .models import Dialog, Item, Space, Suggestion, Turn, now


def required(value: str) -> str:
    if not value.strip():
        raise ValueError("Expected non-empty text")
    return value


@asynccontextmanager
async def write(scope: str):
    async with orm.get_session() as db, db.begin():
        dialect = db.get_bind(mapper=Space).dialect.name
        insert = pg_insert if dialect == "postgresql" else sqlite_insert
        await db.execute(insert(Space).values(scope=required(scope)).on_conflict_do_nothing())
        space = await db.get(Space, scope, with_for_update=True)
        yield db, space


def visible(scope):
    return select(Item).where(Item.scope == required(scope), Item.expires_at.is_(None) | (Item.expires_at > now()))


async def find(db, scope, entry_id):
    return await db.scalar(visible(scope).where(Item.id == entry_id))


def fold(value):
    return normalize("NFKC", value).casefold()


def grams(text):
    return sorted({crc_hqx(text[i : i + 3].encode(), 0) - 32768 for i in range(len(text) - 2)})


async def save(db, space, content, *, item=None, key=None, evidence=()):
    if item is None and key is not None:
        item = await db.scalar(select(Item).where(Item.scope == space.scope, Item.key == required(key)))
    if item is None:
        item = Item(scope=space.scope, key=key, evidence=[])
        db.add(item)
    elif item.content == content and item.expires_at is None:
        if evidence:
            item.evidence = [*item.evidence, *evidence]
        return item.entry()
    else:
        item.revision += 1
        item.updated_at = now()
    item.content = required(content)
    item.grams = grams(fold(f"{item.key or ''} {content}"))
    item.expires_at = None
    item.model = item.vector = None
    item.evidence = [*item.evidence, *evidence]
    space.revision += 1
    await db.flush()
    return item.entry()


async def forget(scope, entry_id):
    async with write(scope) as (db, space):
        item = await find(db, scope, entry_id)
        if item is None:
            return False
        sources = {e["turn"] for e in item.evidence}
        await db.delete(item)
        space.revision += 1
        space.generation += 1
        # Revoke both known sources and any pending verbatim replay of this fact.
        for turn in await db.scalars(
            select(Turn).where(
                Turn.scope == scope,
                (Turn.id.in_(sources))
                | (
                    ~Turn.processed
                    & (
                        Turn.user.contains(item.content, autoescape=True)
                        | Turn.assistant.contains(item.content, autoescape=True)
                    )
                ),
            )
        ):
            sources.add(turn.id)
            await db.delete(turn)
        for suggestion in await db.scalars(select(Suggestion).where(Suggestion.scope == scope)):
            if (
                suggestion.target == entry_id
                or suggestion.content == item.content
                or any(e["turn"] in sources for e in suggestion.evidence)
            ):
                await db.delete(suggestion)
        return True


async def clear(scope):
    async with write(scope) as (db, space):
        space.revision += 1
        space.generation += 1
        for table in (Suggestion, Turn, Dialog, Item):
            await db.execute(delete(table).where(table.scope == scope))
