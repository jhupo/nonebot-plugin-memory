"""Scope-local lexical and vector retrieval over authoritative rows."""

import asyncio
import math
import re
from collections import defaultdict

import nonebot_plugin_orm as orm
from nonebot import logger
from sqlalchemy import SmallInteger, func, select, update
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import defer, undefer

from .storage.entries import fold, grams, required, visible
from .storage.models import Item, now


def terms(text):
    for word in re.findall(r"[\u3400-\u9fff]+|[^\W\u3400-\u9fff]+", text):
        if len(word) > 1 and "\u3400" <= word[0] <= "\u9fff":
            yield from (word[i : i + 2] for i in range(len(word) - 1))
        else:
            yield word


def lexical(query, items):
    needle = fold(query)
    tokens = set(terms(needle))
    for item in items:
        text = fold(f"{item.key or ''} {item.content}")
        score = 2 * (needle in text) + len(tokens.intersection(terms(text))) / max(1, len(tokens))
        if score:
            yield score, item


def unit(vector):
    norm = math.hypot(*vector)
    if not norm or not math.isfinite(norm):
        raise ValueError("Expected a finite nonzero embedding")
    return [x / norm for x in vector]


async def embed(model, texts):
    async with asyncio.timeout(60):
        vectors = await model.embed(texts)
    if len(vectors) != len(texts) or len({len(v) for v in vectors}) != 1:
        raise ValueError("Invalid embedding batch")
    return [unit(v) for v in vectors]


async def refresh(model, scope=None):
    """Release the read connection while generating a bounded batch."""
    stmt = select(Item.id, Item.revision, Item.content).where(
        Item.model.is_distinct_from(model.model_id), Item.expires_at.is_(None) | (Item.expires_at > now())
    )
    if scope is not None:
        stmt = stmt.where(Item.scope == scope)
    async with orm.get_session() as db:
        rows = (await db.execute(stmt.order_by(Item.updated_at, Item.id).limit(64))).all()
    if not rows:
        return
    vectors = await embed(model, [row.content for row in rows])
    async with orm.get_session() as db, db.begin():
        for row, vector in zip(rows, vectors, strict=True):
            await db.execute(
                update(Item)
                .where(Item.id == row.id, Item.revision == row.revision)
                .values(model=model.model_id, vector=vector)
            )


async def search(scope, query, mode, limit, model):
    query = required(query).strip()
    stmt = visible(scope).options(defer(Item.evidence)).order_by(Item.updated_at.desc(), Item.id)
    if limit < 1 or mode not in ("keyword", "semantic", "hybrid", "fulltext"):
        raise ValueError("Invalid search mode or limit")
    vector = None
    if mode in ("semantic", "hybrid"):
        if model is None:
            raise RuntimeError("Configure an embedding model before vector search")
        try:
            await refresh(model, scope)
            (vector,) = await embed(model, [query])
        except (TimeoutError, OSError, RuntimeError) as error:
            if mode == "semantic":
                raise
            logger.warning("Hybrid search fell back to keywords: {}", type(error).__name__)
    async with orm.get_session() as db:
        pg = db.get_bind(mapper=Item).dialect.name == "postgresql"
        if mode == "fulltext":
            if not pg:
                raise RuntimeError("Full text search requires PostgreSQL")
            document = func.to_tsvector("simple", Item.content)
            search_query = func.plainto_tsquery("simple", query)
            ranked = (
                stmt.where(document.bool_op("@@")(search_query))
                .order_by(None)
                .order_by(func.ts_rank(document, search_query).desc(), Item.updated_at.desc(), Item.id)
            )
            return [i.entry() for i in await db.scalars(ranked.limit(limit))]
        if vector:
            stmt = stmt.options(undefer(Item.vector))
        elif pg:
            words = set(terms(fold(query))) | {fold(query)}
            if all(len(w) >= 3 for w in words):
                hashes = sorted({grams(w)[0] for w in words})
                stmt = stmt.where(Item.grams.is_(None) | Item.grams.cast(ARRAY(SmallInteger)).overlap(hashes))
        items = (await db.scalars(stmt)).all()
        rankings = []
        if mode != "semantic":
            rankings.append(lexical(query, items))
        if vector:
            rankings.append(
                (sum(a * b for a, b in zip(vector, i.vector, strict=True)), i)
                for i in items
                if i.model == model.model_id and i.vector
            )
        scores = defaultdict(float)
        for ranking in rankings:
            for rank, (score, item) in enumerate(sorted(ranking, key=lambda p: -p[0]), 1):
                if score > 0:
                    scores[item.id] += 1 / (60 + rank)
        matches = (i for i in items if i.id in scores)
        return [i.entry() for i in sorted(matches, key=lambda i: -scores[i.id])[:limit]]
