"""Scope-local lexical and vector retrieval over authoritative rows."""

import asyncio
import math
import re
from collections import defaultdict
from heapq import heappush, heappushpop
from itertools import chain, zip_longest

import nonebot_plugin_orm as orm
from nonebot import logger
from sqlalchemy import SmallInteger, bindparam, func, select, update
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import defer, undefer

from .exceptions import ConflictError
from .storage.entries import fold, grams, visible
from .storage.models import MemoryRecord, MemoryScope, now
from .types import require_text

INDEX_BATCH_SIZE = 64
EMBED_TIMEOUT_SECONDS = 60
RELATED_LIMIT = 32
RECENT_LIMIT = 16


def terms(text):
    for word in re.findall(r"[\u3400-\u9fff]+|[^\W\u3400-\u9fff]+", text):
        if len(word) > 1 and "\u3400" <= word[0] <= "\u9fff":
            yield from (word[i : i + 2] for i in range(len(word) - 1))
        else:
            yield word


def keep_best(heap, limit, score, position, row):
    if score > 0:
        push = heappush if len(heap) < limit else heappushpop
        push(heap, (score, -position, row))


async def rank(db, stmt, queries, limit, *, vector=None, model_id=None, recent=0):
    needles = [(text, set(terms(text))) for text in map(fold, queries)]
    lexical = [[] for _ in needles]
    semantic = []
    latest = []
    rows = await db.stream_scalars(stmt.execution_options(yield_per=256))
    position = 0
    async for row in rows:
        if position < recent:
            latest.append(row.entry())
        if needles:
            text = fold(f"{row.key or ''} {row.content}")
            words = set(terms(text))
            for (needle, tokens), heap in zip(needles, lexical, strict=True):
                score = 2 * (needle in text) + len(tokens & words) / max(1, len(tokens))
                keep_best(heap, limit, score, position, row)
        if vector and row.model == model_id and row.vector:
            score = sum(a * b for a, b in zip(vector, row.vector, strict=True))
            keep_best(semantic, limit, score, position, row)
        position += 1
    rankings = [sorted(heap, reverse=True) for heap in lexical]
    if vector:
        rankings.append(sorted(semantic, reverse=True))
    return rankings, latest


async def related(batch, observations):
    async with orm.get_session() as db:
        revision = await db.scalar(select(MemoryScope.revision).where(MemoryScope.scope == batch.scope))
        if revision != batch.revision:
            raise ConflictError("Memory changed before consolidation")
        stmt = (
            visible(batch.scope)
            .options(defer(MemoryRecord.evidence))
            .order_by(MemoryRecord.updated_at.desc(), MemoryRecord.id)
        )
        rankings, latest = await rank(db, stmt, [o.content for o in observations], RELATED_LIMIT, recent=RECENT_LIMIT)
    # Round-robin prevents a single common term from filling the whole context.
    matches = {}
    for match in chain.from_iterable(zip_longest(*rankings)):
        if match is None:
            continue
        row = match[2]
        matches[row.id] = row.entry()
        if len(matches) == RELATED_LIMIT:
            break
    matches.update((entry.id, entry) for entry in latest)
    return list(matches.values())


def unit(vector):
    norm = math.hypot(*vector)
    if not norm or not math.isfinite(norm):
        raise ValueError("Expected a finite nonzero embedding")
    return [x / norm for x in vector]


async def embed(model, texts):
    async with asyncio.timeout(EMBED_TIMEOUT_SECONDS):
        vectors = await model.embed(texts)
    if len(vectors) != len(texts) or len({len(v) for v in vectors}) != 1:
        raise ValueError("Invalid embedding batch")
    return [unit(v) for v in vectors]


async def refresh(model):
    """Release the read connection while generating a bounded batch."""
    stmt = select(MemoryRecord.id, MemoryRecord.revision, MemoryRecord.content).where(
        MemoryRecord.model.is_distinct_from(model.model_id),
        MemoryRecord.expires_at.is_(None) | (MemoryRecord.expires_at > now()),
    )
    async with orm.get_session() as db:
        rows = (await db.execute(stmt.order_by(MemoryRecord.updated_at, MemoryRecord.id).limit(INDEX_BATCH_SIZE))).all()
    if not rows:
        return
    vectors = await embed(model, [row.content for row in rows])
    async with orm.get_session() as db, db.begin():
        stmt = (
            update(MemoryRecord.__table__)
            .where(MemoryRecord.id == bindparam("entry_id"), MemoryRecord.revision == bindparam("expected_revision"))
            .values(model=model.model_id, vector=bindparam("embedding"))
        )
        await db.execute(
            stmt,
            [
                dict(entry_id=row.id, expected_revision=row.revision, embedding=vector)
                for row, vector in zip(rows, vectors, strict=True)
            ],
            bind_arguments={"mapper": MemoryRecord},
        )


async def search(scope, query, mode, limit, model):
    query = require_text(query).strip()
    stmt = (
        visible(scope).options(defer(MemoryRecord.evidence)).order_by(MemoryRecord.updated_at.desc(), MemoryRecord.id)
    )
    if limit < 1 or mode not in ("keyword", "semantic", "hybrid", "fulltext"):
        raise ValueError("Invalid search mode or limit")
    vector = None
    if mode in ("semantic", "hybrid"):
        if model is None:
            raise RuntimeError("Configure an embedding model before vector search")
        try:
            (vector,) = await embed(model, [query])
        except (TimeoutError, OSError, RuntimeError) as error:
            if mode == "semantic":
                raise
            logger.warning("Hybrid search fell back to keywords: {}", type(error).__name__)
    async with orm.get_session() as db:
        pg = db.get_bind(mapper=MemoryRecord).dialect.name == "postgresql"
        if mode == "fulltext":
            if not pg:
                raise RuntimeError("Full text search requires PostgreSQL")
            document = func.to_tsvector("simple", MemoryRecord.content)
            search_query = func.plainto_tsquery("simple", query)
            ranked = (
                stmt.where(document.bool_op("@@")(search_query))
                .order_by(None)
                .order_by(func.ts_rank(document, search_query).desc(), MemoryRecord.updated_at.desc(), MemoryRecord.id)
            )
            return [i.entry() for i in await db.scalars(ranked.limit(limit))]
        if vector:
            stmt = stmt.options(undefer(MemoryRecord.vector))
        elif pg:
            words = set(terms(fold(query))) | {fold(query)}
            if all(len(w) >= 3 for w in words):
                hashes = sorted({grams(w)[0] for w in words})
                stmt = stmt.where(
                    MemoryRecord.grams.is_(None) | MemoryRecord.grams.cast(ARRAY(SmallInteger)).overlap(hashes)
                )
        if mode == "semantic":
            stmt = stmt.where(MemoryRecord.model == model.model_id)
        window = max(64, 4 * limit) if vector and mode == "hybrid" else limit
        rankings, _ = await rank(
            db,
            stmt,
            [] if mode == "semantic" else [query],
            window,
            vector=vector,
            model_id=model.model_id if vector else None,
        )
    if len(rankings) == 1:
        return [row.entry() for _, _, row in rankings[0]]
    scores = defaultdict(float)
    matches = {}
    for ranking in rankings:
        for index, (_, position, row) in enumerate(ranking, 1):
            scores[position] += 1 / (60 + index)
            matches[position] = row
    best = sorted(matches, key=lambda pos: (scores[pos], pos), reverse=True)
    return [matches[pos].entry() for pos in best[:limit]]
