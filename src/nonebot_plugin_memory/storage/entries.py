"""Persist memories, evidence and review decisions."""

from binascii import crc_hqx
from collections import defaultdict
from datetime import UTC
from hashlib import sha256
from unicodedata import normalize

import nonebot_plugin_orm as orm
from sqlalchemy import delete, select
from sqlalchemy.orm import load_only

from ..exceptions import ConflictError
from ..types import Candidate, require_text
from . import write
from .models import Conversation, MemoryCandidate, MemoryRecord, Turn, now


def visible(scope):
    return select(MemoryRecord).where(
        MemoryRecord.scope == require_text(scope), MemoryRecord.expires_at.is_(None) | (MemoryRecord.expires_at > now())
    )


async def find(db, scope, entry_id):
    return await db.scalar(visible(scope).where(MemoryRecord.id == entry_id))


def fold(value):
    return normalize("NFKC", value).casefold()


def grams(text):
    return sorted({crc_hqx(text[i : i + 3].encode(), 0) - 32768 for i in range(len(text) - 2)})


async def save(db, space, content, *, item=None, key=None, evidence=()):
    if item is None and key is not None:
        item = await db.scalar(
            select(MemoryRecord).where(MemoryRecord.scope == space.scope, MemoryRecord.key == require_text(key))
        )
        if item and item.expires_at and item.expires_at.replace(tzinfo=UTC) <= now():
            await db.delete(item)
            await db.flush()
            item = None
    if item is None:
        item = MemoryRecord(scope=space.scope, key=key, evidence=[])
        db.add(item)
    elif item.content == content:
        if evidence:
            item.evidence = [*item.evidence, *evidence]
        return item.entry()
    else:
        item.revision += 1
        item.updated_at = now()
    item.content = require_text(content)
    item.grams = grams(fold(f"{item.key or ''} {content}"))
    item.model = item.vector = None
    item.evidence = [*item.evidence, *evidence]
    space.revision += 1
    await db.flush()
    return item.entry()


def fingerprint(text: str) -> str:
    return sha256(fold(text.strip()).encode()).hexdigest()


def overlaps(left, right):
    return left["role"] == right["role"] and left["start"] < right["end"] and right["start"] < left["end"]


async def forget(scope, entry_id):
    async with write(scope) as (db, space):
        item = await find(db, scope, entry_id)
        if item is None:
            return False
        await db.delete(item)
        space.revision += 1
        revoked = {fingerprint(item.content)}
        sources = defaultdict(list)
        for ref in item.evidence:
            sources[ref["turn"]].append(ref)
        for turn in await db.scalars(select(Turn).where(Turn.scope == scope, Turn.id.in_(sources.keys()))):
            if not turn.original_digest:
                turn.original_digest = Turn.digest(turn.user, turn.assistant, turn.instructions)
            for ref in sources[turn.id]:
                role, start, end = ref["role"], ref["start"], ref["end"]
                text = getattr(turn, role)
                revoked.add(fingerprint(text[start:end]))
                # Keep offsets stable for unrelated evidence from the same turn.
                setattr(turn, role, text[:start] + " " * (end - start) + text[end:])
        pending = select(Turn).options(load_only(Turn.revocations)).where(Turn.scope == scope, ~Turn.processed)
        for turn in await db.scalars(pending):
            turn.revocations = sorted(revoked.union(turn.revocations))
        for suggestion in await db.scalars(select(MemoryCandidate).where(MemoryCandidate.scope == scope)):
            if (
                suggestion.target == entry_id
                or fingerprint(suggestion.content) in revoked
                or any(overlaps(a, b) for a in suggestion.evidence for b in sources.get(a["turn"], ()))
            ):
                await db.delete(suggestion)
        return True


async def clear(scope):
    async with write(scope) as (db, space):
        space.revision += 1
        for table in (MemoryCandidate, Turn, Conversation, MemoryRecord):
            await db.execute(delete(table).where(table.scope == scope))


async def apply_decision(db, space, decision, refs, review_until):
    target = None
    if decision.target_id:
        target = await find(db, space.scope, decision.target_id)
        if not target:
            raise ConflictError("Target expired")
    else:
        existing = await db.scalar(visible(space.scope).where(MemoryRecord.content == decision.content))
        if existing:
            return await save(db, space, decision.content, item=existing, evidence=refs)
    if review_until:
        db.add(
            MemoryCandidate(
                scope=space.scope,
                content=decision.content,
                target=decision.target_id,
                revision=target.revision if target else None,
                evidence=refs,
                expires_at=review_until,
            )
        )
    else:
        await save(db, space, decision.content, item=target, evidence=refs)


async def candidates(scope):
    async with orm.get_session() as db:
        rows = await db.scalars(
            select(MemoryCandidate).where(
                MemoryCandidate.scope == require_text(scope), MemoryCandidate.expires_at > now()
            )
        )
        return [Candidate(r.id, r.content, r.target) for r in rows]


async def review(scope, candidate_id, accept):
    async with write(scope) as (db, space):
        row = await db.scalar(
            select(MemoryCandidate)
            .where(
                MemoryCandidate.id == candidate_id, MemoryCandidate.scope == scope, MemoryCandidate.expires_at > now()
            )
            .with_for_update()
        )
        if not row:
            raise LookupError("Unknown suggestion")
        await db.delete(row)
        if not accept:
            return None
        target = None
        if row.target:
            target = await find(db, scope, row.target)
            if not target or target.revision != row.revision:
                raise ConflictError("Target changed since review")
        else:
            target = await db.scalar(visible(scope).where(MemoryRecord.content == row.content))
        return await save(db, space, row.content, item=target, evidence=row.evidence)


async def get(scope, entry_id):
    async with orm.get_session() as db:
        row = await find(db, scope, entry_id)
        return row.entry() if row else None


async def store(scope, content, *, key=None, entry_id=None):
    async with write(scope) as (db, space):
        item = None
        if entry_id is not None:
            item = await find(db, scope, entry_id)
            if not item:
                raise LookupError("Unknown memory")
        return await save(db, space, content, key=key, item=item)


async def recent(scope, limit):
    async with orm.get_session() as db:
        rows = await db.scalars(visible(scope).order_by(MemoryRecord.updated_at.desc(), MemoryRecord.id).limit(limit))
        return [row.entry() for row in rows]
