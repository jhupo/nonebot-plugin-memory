"""Learn durable facts without holding a database connection during inference."""

import asyncio
from datetime import UTC

import nonebot_plugin_orm as orm
from nonebot import logger
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from ..exceptions import ConflictError
from ..search import search
from ..storage import conversations
from ..storage.entries import find, required, save, visible, write
from ..storage.models import Dialog, Item, Space, Suggestion, Turn, now
from ..types import Candidate
from .prompts import consolidate, extract


async def related(batch, observations):
    scope = batch.scope
    async with orm.get_session() as db:
        if await db.scalar(select(Space.revision).where(Space.scope == scope)) != batch.revision:
            raise ConflictError("Memory changed before consolidation")
        rows = [r.entry() for r in await db.scalars(visible(scope).order_by(Item.updated_at.desc(), Item.id).limit(16))]
    ranked = await search(scope, " ".join(o.content for o in observations), "keyword", 32, None)
    return list({r.id: r for r in [*ranked, *rows]}.values())


async def commit(batch, decisions, evidence, manual_review):
    async with write(batch.scope) as (db, space):
        dialog = await db.get(Dialog, (batch.scope, batch.conversation))
        if (
            not dialog
            or dialog.claim != batch.token
            or space.revision != batch.revision
            or dialog.available.replace(tzinfo=UTC) <= now()
        ):
            raise ConflictError("Stale extraction batch")
        ids = [t["turn_id"] for t in batch.turns]
        turns = (
            await db.scalars(
                select(Turn).where(Turn.id.in_(ids), Turn.expires_at > now(), ~Turn.processed).with_for_update()
            )
        ).all()
        if len(turns) != len(ids):
            raise ConflictError("Source expired")
        for decision in decisions:
            if decision.action == "skip":
                continue
            target = None
            if decision.target_id:
                target = await find(db, batch.scope, decision.target_id)
                if not target:
                    raise ConflictError("Target expired")
            else:
                existing = await db.scalar(visible(batch.scope).where(Item.content == decision.content))
                if existing:
                    existing.evidence = [*existing.evidence, *(evidence[i] for i in decision.candidate_ids)]
                    continue
            refs = [evidence[i] for i in decision.candidate_ids]
            if manual_review:
                db.add(
                    Suggestion(
                        scope=batch.scope,
                        content=decision.content,
                        target=decision.target_id,
                        revision=target.revision if target else None,
                        evidence=refs,
                        expires_at=min(t.expires_at for t in turns),
                    )
                )
            else:
                await save(db, space, decision.content, item=target, evidence=refs)
        for turn in turns:
            turn.processed = True
        dialog.claim = None
        dialog.available = now()
        dialog.failures = 0


async def process(config, model, scope, conversation, instructions=None, *, manual=False):
    batch = await conversations.claim(scope, conversation, manual)
    if not batch:
        return
    try:
        guidance = [
            s for s in (config.memory_extraction_instructions, batch.turns[0]["instructions"], instructions) if s
        ]
        observations, evidence = await extract(model, batch.turns, guidance)
        decisions = []
        if observations:
            entries = await related(batch, observations)
            decisions = await consolidate(model, observations, entries)
        await commit(batch, decisions, evidence, config.memory_review == "manual")
    except Exception as exc:
        await conversations.failed(batch, conflict=isinstance(exc, ConflictError))
        raise


async def run(config, model):
    while True:
        try:
            for scope, conversation in await conversations.pending(config):
                try:
                    await process(config, model, scope, conversation)
                except Exception as exc:
                    logger.warning("Memory extraction failed: {}", type(exc).__name__)
        except SQLAlchemyError as exc:
            logger.warning("Pending conversations unavailable: {}", type(exc).__name__)
        await asyncio.sleep(30)


async def candidates(scope):
    async with orm.get_session() as db:
        rows = await db.scalars(
            select(Suggestion).where(Suggestion.scope == required(scope), Suggestion.expires_at > now())
        )
        return [Candidate(r.id, r.content, r.target) for r in rows]


async def review(scope, candidate_id, accept):
    async with write(scope) as (db, space):
        row = await db.scalar(
            select(Suggestion)
            .where(Suggestion.id == candidate_id, Suggestion.scope == scope, Suggestion.expires_at > now())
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
            existing = await db.scalar(visible(scope).where(Item.content == row.content))
            if existing:
                return existing.entry()
        return await save(db, space, row.content, item=target, evidence=row.evidence)
