"""Persistent dialogue increments and bounded, recoverable claims."""

from dataclasses import dataclass
from datetime import UTC, timedelta

import nonebot_plugin_orm as orm
from sqlalchemy import delete, func, select, tuple_

from ..config import BATCH_SIZE, MAX_TURN_CHARS, MODEL_TIMEOUT_SECONDS, POLL_SECONDS
from ..exceptions import ConflictError
from ..types import require_text
from . import write
from .entries import apply_decision, fingerprint
from .models import Conversation, MemoryCandidate, MemoryRecord, Turn, now, uid


async def record(scope, conversation, user, assistant, instructions, turn_id, days):
    if not days:
        raise ValueError("Set memory_turn_retention_days before recording")
    require_text(conversation)
    require_text(user)
    if len(user) + len(assistant) > MAX_TURN_CHARS:
        raise ValueError(f"A turn exceeds the extraction window ({MAX_TURN_CHARS} characters)")
    async with write(scope) as (db, _):
        if turn_id is not None:
            old = await db.scalar(
                select(Turn).where(
                    Turn.scope == scope, Turn.conversation == conversation, Turn.turn_id == require_text(turn_id)
                )
            )
            if old:
                original = old.original_digest or Turn.digest(old.user, old.assistant, old.instructions)
                if original != Turn.digest(user, assistant, instructions):
                    raise ConflictError("Turn ID was reused with different input")
                return
        if not await db.get(Conversation, (scope, conversation), with_for_update=True):
            db.add(Conversation(scope=scope, conversation=conversation))
        db.add(
            Turn(
                scope=scope,
                conversation=conversation,
                turn_id=turn_id or uid(),
                user=user,
                assistant=assistant,
                instructions=instructions,
                expires_at=now() + timedelta(days=days),
            )
        )


async def pending(config):
    stamp = now()
    stmt = (
        select(Conversation.scope, Conversation.conversation)
        .join(Turn, (Conversation.scope == Turn.scope) & (Conversation.conversation == Turn.conversation))
        .where(
            Conversation.available <= stamp,
            (Turn.retry_at.is_(None) | (Turn.retry_at <= stamp)),
            ~Turn.processed,
            Turn.expires_at > stamp,
        )
        .group_by(Conversation.scope, Conversation.conversation)
        .having(
            (func.count() >= config.memory_extraction_threshold)
            | (func.max(Turn.created_at) <= stamp - timedelta(seconds=config.memory_extraction_interval))
        )
        .order_by(func.min(Turn.created_at))
        .limit(BATCH_SIZE)
    )
    async with orm.get_session() as db:
        return (await db.execute(stmt)).all()


@dataclass(slots=True)
class Batch:
    scope: str
    conversation: str
    revision: int
    token: str
    turns: list[dict]
    revocations: list[str]


async def claim(scope, conversation, manual):
    require_text(conversation)
    async with write(scope) as (db, space):
        dialog = await db.get(Conversation, (scope, conversation), with_for_update=True)
        if not dialog:
            return None
        stamp = now()
        if dialog.claim and dialog.available.replace(tzinfo=UTC) > stamp:
            raise ConflictError("Conversation is already being processed")
        stmt = (
            select(Turn)
            .where(Turn.scope == scope, Turn.conversation == conversation, ~Turn.processed, Turn.expires_at > stamp)
            .order_by(Turn.retry_at.asc().nulls_first(), Turn.created_at, Turn.id)
            .limit(BATCH_SIZE)
        )
        if not manual:
            stmt = stmt.where(Turn.retry_at.is_(None) | (Turn.retry_at <= stamp))
        turns = []
        revocations = []
        size = 0
        for row in await db.scalars(stmt):
            size += len(row.user) + len(row.assistant)
            if turns and (
                size > MAX_TURN_CHARS
                or row.instructions != turns[0]["instructions"]
                or row.failures
                or row.revocations != revocations
            ):
                break
            revocations = row.revocations
            turns.append(dict(turn_id=row.id, user=row.user, assistant=row.assistant, instructions=row.instructions))
            if row.failures:
                break
        if not turns:
            return None
        dialog.claim = uid()
        dialog.available = stamp + timedelta(seconds=2 * MODEL_TIMEOUT_SECONDS + 60)
        return Batch(scope, conversation, space.revision, dialog.claim, turns, revocations)


async def failed(batch, *, conflict=False):
    async with write(batch.scope) as (db, _):
        dialog = await db.get(Conversation, (batch.scope, batch.conversation))
        if dialog and dialog.claim == batch.token:
            dialog.claim = None
            dialog.available = now()
            if not conflict:
                ids = [turn["turn_id"] for turn in batch.turns]
                for turn in await db.scalars(select(Turn).where(Turn.id.in_(ids))):
                    turn.failures += 1
                    delay = min(900, POLL_SECONDS * 2 ** min(turn.failures, 5))
                    turn.retry_at = now() + timedelta(seconds=delay)


async def commit(batch, decisions, evidence, manual_review):
    async with write(batch.scope) as (db, space):
        dialog = await db.get(Conversation, (batch.scope, batch.conversation))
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
        review_until = min(t.expires_at for t in turns) if manual_review else None
        for decision in decisions:
            if decision.action == "skip":
                continue
            refs = [evidence[i] for i in decision.candidate_ids]
            if batch.revocations and fingerprint(decision.content) in batch.revocations:
                continue
            await apply_decision(db, space, decision, refs, review_until)
        for turn in turns:
            turn.processed = True
            turn.revocations = []
            turn.retry_at = None
            turn.failures = 0
        dialog.claim = None
        dialog.available = now()


async def cleanup():
    async with orm.get_session() as db, db.begin():
        for table in (Turn, MemoryCandidate, MemoryRecord):
            await db.execute(delete(table).where(table.expires_at <= now()))
        # Lock idle dialogs before deletion so recording cannot strand a new turn.
        idle = (
            select(Conversation)
            .where(
                ~select(Turn.id)
                .where(Turn.scope == Conversation.scope, Turn.conversation == Conversation.conversation)
                .exists(),
                Conversation.available <= now(),
            )
            .with_for_update(skip_locked=True)
        )
        keys = [(d.scope, d.conversation) for d in await db.scalars(idle.limit(256))]
        if keys:
            await db.execute(
                delete(Conversation)
                .where(
                    tuple_(Conversation.scope, Conversation.conversation).in_(keys),
                    ~select(Turn.id)
                    .where(Turn.scope == Conversation.scope, Turn.conversation == Conversation.conversation)
                    .exists(),
                )
                .execution_options(synchronize_session=False)
            )
