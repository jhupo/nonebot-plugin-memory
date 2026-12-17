"""Persistent dialogue increments and bounded, recoverable claims."""

from dataclasses import dataclass
from datetime import timedelta

import nonebot_plugin_orm as orm
from sqlalchemy import delete, func, select, tuple_

from ..exceptions import ConflictError
from .entries import required, write
from .models import Dialog, Item, Suggestion, Turn, now, uid


async def record(scope, conversation, user, assistant, instructions, turn_id, days):
    if not days:
        raise ValueError("Set memory_turn_retention_days before recording")
    required(conversation)
    required(user)
    if len(user) + len(assistant) > 48000:
        raise ValueError("A turn exceeds the extraction window (48000 characters)")
    async with write(scope) as (db, _):
        if turn_id is not None:
            old = await db.scalar(
                select(Turn).where(
                    Turn.scope == scope, Turn.conversation == conversation, Turn.turn_id == required(turn_id)
                )
            )
            if old:
                if (old.user, old.assistant, old.instructions) != (user, assistant, instructions):
                    raise ConflictError("Turn ID was reused with different input")
                return
        if not await db.get(Dialog, (scope, conversation), with_for_update=True):
            db.add(Dialog(scope=scope, conversation=conversation))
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
        select(Dialog.scope, Dialog.conversation)
        .join(Turn, (Dialog.scope == Turn.scope) & (Dialog.conversation == Turn.conversation))
        .where(Dialog.available <= stamp, Dialog.failures < 5, ~Turn.processed, Turn.expires_at > stamp)
        .group_by(Dialog.scope, Dialog.conversation)
        .having(
            (func.count() >= config.memory_extraction_threshold)
            | (func.max(Turn.created_at) <= stamp - timedelta(seconds=config.memory_extraction_interval))
        )
        .order_by(func.min(Turn.created_at))
        .limit(32)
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


async def claim(scope, conversation, manual):
    required(conversation)
    async with write(scope) as (db, space):
        dialog = await db.get(Dialog, (scope, conversation), with_for_update=True)
        if not dialog:
            return None
        stamp = now()
        if dialog.available.replace(tzinfo=stamp.tzinfo) > stamp and (dialog.claim or not manual):
            raise ConflictError("Conversation is already being processed")
        stmt = (
            select(Turn)
            .where(Turn.scope == scope, Turn.conversation == conversation, ~Turn.processed, Turn.expires_at > stamp)
            .order_by(Turn.created_at, Turn.id)
            .limit(32)
        )
        turns = []
        size = 0
        for row in await db.scalars(stmt):
            size += len(row.user) + len(row.assistant)
            if turns and (size > 48000 or row.instructions != turns[0]["instructions"]):
                break
            turns.append(dict(turn_id=row.id, user=row.user, assistant=row.assistant, instructions=row.instructions))
        if not turns:
            return None
        dialog.claim = uid()
        dialog.available = stamp + timedelta(minutes=4)
        return Batch(scope, conversation, space.revision, dialog.claim, turns)


async def failed(batch, *, conflict=False):
    async with write(batch.scope) as (db, _):
        dialog = await db.get(Dialog, (batch.scope, batch.conversation))
        if dialog and dialog.claim == batch.token:
            dialog.claim = None
            if not conflict:
                dialog.failures += 1
            dialog.available = now() + timedelta(seconds=0 if conflict else min(900, 30 * 2 ** min(dialog.failures, 5)))


async def cleanup():
    async with orm.get_session() as db, db.begin():
        for table in (Turn, Suggestion, Item):
            await db.execute(delete(table).where(table.expires_at <= now()))
        # Lock idle dialogs before deletion so recording cannot strand a new turn.
        idle = (
            select(Dialog)
            .where(
                ~select(Turn.id).where(Turn.scope == Dialog.scope, Turn.conversation == Dialog.conversation).exists(),
                Dialog.available <= now(),
            )
            .with_for_update(skip_locked=True)
        )
        keys = [(d.scope, d.conversation) for d in await db.scalars(idle.limit(256))]
        if keys:
            await db.execute(
                delete(Dialog)
                .where(
                    tuple_(Dialog.scope, Dialog.conversation).in_(keys),
                    ~select(Turn.id)
                    .where(Turn.scope == Dialog.scope, Turn.conversation == Dialog.conversation)
                    .exists(),
                )
                .execution_options(synchronize_session=False)
            )
