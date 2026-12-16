"""Erasure operations for the Memory object."""

from __future__ import annotations

from datetime import timedelta

import nonebot_plugin_orm as orm
from sqlalchemy import select

from .._utils import db_utc, keyed_digest, new_id, utc_now
from ..exceptions import RevisionConflictError
from ..scope import MemoryAccess, MemoryScope
from ..storage.idempotency import WriteRequest
from ..storage.isolation import isolate
from ..storage.models import EntryRow, ErasureRow, ScopeRow
from ..storage.receipts import register_erasure
from ..storage.scopes import lock_scope
from ..tasks import enqueue
from ..types import ErasureReceipt, ErasureStatus


def _receipt(previous):
    return ErasureReceipt(previous["erasure_id"], True, tuple(previous["job_ids"]))


def _schedule(
    session,
    memory,
    access,
    scope,
    *,
    target_id,
    generation,
    request: WriteRequest,
    key_digest=None,
    isolated=(),
):
    now, erasure_id = utc_now(), new_id()
    register_erasure(
        session,
        memory,
        access,
        scope,
        target_id=target_id,
        generation=generation,
        erasure_id=erasure_id,
        cutoff=now,
        key_digest=key_digest,
        isolated=isolated,
    )
    job_id = enqueue(
        session,
        memory,
        "erasure",
        erasure_id,
        {"erasure_id": erasure_id},
        policy=access.policy_version,
        run_at=now,
    )
    result = ErasureReceipt(erasure_id, True, (job_id,))
    request.save(session, {"erasure_id": erasure_id, "job_ids": [job_id]})
    return result


async def erase_entry(
    memory,
    access: MemoryAccess,
    scope: MemoryScope,
    *,
    entry_id: str,
    request_id: str,
    expected_revision: int | None,
) -> ErasureReceipt:
    async with orm.get_session() as session, session.begin():
        scope_row = await lock_scope(session, memory.config.memory_namespace, scope)
        request = WriteRequest(
            memory,
            access,
            "forget",
            request_id,
            target=[entry_id],
            body=[expected_revision],
        )
        previous = await request.lookup(session)
        if previous is not None:
            result = _receipt(previous)
        else:
            entry = (
                await session.execute(
                    select(EntryRow)
                    .where(
                        EntryRow.entry_id == entry_id,
                        EntryRow.scope_id == scope_row.scope_id,
                    )
                    .with_for_update()
                )
            ).scalar_one()
            if entry.generation != scope_row.generation or entry.status != "active":
                raise RevisionConflictError("entry is no longer current")
            if expected_revision is not None and entry.revision != expected_revision:
                raise RevisionConflictError("entry revision changed")
            key_digest = keyed_digest(memory._key, [entry.memory_key])
            isolated = await isolate(session, entry)
            entry.status = "forgotten"
            entry.memory_key = None
            entry.topic = ""
            entry.content = ""
            entry.revision += 1
            scope_row.revision += 1
            result = _schedule(
                session,
                memory,
                access,
                scope_row,
                target_id=entry_id,
                generation=scope_row.generation,
                request=request,
                key_digest=key_digest,
                isolated=isolated,
            )
    await memory._authorize(access, "forget", scope, write=True)
    return result


async def status(memory, access: MemoryAccess, *, erasure_id: str) -> ErasureStatus:
    async with orm.get_session() as session:
        row = (
            await session.execute(
                select(ErasureRow, ScopeRow)
                .join(ScopeRow, ErasureRow.scope_id == ScopeRow.scope_id)
                .where(
                    ErasureRow.erasure_id == erasure_id,
                    ScopeRow.deployment == memory.config.memory_namespace,
                )
            )
        ).first()
        if row is None:
            raise ValueError("erasure does not exist")
        erasure, scope = row
        target = MemoryScope(scope.namespace, scope.key)
        state, receipts = erasure.state, dict(erasure.backend_receipts)
        days = memory.config.memory_retention.backup_days
        backup_until = db_utc(erasure.cutoff) + timedelta(days=days) if days else None
    await memory._authorize(access, "get_erasure_status", target)
    return ErasureStatus(
        erasure_id,
        state,
        tuple(k for k, v in receipts.items() if v == "pending"),
        tuple(k for k, v in receipts.items() if v == "failed"),
        backup_until,
    )


async def erase_scope(
    memory,
    access: MemoryAccess,
    *,
    target: MemoryScope,
    expected_generation: int,
    request_id: str,
) -> ErasureReceipt:
    async with orm.get_session() as session, session.begin():
        scope = await lock_scope(session, memory.config.memory_namespace, target)

        request = WriteRequest(
            memory,
            access,
            "clear_scope",
            request_id,
            target=[target.namespace, target.key],
            body=[expected_generation],
        )
        previous = await request.lookup(session)
        if previous is not None:
            result = _receipt(previous)
        else:
            if scope.generation != expected_generation:
                raise RevisionConflictError("scope generation changed")
            old_generation = scope.generation
            scope.generation += 1
            scope.revision += 1
            result = _schedule(
                session,
                memory,
                access,
                scope,
                target_id="scope",
                generation=old_generation,
                request=request,
            )
    await memory._authorize(access, "clear_scope", target, write=True)
    return result
