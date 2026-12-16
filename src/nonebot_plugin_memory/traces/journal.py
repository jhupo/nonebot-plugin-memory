"""Record turns and seal traces in the same stream and authorization boundary."""

from __future__ import annotations

from dataclasses import asdict

import nonebot_plugin_orm as orm
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from .._utils import db_utc
from ..exceptions import IdempotencyConflictError, RevisionConflictError
from ..scope import MemoryAccess, MemoryScope
from ..storage.events import EventOrigin
from ..storage.idempotency import WriteRequest
from ..storage.models import ErasureRow, ScopeRow, TraceRow, TurnRow
from ..storage.scopes import lock_scope
from ..traces import TraceReceipt, TurnReceipt
from ..traces.streams import append, seal
from .recording import PreparedTurn


async def append_turn(memory, access: MemoryAccess, prepared: PreparedTurn, *, target: MemoryScope) -> TurnReceipt:
    for attempt in range(2):
        if attempt:
            await memory._authorize(access, "record_turn", target, write=True)
        try:
            async with orm.get_session() as session, session.begin():
                scope = await lock_scope(session, memory.config.memory_namespace, target, create=True)
                result = await _record(session, memory, scope, prepared)
            break
        except IntegrityError:
            if attempt:
                raise
    await memory._authorize(access, "record_turn", target, write=True)
    return result


async def _record(session, memory, scope, prepared: PreparedTurn) -> TurnReceipt:
    cutoff = await session.scalar(
        select(ErasureRow.cutoff)
        .where(
            ErasureRow.scope_id == scope.scope_id,
            ErasureRow.target_id == "scope",
        )
        .order_by(ErasureRow.cutoff.desc())
        .limit(1)
    )
    if cutoff is not None and prepared.observed_at <= db_utc(cutoff):
        raise RevisionConflictError("turn predates scope erasure")
    previous = await prepared.request.lookup(session)
    if previous is not None:
        trace = await session.get(TraceRow, previous["trace_id"])
        if (
            trace is None
            or trace.scope_id != scope.scope_id
            or trace.generation != scope.generation
            or trace.stream_key != prepared.stream_key
        ):
            raise RevisionConflictError("original trace no longer available")
        return TurnReceipt(**previous)

    # The same platform event may arrive again under a new request identifier.
    existing = await session.scalar(
        select(TurnRow).where(
            TurnRow.scope_id == scope.scope_id,
            TurnRow.generation == scope.generation,
            TurnRow.stream_key == prepared.stream_key,
            TurnRow.source_event_id == prepared.turn.source_event_id,
        )
    )
    if existing is None:
        trace = await append(session, memory, scope, prepared)
        result = TurnReceipt(prepared.turn.turn_id, trace.trace_id, trace.revision, False)
    else:
        if existing.source_digest != prepared.source_digest:
            raise IdempotencyConflictError("source event ID reused for different input")
        if prepared.trace_id is not None and prepared.trace_id != existing.trace_id:
            raise RevisionConflictError("source belongs to a different trace")
        result = TurnReceipt(existing.turn_id, existing.trace_id, existing.sequence, True)
    prepared.request.save(session, asdict(result))
    return result


async def close_trace(memory, access: MemoryAccess, *, trace_id: str, reason: str, request_id: str) -> TraceReceipt:
    async with orm.get_session() as session:
        row = (
            await session.execute(
                select(TraceRow, ScopeRow)
                .join(ScopeRow, TraceRow.scope_id == ScopeRow.scope_id)
                .where(
                    TraceRow.trace_id == trace_id,
                    ScopeRow.deployment == memory.config.memory_namespace,
                )
            )
        ).first()
        if row is None:
            raise ValueError("trace does not exist")
        target = MemoryScope(row[1].namespace, row[1].key)
    await memory._authorize(access, "seal_trace", target, write=True)
    async with orm.get_session() as session, session.begin():
        scope = await lock_scope(session, memory.config.memory_namespace, target)
        trace = (
            await session.execute(
                select(TraceRow)
                .where(
                    TraceRow.trace_id == trace_id,
                    TraceRow.scope_id == scope.scope_id,
                )
                .with_for_update()
            )
        ).scalar_one()
        if trace.generation != scope.generation or trace.stream_key != access._stream_key(memory._key):
            raise RevisionConflictError("trace is no longer available to this audience")
        request = WriteRequest(memory, access, "seal_trace", request_id, target=[trace_id], body=[reason])
        previous = await request.lookup(session)
        if previous:
            result = TraceReceipt(
                trace_id,
                previous["revision"],
                "sealed",
                tuple(previous["job_ids"]),
            )
        else:
            job_ids = await seal(
                session,
                memory,
                scope,
                trace,
                reason,
                EventOrigin.from_access(memory, access),
            )
            result = TraceReceipt(trace_id, trace.revision, "sealed", tuple(job_ids))
            request.save(session, {"revision": trace.revision, "job_ids": job_ids})
    await memory._authorize(access, "seal_trace", target, write=True)
    return result
