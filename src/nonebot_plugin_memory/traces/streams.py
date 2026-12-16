"""Serialize append and seal by locking scope, then current stream and trace."""

from dataclasses import asdict
from datetime import timedelta

import nonebot_plugin_orm as orm
from sqlalchemy import select

from .._utils import keyed_digest, new_id, utc_now
from ..distillation.prompts import PROMPT_VERSION
from ..exceptions import RevisionConflictError
from ..storage.events import EventOrigin, add_event
from ..storage.models import ScopeRow, StreamRow, TraceRow, TurnRow
from ..tasks import enqueue
from .recording import PreparedTurn


async def current_stream(session, scope, key):
    return await session.scalar(
        select(StreamRow)
        .where(
            StreamRow.scope_id == scope.scope_id,
            StreamRow.generation == scope.generation,
            StreamRow.stream_key == key,
        )
        .with_for_update()
    )


async def append(session, memory, scope, prepared: PreparedTurn):
    turn, stream_key, trace_id = prepared.turn, prepared.stream_key, prepared.trace_id
    stream = await current_stream(session, scope, stream_key)
    if stream is None:
        stream = StreamRow(
            stream_id=new_id(),
            scope_id=scope.scope_id,
            generation=scope.generation,
            stream_key=stream_key,
            revision=0,
        )
        session.add(stream)
    if trace_id is not None and trace_id != stream.open_trace_id:
        raise RevisionConflictError("trace is not the current open trace")
    if stream.open_trace_id:
        trace = await session.get(TraceRow, stream.open_trace_id, with_for_update=True)
        if (
            not trace
            or trace.status != "open"
            or trace.generation != scope.generation
            or trace.scope_id != scope.scope_id
            or trace.stream_key != stream_key
        ):
            raise RevisionConflictError("open trace changed")
    else:
        previous = await session.scalar(
            select(TraceRow.trace_id)
            .where(
                TraceRow.scope_id == scope.scope_id,
                TraceRow.generation == scope.generation,
                TraceRow.stream_key == stream_key,
                TraceRow.status == "sealed",
            )
            .order_by(TraceRow.last_active_at.desc(), TraceRow.trace_id)
            .limit(1)
        )
        trace = TraceRow(
            trace_id=new_id(),
            scope_id=scope.scope_id,
            generation=scope.generation,
            stream_key=stream_key,
            status="open",
            revision=0,
            previous_trace_id=previous,
        )
        session.add(trace)
    trace.revision += 1
    trace.last_active_at = utc_now()
    trace.origin = asdict(prepared.origin)
    await session.flush()
    stream.open_trace_id = trace.trace_id
    stream.revision += 1
    session.add(
        TurnRow(
            turn_id=turn.turn_id,
            trace_id=trace.trace_id,
            sequence=trace.revision,
            source_event_id=turn.source_event_id,
            scope_id=scope.scope_id,
            generation=scope.generation,
            stream_key=stream_key,
            source_digest=prepared.source_digest,
            actor_id=turn.actor_id,
            run_id=turn.run_id,
            role=turn.role,
            audience=list(turn.audience),
            content=prepared.segments,
            metadata_json=prepared.metadata,
            observed_at=prepared.observed_at,
            expires_at=prepared.observed_at + timedelta(days=memory.config.memory_retention.trace_days),
        )
    )
    return trace


async def seal(session, memory, scope, trace, reason, origin):
    stream = await current_stream(session, scope, trace.stream_key)
    if (
        not stream
        or stream.open_trace_id != trace.trace_id
        or trace.status != "open"
        or trace.generation != scope.generation
    ):
        raise RevisionConflictError("trace is not the current open trace")
    trace.status, trace.end_reason, trace.origin = "sealed", reason, None
    stream.open_trace_id = None
    stream.revision += 1
    if origin is None:  # Never schedule a job without a verifiable source grant.
        return []
    add_event(session, memory, origin, scope, "trace.sealed", trace.trace_id)
    if not memory.config.memory_extraction_enabled:
        return []
    jobs = []

    def extract(domain, kind, version, **extra):
        job_id = enqueue(
            session,
            memory,
            kind,
            keyed_digest(
                memory._key,
                [
                    domain,
                    trace.trace_id,
                    trace.revision,
                    version,
                    origin.policy_version,
                ],
            ),
            {
                "trace_id": trace.trace_id,
                "revision": trace.revision,
                "grant_id": origin.grant_id,
                "principal_digest": origin.principal_digest,
                "scope_id": scope.scope_id,
                "generation": scope.generation,
                **extra,
            },
            policy=origin.policy_version,
            domain=domain,
            prompt=version,
        )

        jobs.append(job_id)

    extract("memory", "extract", PROMPT_VERSION)
    if "skill" in memory._extensions.instances:
        from ..skills.distillation.workflow import PROMPT_VERSION as SKILL_PROMPT
        from ..skills.distillation.workflow import extraction_input

        if extra := await extraction_input(session, trace):
            extract("skill", "skill_extract", SKILL_PROMPT, **extra)
    return jobs


async def seal_idle(memory, *, limit=32):
    cutoff = utc_now() - timedelta(minutes=memory.config.memory_idle_timeout_minutes)
    async with orm.get_session() as session:
        candidates = (
            await session.execute(
                select(TraceRow.trace_id, TraceRow.scope_id, TraceRow.revision)
                .join(ScopeRow, ScopeRow.scope_id == TraceRow.scope_id)
                .where(
                    ScopeRow.deployment == memory.config.memory_namespace,
                    TraceRow.generation == ScopeRow.generation,
                    TraceRow.status == "open",
                    TraceRow.last_active_at <= cutoff,
                )
                .order_by(TraceRow.last_active_at)
                .limit(limit)
            )
        ).all()
    count = 0
    for trace_id, scope_id, revision in candidates:
        async with orm.get_session() as session, session.begin():
            scope = await session.get(ScopeRow, scope_id, with_for_update=True)
            if not scope or scope.deployment != memory.config.memory_namespace:
                continue
            trace = await session.scalar(
                select(TraceRow)
                .where(
                    TraceRow.trace_id == trace_id,
                    TraceRow.scope_id == scope_id,
                    TraceRow.revision == revision,
                    TraceRow.status == "open",
                    TraceRow.generation == scope.generation,
                    TraceRow.last_active_at <= cutoff,
                )
                .with_for_update()
            )
            if trace:
                await seal(
                    session,
                    memory,
                    scope,
                    trace,
                    "idle",
                    EventOrigin(**trace.origin) if trace.origin else None,
                )
                count += 1
    return count
