"""Durable index changes. Only references, never document content, enter the queue."""

from __future__ import annotations

import nonebot_plugin_orm as orm
from sqlalchemy import select

from .._utils import db_utc, new_id, utc_now
from ..exceptions import RevisionConflictError
from ..scope import MemoryScope
from ..storage.models import EntryRow, IndexStateRow, JobRow, ScopeRow
from ..tasks import enqueue
from . import IndexDocument, IndexPartition


def queue_change(session, memory, event, scope_id, *, erasure_id=None, isolated=()):
    for name in memory._writers:
        source = {
            "scope_id": scope_id,
            "backend": name,
            "revision": event.revision,
            "generation": event.generation,
            "kind": event.event_type,
            "object_id": event.object_id,
            "isolated": list(isolated),
        }
        purge = event.event_type != "entry.changed"
        if erasure_id:
            source.update(erasure_id=erasure_id, receipt=f"index:{name}")
        enqueue(
            session,
            memory,
            "index_erase" if purge else "index",
            f"{scope_id}:{name}:{event.revision}",
            source,
            policy="index:1",
        )


def partition(scope, state):
    return IndexPartition(
        scope.scope_id,
        MemoryScope(scope.namespace, scope.key),
        state.generation,
        state.model_id,
    )


def document(row):
    return IndexDocument(
        row.entry_id,
        row.revision,
        row.generation,
        row.memory_key,
        row.topic,
        row.category,
        row.content,
        db_utc(row.observed_at),
        db_utc(row.expires_at) if row.expires_at else None,
    )


async def lock_scope(session, memory, source):
    scope = await session.get(ScopeRow, source["scope_id"], with_for_update=True)
    if scope is None or scope.deployment != memory.config.memory_namespace:
        raise RevisionConflictError("index scope is unavailable")
    return scope


async def active(session, scope_id, name):
    return await session.scalar(
        select(IndexStateRow).where(
            IndexStateRow.scope_id == scope_id,
            IndexStateRow.backend == name,
            IndexStateRow.status == "active",
        )
    )


async def _advance(session, state, revision):
    # Completions serialize on the scope lock. Never jump over a missing/failed job.
    if revision != state.applied_revision + 1:
        return
    state.applied_revision = revision
    while True:
        keys = [
            f"{state.scope_id}:{state.backend}:{n}"
            for n in range(state.applied_revision + 1, state.applied_revision + 129)
        ]
        done = set(
            await session.scalars(
                select(JobRow.dedupe_key).where(
                    JobRow.domain == "memory",
                    JobRow.kind.in_(("index", "index_erase")),
                    JobRow.dedupe_key.in_(keys),
                    JobRow.state == "succeeded",
                )
            )
        )
        for key in keys:
            if key not in done:
                return
            state.applied_revision += 1


async def prepare(memory, lease):
    source = lease.source
    name, revision = source["backend"], source["revision"]
    writer = memory._writers[name]
    async with orm.get_session() as session, session.begin():
        scope = await lock_scope(session, memory, source)
        state = await active(session, scope.scope_id, name)
        if state is None:
            state = IndexStateRow(
                id=new_id(),
                scope_id=scope.scope_id,
                backend=name,
                generation=1,
                model_id=writer.model_id,
                status="active",
                applied_revision=0,
            )
            session.add(state)
        target = partition(scope, state)
        if revision > scope.revision:
            raise RevisionConflictError("future index revision")
        doc = None
        if (
            lease.kind == "index"
            and scope.generation == source["generation"]
            and state.applied_revision < revision
            and state.model_id == writer.model_id
        ):
            row = await session.scalar(
                select(EntryRow).where(
                    EntryRow.entry_id == source["object_id"],
                    EntryRow.scope_id == scope.scope_id,
                    EntryRow.generation == scope.generation,
                    EntryRow.status == "active",
                    EntryRow.expires_at.is_(None) | (EntryRow.expires_at > utc_now()),
                )
            )
            if row:
                doc = document(row)
    if lease.kind == "index_erase":
        ids = None if source["kind"] == "scope.cleared" else (source["object_id"], *source["isolated"])
        await writer.erase(target.scope_id, revision=revision, entry_ids=ids)
    elif target.model_id != writer.model_id:
        raise RevisionConflictError("index model changed; rebuild required")
    elif doc:
        await writer.write(target, revision=revision, documents=(doc,))

    async def apply(session):
        scope = await lock_scope(session, memory, source)
        current = await active(session, scope.scope_id, name)
        if current and current.generation == target.generation:
            await _advance(session, current, revision)
        elif not current or current.applied_revision < revision:
            raise RuntimeError("index partition changed during delivery")
        return {"revision": revision, "backend": name}

    return apply
