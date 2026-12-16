"""Build off the read path, replay concurrent changes and swap under the scope lock."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from sqlalchemy import func, select

from .._utils import keyed_digest, new_id, utc_now
from ..exceptions import RevisionConflictError
from ..scope import MemoryAccess, MemoryScope
from ..storage.models import EntryRow, EventRow, IndexStateRow, JobRow
from ..storage.scopes import lock_scope as lock_target
from ..tasks import JobLease, enqueue, job_query
from . import IndexPartition, IndexWriter
from .changes import active, document, lock_scope, partition

if TYPE_CHECKING:
    from ..memory import Memory


async def request(memory, access: MemoryAccess, *, target: MemoryScope, backend: str, request_id: str) -> str:
    writer = memory._writers[backend]
    key = keyed_digest(
        memory._key,
        [
            memory.config.memory_namespace,
            access.principal_id,
            target,
            backend,
            request_id,
        ],
    )
    async with orm.get_session() as session, session.begin():
        scope = await lock_target(session, memory.config.memory_namespace, target)
        previous = await session.scalar(job_query(memory, "index_build", key))
        if previous:
            if previous.source["generation"] != scope.generation or previous.source["model_id"] != writer.model_id:
                raise RevisionConflictError("rebuild target changed")
            return previous.job_id
        latest = await session.scalar(
            select(func.max(IndexStateRow.generation)).where(
                IndexStateRow.scope_id == scope.scope_id,
                IndexStateRow.backend == backend,
            )
        )
        generation = max(1, latest or 0) + 1
        state = IndexStateRow(
            id=new_id(),
            scope_id=scope.scope_id,
            backend=backend,
            generation=generation,
            model_id=writer.model_id,
            applied_revision=0,
            status="building",
        )
        session.add(state)
        return enqueue(
            session,
            memory,
            "index_build",
            key,
            {
                "backend": backend,
                "scope_id": scope.scope_id,
                "generation": scope.generation,
                "snapshot": scope.revision,
                "state_id": state.id,
                "grant_id": access.grant_id,
                "principal_digest": keyed_digest(memory._key, [access.principal_id]),
                "model_id": writer.model_id,
            },
            policy=access.policy_version,
        )


async def prepare(memory, lease):
    source = lease.source
    name = source["backend"]
    writer = memory._writers[name]
    async with orm.get_session() as session:
        scope = await lock_scope(session, memory, source)
        state = await session.get(IndexStateRow, source["state_id"])
        if not state or state.scope_id != scope.scope_id or state.backend != name:
            raise RevisionConflictError("index partition no longer exists")
        target = partition(scope, state)
    if lease.kind == "index_retire":
        if state.status != "retiring":
            raise RevisionConflictError("cannot retire a live index")
        await writer.retire(target)

        async def retired(session):
            old = await session.get(IndexStateRow, state.id, with_for_update=True)
            if old and old.status == "retiring":
                old.status = "retired"
            return {"retired": target.generation}

        return retired
    if state.status != "building" or scope.generation != source["generation"] or target.model_id != writer.model_id:
        raise RevisionConflictError("stale rebuild")
    return await IndexRebuild(memory, writer, lease, target).prepare()


@dataclass(frozen=True, slots=True)
class IndexRebuild:
    """One staged partition: copy, catch up, verify, then atomically publish."""

    memory: Memory
    writer: IndexWriter
    lease: JobLease
    target: IndexPartition

    async def _authorize(self) -> MemoryAccess:
        return await self.lease.authorize(self.memory, "rebuild_index", self.target.scope, write=True)

    async def _copy(self, revision: int, after: int | None = None) -> None:
        target, source = self.target, self.lease.source
        cursor = ""
        while True:
            await self._authorize()
            async with orm.get_session() as session:
                stmt = select(EntryRow).where(
                    EntryRow.scope_id == target.scope_id,
                    EntryRow.generation == source["generation"],
                    EntryRow.entry_id > cursor,
                    EntryRow.status == "active",
                    EntryRow.expires_at.is_(None) | (EntryRow.expires_at > utc_now()),
                )
                if after is not None:
                    stmt = stmt.where(
                        EntryRow.entry_id.in_(
                            select(EventRow.object_id).where(
                                EventRow.scope_id == target.scope_id,
                                EventRow.kind == "entry.changed",
                                EventRow.revision > after,
                                EventRow.revision <= revision,
                            )
                        )
                    )
                rows = (await session.scalars(stmt.order_by(EntryRow.entry_id).limit(128))).all()
                docs = tuple(document(row) for row in rows)
            if not docs:
                return
            await self.writer.write(target, revision=revision, documents=docs)
            cursor = docs[-1].entry_id

    async def prepare(self):
        memory, source, target = self.memory, self.lease.source, self.target
        name = source["backend"]
        watermark = source["snapshot"]
        await self._copy(watermark)
        while True:
            async with orm.get_session() as session:
                latest = await lock_scope(session, memory, source)
                if latest.generation != source["generation"]:
                    raise RevisionConflictError("scope cleared during rebuild")
                current = latest.revision
            if current == watermark:
                break
            await self._copy(current, after=watermark)
            watermark = current
        if not await self.writer.verify(target, revision=watermark):
            raise RuntimeError("index visibility validation failed")
        access = await self._authorize()

        async def apply(session):
            latest = await lock_scope(session, memory, source)
            staged = await session.get(IndexStateRow, source["state_id"], with_for_update=True)
            old = await active(session, target.scope_id, name)
            if (
                access.expires_at <= utc_now()
                or latest.generation != source["generation"]
                or not staged
                or staged.status != "building"
                or (old and old.generation >= target.generation)
            ):
                raise RevisionConflictError("rebuild superseded")
            if latest.revision != watermark:
                raise RuntimeError("index changed during verification; replay again")
            # A deletion fence must have reached every partition before publication.
            pending = await session.scalar(
                select(JobRow.job_id)
                .where(
                    JobRow.kind == "index_erase",
                    JobRow.domain == "memory",
                    JobRow.state != "succeeded",
                    JobRow.dedupe_key.startswith(f"{target.scope_id}:{name}:", autoescape=True),
                )
                .limit(1)
            )
            if pending:
                raise RuntimeError("index deletion not acknowledged")
            if old:
                retire(session, memory, old)
            staged.status, staged.applied_revision = "active", watermark
            return {"revision": watermark, "generation": target.generation}

        return apply


def retire(session, memory, state):
    state.status = "retiring"
    enqueue(
        session,
        memory,
        "index_retire",
        state.id,
        {"scope_id": state.scope_id, "backend": state.backend, "state_id": state.id},
        policy="index:1",
    )
