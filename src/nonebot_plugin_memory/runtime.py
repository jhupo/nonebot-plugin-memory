"""Database-backed background work owned by one Memory instance."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import timedelta
from random import uniform
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from nonebot import logger
from sqlalchemy import ColumnElement, or_, tuple_

from ._utils import new_id
from .exceptions import AccessDeniedError, EvidenceError, RevisionConflictError
from .storage.erasure import scrub
from .storage.models import JobRow
from .storage.receipts import acknowledge
from .tasks import PRIORITY, claim, db_time, finish, release, renew, retry
from .tasks.expiry import expire

if TYPE_CHECKING:
    from .memory import Memory


class LostLease(Exception):
    """Rollback all writes when a worker no longer owns the job."""


ROTATION = {
    "erasure": (100,),
    "fast": (70, 70, 70, 70, 50),
    "general": (100, 100, 100, 100, 70, 70, 50, 10),
}
INDEX_KINDS = ("index", "index_erase", "index_build", "index_retire")


def handlers(memory):
    """The same routes drive both database filtering and worker dispatch."""
    from .extensions import jobs

    routes: dict[tuple[str, str], Callable | None] = {
        ("memory", "expire"): None,
        ("memory", "erasure"): None,
    }
    if memory._writers:
        from .indexing import changes, rebuild

        for kind in INDEX_KINDS:
            routes["memory", kind] = changes.prepare if kind in {"index", "index_erase"} else rebuild.prepare
    if memory.config.memory_extraction_enabled:
        from .distillation import workflow

        for kind in ("extract", "consolidate"):
            routes["memory", kind] = workflow.prepare
        if "skill" in memory._extensions.instances:
            from .skills.distillation.workflow import prepare

            routes["skill", "skill_extract"] = routes["skill", "skill_consolidate"] = prepare
    for domain, spec in memory._extensions.specs.items():
        for kind, enabled in (
            ("extension_erase", spec.erase),
            ("event", spec.event_types),
            ("extension_task", spec.task_types),
        ):
            if enabled:
                routes[domain, kind] = jobs.prepare
    return routes


class MemoryRuntime:
    def __init__(self, memory: Memory):
        self.memory = memory
        self.options = memory.config.memory_worker
        self.duration = timedelta(seconds=self.options.lease_seconds)
        self.namespace = memory.config.memory_namespace
        self.tasks: list[asyncio.Task] = []
        self.permitted: dict[str, ColumnElement[bool]] = {}
        self.closing = asyncio.Event()
        self.capacity: dict[str, asyncio.Semaphore] = {}
        self.rotation: dict[str, int] = {}

    def start(self):
        self.closing = asyncio.Event()
        self.tasks.clear()
        self.tasks.append(asyncio.create_task(self._maintain(), name="memory:retention"))
        self.handlers = handlers(self.memory)
        self.permitted.clear()
        self.capacity.clear()
        self.rotation.clear()
        for lane, size in (
            ("erasure", self.options.erasure_slots),
            ("fast", self.options.fast_slots),
            ("general", self.options.general_slots),
        ):
            routes = [
                pair
                for pair in self.handlers
                if PRIORITY[pair[1]] in ROTATION[lane] and not (lane == "fast" and pair[1] == "index_build")
            ]
            if not routes or (lane == "general" and not any(PRIORITY[k] in {10, 70} for _, k in routes)):
                continue
            permitted: ColumnElement[bool] = tuple_(JobRow.domain, JobRow.kind).in_(routes)
            if self.memory._writers:
                permitted = permitted & or_(
                    JobRow.kind.not_in(INDEX_KINDS),
                    JobRow.source["backend"].as_string().in_(tuple(self.memory._writers)),
                )
            self.permitted[lane] = permitted
            self.capacity[lane] = asyncio.Semaphore(size)
            self.rotation[lane] = 0
            for number in range(size):
                self.tasks.append(asyncio.create_task(self._loop(lane), name=f"memory:{lane}:{number}"))

    async def stop(self):
        self.closing.set()
        if self.tasks:
            _, pending = await asyncio.wait(self.tasks, timeout=self.options.shutdown_seconds)
            for task in pending:
                task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)
            self.tasks.clear()

    async def _maintain(self):
        from .tasks.retention import sweep
        from .traces.streams import seal_idle

        delay = self.options.poll_seconds
        while not self.closing.is_set():
            try:
                await asyncio.wait_for(self.closing.wait(), delay)
                return
            except TimeoutError:
                pass
            delay = 30
            try:
                await sweep(self.memory)
                if self.memory.config.memory_retention.trace_days:
                    await seal_idle(self.memory)
            except Exception as error:
                self.memory._counters["maintenance.errors"] += 1
                logger.warning("Memory maintenance unavailable: {}", type(error).__name__)

    async def _loop(self, lane):
        while not self.closing.is_set():
            try:
                await asyncio.wait_for(self.closing.wait(), self.options.poll_seconds)
            except TimeoutError:
                pass
            except asyncio.CancelledError:
                return
            if self.closing.is_set():
                return
            try:
                while not self.closing.is_set():
                    ran = await self.run_one(lane)
                    if not ran:
                        break
                    await asyncio.sleep(0)
            except Exception as error:
                logger.warning(
                    "Memory {} worker unavailable: {}",
                    lane,
                    type(error).__name__,
                )

    async def _heartbeat(self, lease):
        while True:
            await asyncio.sleep(self.options.renew_seconds)
            async with orm.get_session() as session, session.begin():
                now = await db_time(session)
                if not await renew(session, lease, now=now, duration=self.duration):
                    raise LostLease

    async def _prepare(self, lease, prepare):
        heartbeat = asyncio.create_task(self._heartbeat(lease))
        work = asyncio.create_task(prepare(self.memory, lease))
        try:
            done, _ = await asyncio.wait_for(
                asyncio.wait((work, heartbeat), return_when=asyncio.FIRST_COMPLETED),
                timeout=self.options.model_timeout_seconds,
            )
            if heartbeat in done:
                await heartbeat
            return await work
        finally:
            for task in (work, heartbeat):
                task.cancel()
            await asyncio.gather(work, heartbeat, return_exceptions=True)

    async def run_one(self, lane: str) -> bool:
        capacity = self.capacity.get(lane)
        if self.closing.is_set() or capacity is None or capacity.locked():
            return False
        async with capacity:
            return await self._run_one(lane)

    async def _run_one(self, lane: str) -> bool:
        cycle = ROTATION[lane]
        offset = self.rotation[lane]
        self.rotation[lane] = (offset + 1) % len(cycle)
        priorities = tuple(dict.fromkeys(cycle[offset:] + cycle[:offset]))
        async with orm.get_session() as session, session.begin():
            lease = await claim(
                session,
                owner=new_id(),
                now=await db_time(session),
                duration=self.duration,
                deployment=self.namespace,
                permitted=self.permitted[lane],
                priorities=priorities,
            )
        if lease is None:
            return False
        source, attempts = lease.source, lease.attempts
        try:
            prepare = self.handlers[lease.domain, lease.kind]
            if prepare is not None:
                apply = await self._prepare(lease, prepare)
            async with orm.get_session() as session, session.begin():
                if lease.kind == "expire":
                    result = await expire(session, self.memory, source)
                elif lease.kind == "erasure":
                    result = await scrub(session, self.namespace, source["erasure_id"])
                else:
                    result = await apply(session)
                if lease.kind in {"extension_erase", "index_erase"}:
                    await acknowledge(session, source, "completed")
                await session.flush()
                now = await db_time(session)
                if not await finish(session, lease, now=now, result=result):
                    raise LostLease
        except LostLease:
            self.memory._counters["jobs.lease_lost"] += 1
            return False
        except Exception as error:
            async with orm.get_session() as session, session.begin():
                now = await db_time(session)
                cancel = isinstance(error, (AccessDeniedError, RevisionConflictError))
                if cancel:
                    if not await release(
                        session,
                        lease,
                        now,
                        "cancelled",
                        result=None,
                        error_kind=type(error).__name__,
                    ):
                        return False
                    await _terminal(session, self.memory, lease)
                    return True
                delay = uniform(0.5, 1.0) * min(2 ** min(attempts, 12), self.options.retry_seconds)
                limit = 1 if isinstance(error, EvidenceError) else self.options.max_attempts
                if not await retry(
                    session,
                    lease,
                    now=now,
                    run_at=now + timedelta(seconds=delay),
                    error_kind=error.reason if isinstance(error, EvidenceError) else type(error).__name__,
                    max_attempts=limit,
                ):
                    return False
                if attempts >= limit:
                    await _terminal(session, self.memory, lease)
            logger.warning("Memory job {} ended with {}", lease.job_id, type(error).__name__)
        return True


async def _terminal(session, memory, lease):
    source = lease.source
    if lease.kind in {"erasure", "extension_erase", "index_erase"}:
        await acknowledge(session, source, "failed")
    elif lease.kind == "index_build":
        from .indexing.rebuild import retire
        from .storage.models import IndexStateRow

        state = await session.get(IndexStateRow, source["state_id"], with_for_update=True)
        if state and state.status == "building":
            retire(session, memory, state)
