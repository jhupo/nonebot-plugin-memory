"""Submit extension tasks and process tasks, events and erasures on the shared queue."""

import re
from collections.abc import Mapping
from datetime import timedelta

import nonebot_plugin_orm as orm
from sqlalchemy.exc import IntegrityError

from .._utils import as_utc, keyed_digest, utc_now
from ..exceptions import (
    AccessDeniedError,
    ExtensionUnavailableError,
    IdempotencyConflictError,
    RevisionConflictError,
)
from ..scope import MemoryScope
from ..storage.models import EventRow, ScopeRow
from ..storage.scopes import lock_scope
from ..tasks import enqueue, job_query
from . import EVENT_TYPES, MemoryEvent
from .context import ExtensionContext
from .writes import TaskWrites


async def submit(memory, name, access, task_type, target, idempotency_key, payload, run_at):
    """Persist one authorized, extension-owned task for at-least-once execution."""
    extension = memory._extensions.instances.get(name)
    spec = memory._extensions.specs.get(name)
    if (
        not isinstance(task_type, str)
        or spec is None
        or task_type not in spec.task_types
        or not callable(getattr(extension, "run_task", None))
    ):
        raise ExtensionUnavailableError("extension task type is not registered")
    if not idempotency_key or len(idempotency_key) > 160:
        raise ValueError("invalid extension task idempotency key")
    if not isinstance(payload, Mapping) or len(payload) > 64:
        raise ValueError("expected a bounded mapping of task references")
    refs = dict(payload)
    for key, value in refs.items():
        if not isinstance(key, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,62}_(id|revision|generation)", key):
            raise ValueError("task payload accepts only reference fields")
        if key.endswith("_id"):
            if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,255}", value):
                raise ValueError("expected an opaque task reference ID")
        elif type(value) is not int or not 0 <= value < 2**63:
            raise ValueError("invalid task reference version")
    scheduled = as_utc(run_at) or utc_now()
    action = f"extension:{name}:task:{task_type}"
    await memory._authorize(access, action, target, write=True)
    principal = keyed_digest(memory._key, [access.principal_id])
    dedupe_key = keyed_digest(
        memory._key,
        [
            memory.config.memory_namespace,
            name,
            task_type,
            access.principal_id,
            access.grant_id,
            target,
            idempotency_key,
        ],
    )
    existing = job_query(memory, "extension_task", dedupe_key, domain=name)
    async with orm.get_session() as session:
        scope = await lock_scope(session, memory.config.memory_namespace, target)
        source = {
            "extension": name,
            "task_type": task_type,
            "payload": refs,
            "handler_version": spec.handler_version,
            "audience_digest": access._stream_key(memory._key),
            "grant_id": access.grant_id,
            "principal_digest": principal,
            "namespace": target.namespace,
            "key": target.key,
            "scope_id": scope.scope_id,
            "generation": scope.generation,
            "requested_run_at": scheduled.isoformat() if run_at is not None else None,
        }
        previous = await session.scalar(existing)
        if previous is None:
            job_id = enqueue(
                session,
                memory,
                "extension_task",
                dedupe_key,
                source,
                policy=access.policy_version,
                domain=name,
                run_at=scheduled,
            )
            try:
                await session.commit()
                return job_id
            except IntegrityError:
                await session.rollback()
                previous = await session.scalar(existing)
                if previous is None:
                    raise
        if previous.source != source or previous.policy_version != access.policy_version:
            raise IdempotencyConflictError("extension task key reused with different input")
        return previous.job_id


async def prepare(memory, lease):
    source = lease.source
    name, kind = lease.domain, lease.kind
    hook = {
        "event": "on_event",
        "extension_erase": "erase",
        "extension_task": "run_task",
    }.get(kind)
    if not hook or lease.prompt_version is not None or source.get("extension") != name:
        raise RevisionConflictError("unsupported extension job")
    extensions = memory._extensions
    extension, spec = extensions.instances[name], extensions.specs[name]
    handler = getattr(extension, hook, None)
    if not callable(handler):
        raise RevisionConflictError("extension handler changed")
    erasing = kind == "extension_erase"
    task = kind == "extension_task"
    task_type = source.get("task_type")
    if task and (
        not isinstance(task_type, str)
        or task_type not in spec.task_types
        or not isinstance(source.get("payload"), dict)
    ):
        raise RevisionConflictError("invalid extension task")
    target = MemoryScope(source["namespace"], source["key"])

    async def load(session, *, lock=False):
        if (
            extensions.instances.get(name) is not extension
            or getattr(extension, hook, None) != handler
            or source.get("handler_version") != spec.handler_version
            or getattr(extension, "handler_version", "1") != spec.handler_version
        ):
            raise RevisionConflictError("extension handler changed")
        scope = await session.get(ScopeRow, source["scope_id"], with_for_update=lock)
        if (
            not scope
            or scope.deployment != memory.config.memory_namespace
            or MemoryScope(scope.namespace, scope.key) != target
            or scope.generation < source["generation"]
            or (not erasing and scope.generation != source["generation"])
        ):
            raise RevisionConflictError("extension scope changed")
        if task:
            return scope, None
        row = await session.get(EventRow, source["event_id"])
        if (
            not row
            or row.scope_id != scope.scope_id
            or row.generation != source["generation"]
            or row.kind not in EVENT_TYPES
        ):
            raise RevisionConflictError("extension event is stale")
        if erasing:
            if row.kind not in {
                "entry.forgotten",
                "entry.expired",
                "scope.cleared",
            } or row.kind != source.get("event_type"):
                raise RevisionConflictError("invalid erasure event")
        elif row.kind not in spec.event_types:
            raise RevisionConflictError("event no longer subscribed")
        return scope, MemoryEvent(
            row.event_id,
            row.kind,
            row.schema_version,
            target,
            row.generation,
            row.revision,
            row.object_type,
            row.object_id,
            row.source,
            row.correlation_id,
            row.occurred_at,
        )

    async def authorize():
        suffix = f"task:{task_type}" if task else "event"
        return await lease.authorize(memory, f"extension:{name}:{suffix}", target, write=task)

    async with orm.get_session() as session:
        scope, event = await load(session)
    # A revoked caller must never prevent removal of its derived copies.
    access = None
    if erasing:
        await handler(event)
    else:
        access = await authorize()
        if task:
            days = memory.config.memory_retention.trace_days
            writes = TaskWrites(
                scope.scope_id,
                scope.generation,
                scope.revision,
                utc_now() + timedelta(days=days) if days else None,
            )
            await handler(
                task_type,
                source["payload"],
                job_id=lease.job_id,
                access=access,
                context=ExtensionContext(name, memory, writes),
            )
        else:
            await handler(event, access=access)
        access = await authorize()

    async def apply(session):
        current, latest = await load(session, lock=True)
        if latest != event:
            raise RevisionConflictError("event changed during delivery")
        if access is not None and access.expires_at <= utc_now():
            raise AccessDeniedError("extension grant expired")
        if task:
            await writes.apply(session, spec.tables, current)
            return {"extension": name, "task_type": task_type}
        return {"extension": name, "event_id": event.event_id}

    return apply
