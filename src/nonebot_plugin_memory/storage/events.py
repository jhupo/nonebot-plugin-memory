"""Persist committed events and enqueue subscribed extension handlers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from .._utils import keyed_digest, new_id, utc_now
from ..extensions import EVENT_TYPES, MemoryEvent
from ..indexing.changes import queue_change
from ..scope import MemoryAccess, MemoryScope
from ..storage.models import EventRow
from ..tasks import enqueue


@dataclass(frozen=True, slots=True)
class EventOrigin:
    grant_id: str
    policy_version: str
    correlation_id: str
    principal_digest: str
    audience_digest: str | None = None

    @classmethod
    def from_access(cls, memory, access):
        return cls(
            access.grant_id,
            access.policy_version,
            access.correlation_id,
            keyed_digest(memory._key, [access.principal_id]),
            access._stream_key(memory._key),
        )


def add_event(
    session: AsyncSession,
    memory,
    access: MemoryAccess | EventOrigin,
    owner,
    event_type: str,
    object_id: str,
    *,
    revision: int | None = None,
    occurred_at: datetime | None = None,
    erasure_id: str | None = None,
    isolated: tuple[str, ...] = (),
) -> MemoryEvent:
    """Insert an event and its subscriber jobs in the caller's transaction."""
    if event_type not in EVENT_TYPES or not object_id:
        raise ValueError("event type and object reference required")
    scope_id, generation = owner.scope_id, owner.generation
    scope = MemoryScope(owner.namespace, owner.key)
    occurred_at = occurred_at or utc_now()
    origin = access if isinstance(access, EventOrigin) else EventOrigin.from_access(memory, access)
    event_id = new_id()
    fields = dict(
        event_id=event_id,
        schema_version=1,
        generation=generation,
        revision=owner.revision if revision is None else revision,
        object_type=event_type.partition(".")[0],
        object_id=object_id,
        source="memory",
        correlation_id=origin.correlation_id,
        occurred_at=occurred_at,
    )
    event = MemoryEvent(event_type=event_type, scope=scope, **fields)
    session.add(EventRow(scope_id=scope_id, kind=event_type, **fields))
    if event_type.startswith("entry.") or event_type == "scope.cleared":
        queue_change(session, memory, event, scope_id, erasure_id=erasure_id, isolated=isolated)

    def deliver(name, version, kind, **extra):
        enqueue(
            session,
            memory,
            kind,
            f"{event_id}:{version}",
            {
                "event_id": event_id,
                "extension": name,
                "handler_version": version,
                "scope_id": scope_id,
                "namespace": scope.namespace,
                "key": scope.key,
                "generation": generation,
                **extra,
            },
            policy=access.policy_version,
            domain=name,
            run_at=occurred_at,
        )

    for name, extension in memory._extensions.specs.items():
        if not origin.grant_id or event_type not in extension.event_types:
            continue
        deliver(
            name,
            extension.handler_version,
            "event",
            grant_id=access.grant_id,
            principal_digest=origin.principal_digest,
            audience_digest=origin.audience_digest,
        )
    # Erasure is independent of the original grant and ordinary subscriptions.
    if event_type in {"entry.forgotten", "entry.expired", "scope.cleared"}:
        for name, extension in memory._extensions.specs.items():
            if extension.erase:
                deliver(
                    name,
                    extension.handler_version,
                    "extension_erase",
                    event_type=event_type,
                    erasure_id=erasure_id,
                    receipt=f"extension:{name}",
                )
    return event
