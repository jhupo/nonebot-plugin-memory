"""Delayed expiry is independent of the original grant; notifications are not."""

from dataclasses import asdict

from sqlalchemy import delete, select

from .._utils import new_id, utc_now
from ..storage.events import EventOrigin, add_event
from ..storage.models import EntryRow, ScopeRow, SummaryRow
from ..tasks import enqueue


def schedule(session, memory, access, entry):
    if entry.expires_at is None:
        return
    enqueue(
        session,
        memory,
        "expire",
        f"{entry.entry_id}:{entry.revision}",
        {
            "entry_id": entry.entry_id,
            "scope_id": entry.scope_id,
            "generation": entry.generation,
            "revision": entry.revision,
            "origin": asdict(EventOrigin.from_access(memory, access)),
        },
        policy=access.policy_version,
        run_at=entry.expires_at,
    )


async def expire(session, memory, source):

    now = utc_now()
    scope = await session.get(ScopeRow, source["scope_id"], with_for_update=True)
    if not scope or scope.deployment != memory.config.memory_namespace or scope.generation != source["generation"]:
        return {"expired": False}
    entry = await session.scalar(
        select(EntryRow)
        .where(
            EntryRow.scope_id == scope.scope_id,
            EntryRow.generation == scope.generation,
            EntryRow.entry_id == source["entry_id"],
            EntryRow.revision == source["revision"],
            EntryRow.status == "active",
            EntryRow.expires_at <= now,
        )
        .with_for_update()
    )
    if not entry:
        return {"expired": False}
    from ..storage.derived import scrub_copies

    await scrub_copies(session, scope.scope_id, scope.generation, entries={entry.entry_id}, now=now)
    entry.status = "expired"
    entry.memory_key = None
    entry.content = entry.topic = ""
    entry.revision += 1
    scope.revision += 1
    await session.execute(delete(SummaryRow).where(SummaryRow.scope_id == scope.scope_id))
    add_event(
        session,
        memory,
        EventOrigin(**source["origin"]) if source.get("origin") else EventOrigin("", "retention", new_id(), ""),
        scope,
        "entry.expired",
        entry.entry_id,
        occurred_at=now,
    )
    return {"expired": True}
