"""A cleanup is complete only after every required copy has acknowledged it."""

from .models import ErasureRow


def pending_receipts(memory):
    return {
        "local": "pending",
        **{f"index:{name}": "pending" for name in memory._writers},
        **{f"extension:{name}": "pending" for name, extension in memory._extensions.specs.items() if extension.erase},
    }


async def acknowledge(session, source, status):
    if not source.get("erasure_id"):
        return
    row = await session.get(ErasureRow, source["erasure_id"], with_for_update=True, populate_existing=True)
    if row is None:
        return
    key = source.get("receipt", "local")
    receipts = {**row.backend_receipts, key: status}
    row.backend_receipts = receipts
    states = set(receipts.values())
    if states == {"completed"}:
        row.state = "completed"
    elif "completed" in states:
        row.state = "partial"
    elif "failed" in states:
        row.state = "failed"
    else:
        row.state = "pending"


def register_erasure(
    session,
    memory,
    access,
    scope,
    *,
    target_id,
    generation,
    erasure_id,
    cutoff,
    key_digest,
    isolated,
):
    from ..storage.events import add_event

    clearing = target_id == "scope"
    add_event(
        session,
        memory,
        access,
        scope,
        "scope.cleared" if clearing else "entry.forgotten",
        scope.scope_id if clearing else target_id,
        erasure_id=erasure_id,
        isolated=isolated,
    )
    session.add(
        ErasureRow(
            erasure_id=erasure_id,
            scope_id=scope.scope_id,
            target_id=target_id,
            generation=generation,
            revision=scope.revision,
            cutoff=cutoff,
            key_digest=key_digest,
            state="pending",
            backend_receipts=pending_receipts(memory),
        )
    )
