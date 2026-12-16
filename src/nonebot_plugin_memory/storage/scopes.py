"""Scope locking for writes and revision snapshots for consistent reads."""

from sqlalchemy import case, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from .._utils import new_id
from ..exceptions import RevisionConflictError
from ..scope import MemoryScope
from .models import ScopeRow


def scope_query(deployment: str, target: MemoryScope):
    return select(ScopeRow).where(
        ScopeRow.deployment == deployment,
        ScopeRow.namespace == target.namespace,
        ScopeRow.key == target.key,
    )


async def lock_scope(session: AsyncSession, deployment: str, target: MemoryScope, *, create: bool = False) -> ScopeRow:
    """Serialize a write in the caller's transaction. New scopes race on the unique key."""
    scope = await session.scalar(scope_query(deployment, target).with_for_update())
    if scope is None:
        if not create:
            raise RevisionConflictError("scope is no longer available")
        scope = ScopeRow(
            scope_id=new_id(),
            deployment=deployment,
            namespace=target.namespace,
            key=target.key,
            generation=0,
            revision=0,
        )
        session.add(scope)
        await session.flush()
    return scope


async def scope_revisions(session, scopes: tuple[MemoryScope, ...], deployment: str):
    """Capture every queried scope, including scopes that have not been created."""
    if not scopes:
        return {}
    keys = [(s.namespace, s.key) for s in scopes]
    rows = (
        await session.execute(
            select(ScopeRow.namespace, ScopeRow.key, ScopeRow.generation, ScopeRow.revision).where(
                ScopeRow.deployment == deployment,
                tuple_(ScopeRow.namespace, ScopeRow.key).in_(keys),
            )
        )
    ).all()
    return {(row.namespace, row.key): (row.generation, row.revision) for row in rows}


def scope_order(scopes, owner=ScopeRow):
    """The caller's readable order is authoritative, not a backend's order."""
    return case(
        *[((owner.namespace == scope.namespace) & (owner.key == scope.key), i) for i, scope in enumerate(scopes)]
    )
