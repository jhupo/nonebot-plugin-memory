"""SQL visibility predicates shared by local recall and external result validation."""

from sqlalchemy import select, tuple_
from sqlalchemy.orm import aliased

from .._utils import utc_now
from ..storage.models import EntryRow, ScopeRow
from ..storage.scopes import scope_order


def visible(deployment, scopes, entry=EntryRow, owner=ScopeRow):
    return (
        owner.deployment == deployment,
        tuple_(owner.namespace, owner.key).in_([(s.namespace, s.key) for s in scopes]),
        entry.generation == owner.generation,
        entry.status == "active",
        entry.expires_at.is_(None) | (entry.expires_at > utc_now()),
    )


def unshadowed(deployment, scopes, *, ranked=False):
    """Check ownership before applying text, category or date filters."""
    higher, owner = aliased(EntryRow), aliased(ScopeRow)
    query = (
        select(higher.entry_id)
        .join(owner, owner.scope_id == higher.scope_id)
        .where(
            *visible(deployment, scopes, higher, owner),
            higher.memory_key == EntryRow.memory_key,
        )
    )
    if ranked:
        query = query.where(scope_order(scopes, owner) < scope_order(scopes))
    return ~query.correlate(EntryRow, ScopeRow).exists()


def filtered(stmt, query):
    if query.memory_key:
        stmt = stmt.where(EntryRow.memory_key == query.memory_key)
    if query.categories:
        stmt = stmt.where(EntryRow.category.in_(query.categories))
    if query.observed_after:
        stmt = stmt.where(EntryRow.observed_at >= query.observed_after)
    if query.observed_before:
        stmt = stmt.where(EntryRow.observed_at <= query.observed_before)
    return stmt
