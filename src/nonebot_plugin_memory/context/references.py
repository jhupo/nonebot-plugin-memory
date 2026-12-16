"""Batch provenance checks shared by context composition and learned rules."""

from __future__ import annotations

from datetime import timedelta

from sqlalchemy import select, tuple_

from .._utils import batches, utc_now
from ..exceptions import ContextRenderError, RevisionConflictError
from ..scope import MemoryScope
from ..storage.models import EntryRow, ScopeRow, TraceRow, TurnRow
from ..types import ContextReference


class Sources:
    """Source identities verified in one transaction and one authorization phase."""

    def __init__(self):
        self._valid: set[ContextReference] = set()

    @classmethod
    async def load(cls, memory, access, session, groups, *, domains):
        result = cls()
        keys: dict[str, set[tuple[str, int, str, str, int]]] = {
            "memory": set(),
            "trace": set(),
        }
        for target, generation, refs in groups:
            for ref in refs:
                if ref.domain in keys and (ref.scope, ref.generation) == (
                    target,
                    generation,
                ):
                    keys[ref.domain].add(
                        (
                            ref.object_id,
                            ref.revision,
                            target.namespace,
                            target.key,
                            generation,
                        )
                    )
        retention = memory.config.memory_retention.trace_days
        for domain, requested in keys.items():
            if not requested or (domain == "trace" and not retention):
                continue
            source, version = (EntryRow, EntryRow.revision) if domain == "memory" else (TurnRow, TraceRow.revision)
            identity = (
                EntryRow.entry_id if domain == "memory" else TurnRow.turn_id,
                version,
                ScopeRow.namespace,
                ScopeRow.key,
                ScopeRow.generation,
            )
            query = (
                select(*identity)
                .select_from(source)
                .join(ScopeRow, source.scope_id == ScopeRow.scope_id)
                .where(
                    ScopeRow.deployment == memory.config.memory_namespace,
                    source.generation == ScopeRow.generation,
                )
            )
            if domain == "memory":
                query = query.where(EntryRow.status == "active")
            else:
                query = (
                    query.join(TraceRow, TraceRow.trace_id == TurnRow.trace_id)
                    .where(
                        TraceRow.scope_id == ScopeRow.scope_id,
                        TraceRow.generation == ScopeRow.generation,
                        TraceRow.status == "sealed",
                        TurnRow.purged_at.is_(None),
                    )
                    .add_columns(TurnRow.audience, TurnRow.content)
                )
            size = 160 if session.get_bind(mapper=source).dialect.name == "sqlite" else 500
            for group in batches(requested, size):
                now = utc_now()
                stmt = query.where(
                    tuple_(*identity).in_(group),
                    source.expires_at.is_(None) | (source.expires_at > now),
                )
                if domain == "trace":
                    stmt = stmt.where(TurnRow.observed_at > now - timedelta(days=retention))
                memory._counters["skill.evidence_batches" if domains == "skill" else "context.evidence_batches"] += 1
                for row in await session.execute(stmt):
                    oid, revision, ns, key, generation = row[:5]
                    if domain == "trace":
                        allowed = {
                            name
                            for part in row.content or ()
                            if part.get("text")
                            for name in part.get("allowed_domains", ())
                        }
                        required = {domains} if isinstance(domains, str) else domains[oid]
                        if tuple(row.audience or ()) != access.audience or not required <= allowed:
                            continue
                    result._valid.add(ContextReference(domain, oid, MemoryScope(ns, key), generation, revision))
        return result

    def valid(self, target, generation, references):
        return bool(references) and all(
            ref.scope == target and ref.generation == generation and ref in self._valid for ref in references
        )

    def require(self, target, generation, references):
        if not self.valid(target, generation, references):
            raise RevisionConflictError("evidence source missing, stale, or unauthorized")


async def validate_references(memory, session, fragments, *, access, contributors):
    groups, overrides = [], set()
    domains: dict[str, set[str]] = {}
    for fragment in fragments:
        if fragment.required and not fragment.references:
            raise ContextRenderError("required context fragment has no provenance")
        for ref in fragment.references:
            if ref.domain == "skill_override":
                overrides.add(ref)
                continue
            if ref.domain not in {"trace", "memory"}:
                raise ContextRenderError("unsupported context reference domain")
            if ref.domain == "trace":
                domains.setdefault(ref.object_id, set()).add(contributors.get(id(fragment), "memory"))
            groups.append((ref.scope, ref.generation, (ref,)))
    if groups:
        sources = await Sources.load(memory, access, session, groups, domains=domains)
        for group in groups:
            sources.require(*group)
    if overrides:
        if "skill" not in memory._extensions.instances:
            raise ContextRenderError("Skill extension is unavailable")
        from ..skills.context import verify_overrides

        await verify_overrides(memory, session, access, overrides)
