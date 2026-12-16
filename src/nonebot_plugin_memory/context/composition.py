"""Budget active summaries before streaming only uncovered entry bodies."""

from sqlalchemy import select, tuple_

from .._utils import utc_now
from ..exceptions import ContextRenderError
from ..retrieval.visibility import visible
from ..storage.models import EntryRow, ScopeRow, SummaryRow
from ..storage.scopes import scope_order
from ..types import ContextBudget, ContextFragment, ContextOmission, ContextReference
from .summary import summary_access, summary_snapshot


class Composition:
    """Per-composition budget and key ownership in caller-specified scope order."""

    def __init__(self, budget: ContextBudget, limit: int):
        self.budget = budget
        self.limit = limit
        self.fragments: list[ContextFragment] = []
        self.omissions: list[ContextOmission] = []
        self.seen: set[str] = set()
        self.used = 0
        self.costs: list[int] = []

    def _include(self, fragment: ContextFragment) -> bool:
        tokens = self.budget.count_tokens(fragment.content)
        if type(tokens) is not int or tokens < 0:
            raise ValueError("token counter must return a nonnegative integer")
        if self.used + tokens > self.limit:
            self.omissions.append(ContextOmission(fragment.fragment_id, "budget"))
            return False
        self.fragments.append(fragment)
        self.costs.append(tokens)
        self.used += tokens
        return True

    async def _summary(self, session, scope, row, entries):
        try:
            summary = summary_snapshot(row, scope)
        except ValueError:
            return ()
        refs = {ref.object_id: ref.revision for ref in summary.references}
        sources = await session.execute(
            entries.with_only_columns(EntryRow.entry_id, EntryRow.revision, EntryRow.memory_key).where(
                EntryRow.entry_id.in_(refs.keys())
            )
        )
        keys = [key for oid, rev, key in sources if refs.get(oid) == rev and key not in self.seen]
        if len(keys) != len(refs):
            return ()
        key = f"summary:{scope.namespace}:{scope.key}:{summary.source_revision}"
        if not self._include(ContextFragment(key, f"[{key}] {summary.content}", "summary", summary.references)):
            return ()
        self.seen.update(keys)
        return tuple(refs)

    async def load(self, session, memory, access):
        deployment = memory.config.memory_namespace
        scopes = access.readable_scopes
        if not scopes:
            return
        summaries = await session.execute(
            select(SummaryRow, ScopeRow.namespace, ScopeRow.key)
            .join(ScopeRow)
            .where(
                ScopeRow.deployment == deployment,
                tuple_(ScopeRow.namespace, ScopeRow.key).in_([(s.namespace, s.key) for s in scopes]),
                SummaryRow.generation == ScopeRow.generation,
                SummaryRow.source_revision == ScopeRow.revision,
                SummaryRow.access_digest == summary_access(memory, access),
                SummaryRow.valid_until.is_(None) | (SummaryRow.valid_until > utc_now()),
            )
        )
        cached = {(ns, key): summary for summary, ns, key in summaries}
        bodies = 0
        by_key = {(scope.namespace, scope.key): scope for scope in scopes}
        # Without summaries there is no per-scope budget decision before opening the cursor.
        groups = ((scope,) for scope in scopes) if cached else (scopes,)
        for group in groups:
            stmt = (
                select(
                    EntryRow.entry_id,
                    EntryRow.revision,
                    EntryRow.memory_key,
                    EntryRow.generation,
                    EntryRow.content,
                    EntryRow.source,
                    ScopeRow.namespace,
                    ScopeRow.key,
                )
                .join(ScopeRow, EntryRow.scope_id == ScopeRow.scope_id)
                .where(*visible(deployment, group))
            )
            if len(group) > 1:
                stmt = stmt.order_by(scope_order(group))
            scope = group[0]
            summary = cached.get((scope.namespace, scope.key))
            if summary is not None:
                covered = await self._summary(session, scope, summary, stmt)
                if covered:
                    stmt = stmt.where(EntryRow.entry_id.not_in(covered))
            rows = await session.stream(
                stmt.order_by(EntryRow.observed_at.desc(), EntryRow.entry_id).execution_options(yield_per=128)
            )
            try:
                async for row in rows:
                    bodies += 1
                    if row.memory_key in self.seen:
                        continue
                    # A value owns its key even if it does not fit the remaining budget.
                    self.seen.add(row.memory_key)
                    fid = f"memory:{row.entry_id}:{row.revision}"
                    ref = ContextReference(
                        "memory",
                        row.entry_id,
                        by_key[row.namespace, row.key],
                        row.generation,
                        row.revision,
                    )
                    self._include(
                        ContextFragment(
                            fid,
                            f"[{fid}] {row.memory_key}: {row.content}",
                            row.source,
                            (ref,),
                        )
                    )
            finally:
                await rows.close()
        memory._counters["context.entry_bodies"] += bodies
        self.seen.clear()

    def merge(self, memory, total, items):
        base, budget = self.fragments, self.budget
        seen = {f.fragment_id: f for f in base}
        per_extension: dict[str, int] = {}
        added = []
        for name, fragment in sorted(items, key=lambda pair: not pair[1].required):
            if fragment.fragment_id in seen:
                if seen[fragment.fragment_id] != fragment:
                    raise ContextRenderError("conflicting context fragment IDs")
                continue
            seen[fragment.fragment_id] = fragment
            cap = budget.extension_tokens.get(name, 0)
            options = memory.config.memory_extensions.get(name)
            if options and options.max_tokens is not None:
                cap = min(cap, options.max_tokens)
            tokens = budget.count_tokens(f"[{fragment.fragment_id}] {fragment.content}")
            if type(tokens) is not int or tokens < 0:
                raise ValueError("invalid context token count")
            cost = per_extension.get(name, 0) + tokens
            if fragment.required and cost <= cap:
                while base and self.used + tokens > total:
                    omitted = base.pop()
                    self.omissions.append(ContextOmission(omitted.fragment_id, "budget"))
                    self.used -= self.costs.pop()
            if cost > cap or self.used + tokens > total:
                if fragment.required:
                    raise ContextRenderError(f"required context fragment {fragment.fragment_id!r} exceeds its budget")
                self.omissions.append(ContextOmission(fragment.fragment_id, "budget"))
                continue
            self.used += tokens
            per_extension[name] = cost
            added.append(fragment)
        base.extend(added)
