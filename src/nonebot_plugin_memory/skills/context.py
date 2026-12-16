"""Select active Skill corrections for trusted, host-provided run context."""

from __future__ import annotations

from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from sqlalchemy import tuple_

from ..context.references import Sources
from ..exceptions import ContextRenderError
from ..scope import MemoryAccess, MemoryScope
from ..storage.models import ScopeRow, SkillOverrideRow
from ..storage.scopes import scope_order
from ..types import ContextFragment, ContextReference
from .rules import active_overrides
from .snapshots import _snapshot, evidence_refs
from .types import SkillOverride, SkillRunContext

if TYPE_CHECKING:
    from ..memory import Memory


class SkillContext:
    """Select and anchor the mandatory corrections for one host-provided run."""

    def __init__(self, memory: Memory, access: MemoryAccess, run: SkillRunContext):
        if not run.skill_keys or len(set(run.skill_keys)) != len(run.skill_keys):
            raise ValueError("run context must contain unique skill keys")
        if any(not isinstance(key, str) or not key.strip() for key in run.skill_keys):
            raise ValueError("skill keys must be nonempty strings")
        if run.target is not None and run.target.scope not in access.readable_scopes:
            raise ContextRenderError("delivery target is outside the granted scopes")
        if any(item.target != run.target or item.skill_key not in run.skill_keys for item in run.activations):
            raise ContextRenderError("activation does not belong to this Skill run")
        self.memory, self.access, self.run = memory, access, run
        self.included = {
            activation.skill_key: frozenset(activation.included_overrides) for activation in run.activations
        }
        if len(self.included) != len(run.activations):
            raise ValueError("duplicate activation snapshots")
        self.scopes = tuple(
            scope for scope in access.readable_scopes if run.target is None or scope == run.target.scope
        )

    async def _select(self, *, verify=False) -> tuple[SkillOverride, ...]:
        stmt = (
            active_overrides()
            .with_only_columns(SkillOverrideRow, ScopeRow.namespace, ScopeRow.key)
            .where(
                ScopeRow.deployment == self.memory.config.memory_namespace,
                tuple_(ScopeRow.namespace, ScopeRow.key).in_([(s.namespace, s.key) for s in self.scopes]),
                SkillOverrideRow.skill_key.in_(self.run.skill_keys),
            )
            .order_by(
                scope_order(self.scopes),
                SkillOverrideRow.skill_key,
                SkillOverrideRow.rule_key,
            )
        )
        async with orm.get_session() as session:
            rows = await session.execute(stmt)
            selected = {}
            for row, ns, key in rows:
                rule = row.skill_key, row.rule_key
                if rule not in selected:
                    selected[rule] = _snapshot(row, MemoryScope(ns, key))
            if verify:
                await _verify_sources(
                    self.memory,
                    self.access,
                    session,
                    [(i.scope, i.generation, i.evidence) for i in selected.values()],
                )
        return tuple(selected.values())

    def _fragment(self, override: SkillOverride) -> ContextFragment:
        anchor = self.run.anchors.get(override.skill_key)
        if not anchor:
            raise ContextRenderError("active Skill correction has no trusted anchor")
        reference = ContextReference(
            "skill_override",
            override.override_id,
            override.scope,
            override.generation,
            override.revision,
        )
        content = (
            f"Applicable when: {override.condition}\n"
            f"Do not: {override.old_behavior}\n"
            f"Instead: {override.new_behavior}"
        )
        return ContextFragment(
            fragment_id=f"skill:{override.skill_key}:{override.rule_key}:{override.revision}",
            content=content,
            source="skill_override",
            references=(reference,),
            precedence="override",
            anchor=anchor,
            supersedes=(f"{override.skill_key}:{override.rule_key}",),
            applicability=override.condition,
            required=True,
        )

    async def fragments(self) -> tuple[ContextFragment, ...]:
        if not self.scopes:
            return ()
        await self.memory._authorize(self.access, "skill_read", *self.scopes)
        selected = await self._select()
        await self.memory._authorize(self.access, "skill_read", *self.scopes)
        if selected != await self._select(verify=True):
            raise ContextRenderError("active Skill corrections changed during authorization")
        return tuple(
            self._fragment(item)
            for item in selected
            if (item.override_id, item.revision) not in self.included.get(item.skill_key, ())
        )


async def verify_overrides(memory, session, access, refs):
    """Recheck current pointers and their evidence after all contributors have returned."""
    query = (
        active_overrides()
        .with_only_columns(SkillOverrideRow, ScopeRow.namespace, ScopeRow.key)
        .where(
            ScopeRow.deployment == memory.config.memory_namespace,
            SkillOverrideRow.override_id.in_({r.object_id for r in refs}),
        )
    )
    current = {
        ContextReference(
            "skill_override",
            row.override_id,
            MemoryScope(ns, key),
            row.generation,
            row.revision,
        ): row
        for row, ns, key in await session.execute(query)
    }
    if not refs <= current.keys():
        raise ContextRenderError("required Skill correction changed during rendering")
    groups = [(r.scope, r.generation, evidence_refs(current[r])) for r in refs]
    await _verify_sources(memory, access, session, groups)


async def _verify_sources(memory, access, session, groups):
    sources = await Sources.load(memory, access, session, groups, domains="skill")
    if not all(sources.valid(*group) for group in groups):
        raise ContextRenderError("active Skill correction has stale evidence")
