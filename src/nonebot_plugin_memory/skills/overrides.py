"""Create and persist local Skill corrections."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING

import nonebot_plugin_orm as orm
from sqlalchemy import Select, select, tuple_

from .._utils import utc_now
from ..context.references import Sources
from ..exceptions import RevisionConflictError
from ..pagination import page as read_page
from ..scope import MemoryAccess, MemoryScope
from ..storage.idempotency import WriteRequest
from ..storage.models import ScopeRow
from ..storage.models import SkillOverrideRow as Override
from ..storage.scopes import lock_scope
from ..types import ContextReference
from .rules import Correction, Rule
from .snapshots import _ref_json, _snapshot, evidence_refs
from .types import SkillOverride, SkillOverridePage

if TYPE_CHECKING:
    from ..memory import Memory


@dataclass(frozen=True, slots=True)
class Overrides:
    """Local corrections for a single caller. Recheck authorization on replay."""

    memory: Memory
    access: MemoryAccess

    def _rows(self) -> Select[Override]:
        return (
            select(Override)
            .select_from(Override)
            .join(ScopeRow, Override.scope_id == ScopeRow.scope_id)
            .where(
                ScopeRow.deployment == self.memory.config.memory_namespace,
                Override.generation == ScopeRow.generation,
                Override.status.not_in(("expired", "forgotten")),
                Override.expires_at.is_(None) | (Override.expires_at > utc_now()),
            )
        )

    async def _verify(self, session, target, generation, refs):
        group = target, generation, refs
        sources = await Sources.load(self.memory, self.access, session, [group], domains="skill")
        sources.require(*group)

    async def save(
        self,
        target: MemoryScope,
        change: Correction,
        *,
        evidence: tuple[ContextReference, ...],
        request_id: str,
        expected_revision: int | None,
        expires_at: datetime | None,
    ) -> SkillOverride:
        memory, access = self.memory, self.access
        await memory._authorize(access, "skill_correct", target, write=True)
        expiry = expires_at.astimezone(timezone.utc) if expires_at else None
        if expiry is not None and expiry <= utc_now():
            raise ValueError("expiry must be in the future")
        activate = "skill_correct_activate" in access.actions
        if activate:
            await memory._authorize(access, "skill_correct_activate", target, write=True)
        body = {
            **asdict(change),
            "evidence": [_ref_json(ref) for ref in evidence],
            "expected_revision": expected_revision,
            "expires_at": expiry,
        }
        result: SkillOverride
        async with orm.get_session() as session, session.begin():
            scope = await lock_scope(session, memory.config.memory_namespace, target)

            request = WriteRequest(
                memory,
                access,
                "skill_correct",
                request_id,
                target=[
                    target.namespace,
                    target.key,
                    change.skill_key,
                    change.rule_key,
                ],
                body=body,
            )
            previous = await request.lookup(session)
            if previous is not None:
                result = await self._replay(session, previous)
            else:
                await self._verify(session, target, scope.generation, evidence)
                rule = await Rule.lock(session, scope, change.skill_key, change.rule_key, create=True)
                row = await rule.append(
                    change,
                    body["evidence"],
                    activate=activate,
                    expected_revision=expected_revision,
                    expires_at=memory.config.memory_retention.evaluate(utc_now(), expiry),
                )
                await session.flush()
                request.save(session, {"override_id": row.override_id, "revision": row.revision})
                result = _snapshot(row, target)
        await memory._authorize(access, "skill_correct", target, write=True)
        return result

    async def _replay(self, session, result) -> SkillOverride:
        query = (
            self._rows()
            .with_only_columns(Override, ScopeRow.namespace, ScopeRow.key)
            .where(
                Override.override_id == result["override_id"],
                Override.revision == result["revision"],
            )
        )
        saved = (await session.execute(query)).first()
        if not saved:
            raise RevisionConflictError("original skill correction was erased")
        row, ns, key = saved
        item = _snapshot(row, MemoryScope(ns, key))
        await self._verify(session, item.scope, item.generation, item.evidence)
        return item

    async def decide(
        self,
        *,
        override_id: str,
        expected_revision: int,
        request_id: str,
        accept: bool,
    ) -> SkillOverride:
        memory, access = self.memory, self.access
        action = "skill_accept" if accept else "skill_reject"
        if not override_id or not request_id or type(expected_revision) is not int or expected_revision < 1:
            raise ValueError("override_id, request_id, and positive expected_revision are required")
        identity = (
            Override.override_id == override_id,
            Override.revision == expected_revision,
        )
        async with orm.get_session() as session:
            scope = await session.scalar(self._rows().with_only_columns(ScopeRow).where(*identity))
            if scope is None:
                raise RevisionConflictError("skill override revision does not exist")
            target = MemoryScope(scope.namespace, scope.key)
        await memory._authorize(access, action, target, write=True)
        async with orm.get_session() as session, session.begin():
            scope_row = await lock_scope(session, memory.config.memory_namespace, target)
            row = await session.scalar(
                self._rows().where(*identity, Override.scope_id == scope_row.scope_id).with_for_update(of=Override)
            )
            if row is None or scope_row.generation != scope.generation or scope_row.scope_id != scope.scope_id:
                raise RevisionConflictError("skill override changed during authorization")
            request = WriteRequest(
                memory,
                access,
                action,
                request_id,
                target=[target.namespace, target.key, override_id],
                body=[override_id, expected_revision, accept],
            )
            previous = await request.lookup(session)
            if previous is not None:
                result = await self._replay(session, previous)
            else:
                rule = await Rule.lock(session, scope_row, row.skill_key, row.rule_key)
                if accept:
                    await self._verify(session, target, row.generation, evidence_refs(row))
                await rule.review(row, accept=accept)
                await session.flush()
                request.save(session, {"override_id": row.override_id, "revision": row.revision})
                result = _snapshot(row, target)
        await memory._authorize(access, action, target, write=True)
        return result

    async def read(self, *, override_id: str) -> SkillOverride | None:
        scopes = self.access.readable_scopes
        await self.memory._authorize(self.access, "skill_read", *scopes)
        query = (
            self._rows()
            .with_only_columns(Override, ScopeRow.namespace, ScopeRow.key)
            .where(
                Override.override_id == override_id,
                tuple_(ScopeRow.namespace, ScopeRow.key).in_([(s.namespace, s.key) for s in scopes]),
            )
            .order_by(Override.revision.desc())
            .limit(1)
        )
        async with orm.get_session() as session:
            saved = (await session.execute(query)).first()
            if not saved:
                return None
            row, ns, key = saved
            target = MemoryScope(ns, key)
            original = _snapshot(row, target)
        current = await self._current(target, (original,))
        return current[0] if current else None

    async def page(
        self,
        *,
        target: MemoryScope,
        skill_key: str | None,
        status: str | None,
        limit: int,
        cursor: str | None,
    ) -> SkillOverridePage:
        memory, access = self.memory, self.access
        await memory._authorize(access, "skill_read", target)
        async with orm.get_session() as session:
            statement = self._rows().where(ScopeRow.namespace == target.namespace, ScopeRow.key == target.key)
            if skill_key is not None:
                statement = statement.where(Override.skill_key == skill_key)
            if status is not None:
                statement = statement.where(Override.status == status)
            order = (Override.created_at, Override.override_id, Override.revision)
            rows, next_cursor = await read_page(
                session,
                memory,
                access,
                target,
                statement,
                order,
                limit,
                cursor,
                operation="list_skill_overrides",
                descending=True,
                skill_key=skill_key,
                status=status,
            )
            items = tuple(_snapshot(row, target) for row in rows)
        return SkillOverridePage(await self._current(target, items), next_cursor)

    async def _current(self, target, items):
        await self.memory._authorize(self.access, "skill_read", target)
        if not items:
            return ()
        query = self._rows().where(
            ScopeRow.namespace == target.namespace,
            ScopeRow.key == target.key,
            tuple_(Override.override_id, Override.revision).in_([(i.override_id, i.revision) for i in items]),
        )
        async with orm.get_session() as session:
            current = {(r.override_id, r.revision): _snapshot(r, target) for r in await session.scalars(query)}
            groups = [(target, i.generation, i.evidence) for i in current.values()]
            sources = await Sources.load(self.memory, self.access, session, groups, domains="skill")
            return tuple(
                i
                for i in items
                if current.get((i.override_id, i.revision)) == i and sources.valid(target, i.generation, i.evidence)
            )
