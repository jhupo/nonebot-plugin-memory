"""One locked rule and its immutable correction revisions, within a scope lock."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import Select, select
from sqlalchemy.ext.asyncio import AsyncSession

from .._utils import db_utc, new_id, utc_now
from ..exceptions import RevisionConflictError
from ..storage.models import ScopeRow, SkillOverrideRow, SkillRuleRow


@dataclass(frozen=True, slots=True)
class Correction:
    skill_key: str
    rule_key: str
    condition: str
    old_behavior: str
    new_behavior: str

    def __post_init__(self):
        fields = (
            self.skill_key,
            self.rule_key,
            self.condition,
            self.old_behavior,
            self.new_behavior,
        )
        if not all(isinstance(value, str) and value.strip() for value in fields):
            raise ValueError("skill correction fields are required")


@dataclass(slots=True)
class Rule:
    session: AsyncSession
    row: SkillRuleRow

    @classmethod
    async def lock(
        cls,
        session: AsyncSession,
        scope: ScopeRow,
        skill_key: str,
        rule_key: str,
        *,
        create: bool = False,
    ) -> Rule:
        row = await session.scalar(
            select(SkillRuleRow)
            .where(
                SkillRuleRow.scope_id == scope.scope_id,
                SkillRuleRow.generation == scope.generation,
                SkillRuleRow.skill_key == skill_key,
                SkillRuleRow.rule_key == rule_key,
            )
            .with_for_update()
        )
        if row is None:
            if not create:
                raise RevisionConflictError("skill rule no longer exists")
            row = SkillRuleRow(
                id=new_id(),
                scope_id=scope.scope_id,
                generation=scope.generation,
                skill_key=skill_key,
                rule_key=rule_key,
                revision=0,
            )
            session.add(row)
        return cls(session, row)

    async def append(
        self,
        change: Correction,
        evidence: list[dict],
        *,
        expires_at: datetime | None,
        activate: bool,
        expected_revision: int | None = None,
    ) -> SkillOverrideRow:
        rule = self.row
        if (change.skill_key, change.rule_key) != (rule.skill_key, rule.rule_key):
            raise RevisionConflictError("correction belongs to another rule")
        if expected_revision is not None and rule.revision != expected_revision:
            raise RevisionConflictError("skill rule revision changed")
        rule.revision += 1
        row = SkillOverrideRow(
            override_id=rule.current_override_id or new_id(),
            revision=rule.revision,
            scope_id=rule.scope_id,
            generation=rule.generation,
            skill_key=rule.skill_key,
            rule_key=rule.rule_key,
            condition=change.condition,
            old_behavior=change.old_behavior,
            new_behavior=change.new_behavior,
            evidence=evidence,
            status="pending",
            expires_at=expires_at,
        )
        self.session.add(row)
        if activate:
            await self._activate(row)
        return row

    async def learn(
        self,
        change: Correction,
        evidence: list[dict],
        *,
        expires_at: datetime | None,
        automatic: bool,
    ) -> SkillOverrideRow | None:
        """Never displace a pending review or reactivate a previously rejected rule."""
        rule = self.row
        if rule.revision:
            latest = await self.session.scalar(
                select(SkillOverrideRow).where(
                    SkillOverrideRow.scope_id == rule.scope_id,
                    SkillOverrideRow.generation == rule.generation,
                    SkillOverrideRow.skill_key == rule.skill_key,
                    SkillOverrideRow.rule_key == rule.rule_key,
                    SkillOverrideRow.revision == rule.revision,
                    SkillOverrideRow.status == "pending",
                    SkillOverrideRow.expires_at.is_(None) | (SkillOverrideRow.expires_at > utc_now()),
                )
            )
            if latest is not None:
                return None
            if rule.current_override_id:
                current = await self.session.get(
                    SkillOverrideRow,
                    (rule.current_override_id, rule.current_override_revision),
                )
                if (
                    current
                    and current.status == "active"
                    and (not current.expires_at or db_utc(current.expires_at) > utc_now())
                    and (current.condition, current.old_behavior, current.new_behavior)
                    == (change.condition, change.old_behavior, change.new_behavior)
                ):
                    return None
        return await self.append(
            change,
            evidence,
            expires_at=expires_at,
            activate=automatic and rule.revision == 0,
        )

    async def review(self, row: SkillOverrideRow, *, accept: bool) -> None:
        if row.status != "pending":
            raise RevisionConflictError("only a current pending override can be reviewed")
        if accept:
            await self._activate(row)
        else:
            row.status = "rejected"
        if self.row.revision == row.revision:
            self.row.revision += 1

    async def _activate(self, row: SkillOverrideRow) -> None:
        rule = self.row
        if rule.revision != row.revision:
            raise RevisionConflictError("pending correction was superseded")
        if row.expires_at is not None and db_utc(row.expires_at) <= utc_now():
            raise RevisionConflictError("skill override has expired")
        if rule.current_override_id:
            prior = await self.session.get(
                SkillOverrideRow,
                (rule.current_override_id, rule.current_override_revision),
            )
            if prior is not None and prior.status == "active":
                prior.status = "superseded"
        row.status = "active"
        rule.current_override_id = row.override_id
        rule.current_override_revision = row.revision


def active_overrides() -> Select[SkillOverrideRow]:
    """Both proposal and injection must follow the same current rule pointer."""
    return (
        select(SkillOverrideRow)
        .select_from(SkillOverrideRow)
        .join(
            SkillRuleRow,
            (SkillRuleRow.current_override_id == SkillOverrideRow.override_id)
            & (SkillRuleRow.current_override_revision == SkillOverrideRow.revision)
            & (SkillRuleRow.scope_id == SkillOverrideRow.scope_id)
            & (SkillRuleRow.generation == SkillOverrideRow.generation)
            & (SkillRuleRow.rule_key == SkillOverrideRow.rule_key)
            & (SkillRuleRow.skill_key == SkillOverrideRow.skill_key),
        )
        .join(ScopeRow, SkillOverrideRow.scope_id == ScopeRow.scope_id)
        .where(
            SkillOverrideRow.generation == ScopeRow.generation,
            SkillOverrideRow.status == "active",
            SkillOverrideRow.expires_at.is_(None) | (SkillOverrideRow.expires_at > utc_now()),
        )
    )
