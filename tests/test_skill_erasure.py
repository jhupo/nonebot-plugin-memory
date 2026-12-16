from datetime import datetime, timedelta, timezone

import nonebot_plugin_orm
import pytest
from nonebot_plugin_orm import Model
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import Memory, MemoryAccess, MemoryConfig, MemoryScope
from nonebot_plugin_memory.skills import DeliveryTarget, SkillMemory
from nonebot_plugin_memory.storage.erasure import scrub
from nonebot_plugin_memory.storage.models import (
    SkillOverrideRow,
    SkillProposalRow,
    SkillRuleRow,
)
from nonebot_plugin_memory.types import ContextReference


@pytest.mark.asyncio
@pytest.mark.parametrize("replacement", [False, True])
async def test_erasure_scrubs_dependent_skill_content(monkeypatch, replacement):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(nonebot_plugin_orm, "get_session", sessions)

    class Policy:
        async def check(self, access, *, action, scope):
            return None

    scope = MemoryScope("test", "forget-skill")
    access = MemoryAccess(
        "user",
        "chat",
        ("user",),
        (scope,),
        (scope,),
        frozenset(
            {
                "remember",
                "skill_correct",
                "skill_correct_activate",
                "skill_propose",
                "forget",
                "skill_read",
                "skill_validate",
            }
        ),
        "policy",
        "grant",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "req",
    )
    memory = Memory(
        config=MemoryConfig(memory_skill_enabled=True, memory_digest_key="erase-secret")
    )
    memory.use_access_policy(Policy())
    skill = SkillMemory(memory)
    await memory.start()
    try:
        entry = await memory.remember(
            access,
            target=scope,
            memory_key="rule-source",
            content="secret derived source",
            category="fact",
            request_id="remember-source",
        )
        override = await skill.correct(
            access,
            target=scope,
            skill_key="agent",
            rule_key="private-rule",
            condition="When using a private value",
            old_behavior="Expose it",
            new_behavior="Keep it private",
            evidence=(
                ContextReference(
                    "memory", entry.entry_id, scope, entry.generation, entry.revision
                ),
            ),
            request_id="correct-source",
        )
        proposal = await skill.propose(
            access,
            target=DeliveryTarget("private-target", "tenant", scope),
            skill_key="agent",
            base_artifact_id="artifact-1",
            expected_activation_generation=0,
            override_refs=((override.override_id, override.revision),),
            request_id="propose-source",
        )
        if replacement:
            independent = await memory.remember(
                access,
                target=scope,
                memory_key="independent",
                content="separate evidence",
                category="fact",
                request_id="new-entry",
            )
            current = await skill.correct(
                access,
                target=scope,
                skill_key="agent",
                rule_key="private-rule",
                condition="unrelated",
                old_behavior="old",
                new_behavior="new",
                evidence=(
                    ContextReference(
                        "memory",
                        independent.entry_id,
                        scope,
                        independent.generation,
                        independent.revision,
                    ),
                ),
                request_id="new-rule",
            )
            assert (
                current.override_id == override.override_id
                and current.revision != override.revision
            )
            new_proposal = await skill.propose(
                access,
                target=proposal.target,
                skill_key="agent",
                base_artifact_id="artifact-1",
                expected_activation_generation=0,
                override_refs=((current.override_id, current.revision),),
                request_id="new-proposal",
            )
        receipt = await memory.forget(
            access,
            entry_id=entry.entry_id,
            request_id="forget-source",
            expected_revision=entry.revision,
        )
        async with sessions.begin() as session:
            await scrub(session, memory.config.memory_namespace, receipt.erasure_id)
        async with sessions() as session:
            override_row = (
                await session.execute(
                    select(SkillOverrideRow).where(
                        SkillOverrideRow.override_id == override.override_id,
                        SkillOverrideRow.revision == override.revision,
                    )
                )
            ).scalar_one()
            rule = (await session.execute(select(SkillRuleRow))).scalar_one()
            proposal_row = await session.get(SkillProposalRow, proposal.proposal_id)
            assert override_row.status == "forgotten"
            assert not override_row.new_behavior and override_row.evidence == []
            if replacement:
                assert (rule.current_override_id, rule.current_override_revision) == (
                    current.override_id,
                    current.revision,
                )
                assert (
                    await session.get(SkillProposalRow, new_proposal.proposal_id)
                ).status == "draft"
            else:
                assert rule.current_override_id is None
            assert proposal_row.status == "invalidated" and not proposal_row.content
    finally:
        await memory.stop()
        await engine.dispose()
