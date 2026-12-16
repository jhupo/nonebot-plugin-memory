from dataclasses import replace
from datetime import datetime, timedelta, timezone

import nonebot_plugin_orm
import pytest
import pytest_asyncio
from nonebot_plugin_orm import Model
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import (
    ContextBudget,
    Memory,
    MemoryAccess,
    MemoryConfig,
    MemoryScope,
)
from nonebot_plugin_memory.skills import (
    DeliveryTarget,
    SkillActivation,
    SkillMemory,
    SkillOverride,
    SkillRunContext,
)
from nonebot_plugin_memory.types import ContextReference


@pytest_asyncio.fixture
async def skill_review(monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(nonebot_plugin_orm, "get_session", sessions)

    class Policy:
        async def check(self, access, *, action, scope):
            return None

    target = MemoryScope("test", "skill-user")
    access = MemoryAccess(
        "user",
        "conversation",
        ("user",),
        (target,),
        (target,),
        frozenset(
            {
                "remember",
                "skill_correct",
                "skill_read",
                "skill_accept",
                "skill_reject",
                "context.compose",
            }
        ),
        "policy-v1",
        "grant-v1",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "request",
    )
    memory = Memory(
        config=MemoryConfig(memory_skill_enabled=True, memory_digest_key="skill-secret")
    )
    memory.use_access_policy(Policy())
    skill = SkillMemory(memory)
    await memory.start()
    try:
        entry = await memory.remember(
            access,
            target=target,
            memory_key="format",
            content="Use YYYY/MM/DD",
            category="preference",
            request_id="remember-1",
        )
        reference = ContextReference(
            "memory", entry.entry_id, target, entry.generation, entry.revision
        )
        yield memory, skill, access, target, reference
    finally:
        await memory.stop()
        await engine.dispose()


@pytest.mark.asyncio
async def test_skill_correction_review_and_superseding(skill_review):
    memory, skill, access, target, reference = skill_review
    pending = await skill.correct(
        access,
        target=target,
        skill_key="reporting",
        rule_key="date-format",
        condition="When writing dates",
        old_behavior="Use dashes",
        new_behavior="Use slashes",
        evidence=(reference,),
        request_id="correct-1",
    )
    assert isinstance(pending, SkillOverride)
    assert pending.status == "pending" and pending.revision == 1
    replay = await skill.correct(
        access,
        target=target,
        skill_key="reporting",
        rule_key="date-format",
        condition="When writing dates",
        old_behavior="Use dashes",
        new_behavior="Use slashes",
        evidence=(reference,),
        request_id="correct-1",
    )
    assert replay.override_id == pending.override_id
    active = await skill.accept(
        access,
        override_id=pending.override_id,
        expected_revision=pending.revision,
        request_id="accept-1",
    )
    assert active.status == "active"
    activated_access = replace(
        access, actions=access.actions | {"skill_correct_activate"}
    )
    changed = await skill.correct(
        activated_access,
        target=target,
        skill_key="reporting",
        rule_key="date-format",
        condition="When writing dates",
        old_behavior="Use slashes",
        new_behavior="Use dots",
        evidence=(reference,),
        request_id="correct-2",
        expected_revision=2,
    )
    assert changed.status == "active" and changed.revision == 3
    run_access = replace(
        activated_access, actions=activated_access.actions | {"skill_read"}
    )
    fragments = await skill.contribute(
        run_access,
        run=SkillRunContext(
            skill_keys=("reporting",), anchors={"reporting": "skill:reporting"}
        ),
    )
    assert len(fragments) == 1
    assert fragments[0].precedence == "override" and fragments[0].required
    assert fragments[0].anchor == "skill:reporting"
    assembled = await memory.context.compose(
        run_access,
        budget=ContextBudget(
            total_tokens=500,
            summary_tokens=0,
            extension_tokens={"skill": 300},
            count_tokens=lambda text: len(text.split()),
        ),
        extension_inputs={
            "skill": SkillRunContext(
                skill_keys=("reporting",),
                anchors={"reporting": "skill:reporting"},
            )
        },
    )
    assert len(assembled.fragments) == 1
    assert assembled.fragments[0].precedence == "override"
    delivery_target = DeliveryTarget("reports", "test", target)
    already_included = await skill.contribute(
        run_access,
        run=SkillRunContext(
            skill_keys=("reporting",),
            anchors={"reporting": "skill:reporting"},
            target=delivery_target,
            activations=(
                SkillActivation(
                    delivery_target,
                    "reporting",
                    "artifact-v2",
                    "digest",
                    2,
                    ((changed.override_id, changed.revision),),
                    datetime.now(timezone.utc),
                ),
            ),
        ),
    )
    assert already_included == ()
    listed = await skill.list_overrides(access, target=target, skill_key="reporting")
    assert [item.status for item in listed.items] == ["active", "superseded"]
    first = await skill.list_overrides(access, target=target, limit=1)
    assert first.next_cursor
    second = await skill.list_overrides(
        access, target=target, limit=1, cursor=first.next_cursor
    )
    assert first.items + second.items == listed.items and second.next_cursor is None


@pytest.mark.asyncio
async def test_rejecting_older_pending_correction_preserves_newest(skill_review):
    _, skill, access, target, reference = skill_review

    async def propose(text):
        return await skill.correct(
            access,
            target=target,
            skill_key="reporting",
            rule_key="date-format",
            condition="writing dates",
            old_behavior="ambiguous",
            new_behavior=text,
            evidence=(reference,),
            request_id=text,
        )

    older = await propose("slashes")
    newest = await propose("ISO")
    rejected = await skill.reject(
        access,
        override_id=older.override_id,
        expected_revision=older.revision,
        request_id="reject-older",
    )
    assert rejected.status == "rejected"
    active = await skill.accept(
        access,
        override_id=newest.override_id,
        expected_revision=newest.revision,
        request_id="accept-new",
    )
    assert active.status == "active" and active.new_behavior == "ISO"


@pytest.mark.asyncio
async def test_skill_correction_rejects_stale_evidence(monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(nonebot_plugin_orm, "get_session", sessions)

    class Policy:
        async def check(self, access, *, action, scope):
            return None

    target = MemoryScope("test", "skill-stale")
    access = MemoryAccess(
        "user",
        "conversation",
        ("user",),
        (target,),
        (target,),
        frozenset({"remember", "skill_correct"}),
        "policy-v1",
        "grant-v1",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "request",
    )
    memory = Memory(
        config=MemoryConfig(memory_skill_enabled=True, memory_digest_key="skill-secret")
    )
    memory.use_access_policy(Policy())
    skill = SkillMemory(memory)
    await memory.start()
    try:
        entry = await memory.remember(
            access,
            target=target,
            memory_key="key",
            content="value",
            category="fact",
            request_id="remember-1",
        )
        await memory.remember(
            access,
            target=target,
            memory_key="key",
            content="changed value",
            category="fact",
            request_id="remember-2",
            expected_revision=entry.revision,
        )
        from nonebot_plugin_memory.exceptions import RevisionConflictError

        with pytest.raises(RevisionConflictError, match="evidence"):
            await skill.correct(
                access,
                target=target,
                skill_key="skill",
                rule_key="rule",
                condition="Always",
                old_behavior="old",
                new_behavior="new",
                evidence=(
                    ContextReference(
                        "memory",
                        entry.entry_id,
                        target,
                        entry.generation,
                        entry.revision,
                    ),
                ),
                request_id="correct-1",
            )
    finally:
        await memory.stop()
        await engine.dispose()


def test_disabled_skill_and_delivery_cannot_be_enabled_implicitly():
    from nonebot_plugin_memory.exceptions import ConfigurationError

    memory = Memory(config=MemoryConfig(memory_digest_key="test"))
    with pytest.raises(ConfigurationError, match="disabled"):
        SkillMemory(memory)
    enabled = Memory(
        config=MemoryConfig(memory_digest_key="test", memory_skill_enabled=True)
    )
    with pytest.raises(ConfigurationError, match="disabled"):
        SkillMemory(enabled).use_delivery(object())
