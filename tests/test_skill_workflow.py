import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import nonebot_plugin_orm as orm
import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import (
    AccessDeniedError,
    Memory,
    MemoryAccess,
    MemoryConfig,
    MemoryScope,
)
from nonebot_plugin_memory.skills import SkillMemory, SkillRunContext
from nonebot_plugin_memory.storage.models import (
    JobRow,
    SkillCandidateRow,
    SkillDeliveryRow,
    SkillOverrideRow,
    SkillProposalRow,
    SkillRuleRow,
)
from nonebot_plugin_memory.traces import Turn, TurnSegment


class SkillHost:
    def __init__(self):
        self.scope = MemoryScope("account", "skill-user")
        self.access = MemoryAccess(
            "person",
            "conversation",
            ("person",),
            (self.scope,),
            (self.scope,),
            frozenset(
                {
                    "record_turn",
                    "seal_trace",
                    "extract",
                    "skill_extract",
                    "skill_consolidate",
                }
            ),
            "policy-v1",
            "grant-v1",
            datetime.now(timezone.utc) + timedelta(hours=1),
            "request-v1",
        )

    async def resolve(self, *, grant_id, policy_version):
        assert (grant_id, policy_version) == ("grant-v1", "policy-v1")
        return self.access

    async def check(self, access, *, action, scope):
        assert scope == self.scope

    async def generate_structured(self, *, purpose, system, user):
        if purpose == "extraction":
            assert '"skill_keys":["reporting"]' in user
            return {
                "candidates": [
                    {
                        "candidate_key": "date-rule-1",
                        "skill_key": "reporting",
                        "rule_key": "date-format",
                        "condition": "When writing dates",
                        "old_behavior": "Use ambiguous date formats",
                        "new_behavior": "Use ISO 8601 dates",
                        "evidence": [
                            {
                                "turn_id": "skill-turn",
                                "segment_index": 0,
                                "quote": "Correction: use ISO 8601 dates",
                            }
                        ],
                    }
                ]
            }
        assert purpose == "consolidation"
        return {
            "rules": [
                {
                    "skill_key": "reporting",
                    "rule_key": "date-format",
                    "condition": "When writing dates",
                    "old_behavior": "Use ambiguous date formats",
                    "new_behavior": "Use ISO 8601 dates",
                    "candidate_ids": [next(iter(json.loads(user.splitlines()[-1])))],
                }
            ],
            "dismissed_candidate_ids": [],
        }


@pytest_asyncio.fixture
async def skill_memory(tmp_path, monkeypatch, request):
    engine = create_async_engine(
        "sqlite+aiosqlite:///" + (tmp_path / "skill-workflow.db").as_posix()
    )
    async with engine.begin() as connection:
        await connection.run_sync(orm.Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(orm, "get_session", sessions)
    host = SkillHost()
    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="skill-workflow-secret",
            memory_skill_enabled=True,
            memory_review=getattr(request, "param", {}),
            memory_extraction_enabled=True,
            memory_retention={"trace_days": 10},
            memory_worker={"poll_seconds": 60},
        )
    )
    memory.use_model(host)
    memory.use_access_policy(host)
    host.skill = SkillMemory(memory)
    await memory.start()
    try:
        yield memory, host, sessions
    finally:
        await memory.stop()
        await engine.dispose()


async def learn(memory, host, *, role="user"):
    receipt = await memory.record_turn(
        host.access,
        Turn(
            "skill-turn",
            "event-1",
            role,
            "person",
            ("person",),
            datetime.now(timezone.utc),
            (
                TurnSegment(
                    "text",
                    "Correction: use ISO 8601 dates",
                    allowed_domains={"skill"},
                ),
            ),
            metadata={"extensions": {"skill": {"used_skills": ["reporting"]}}},
        ),
        target=host.scope,
        request_id="record-skill-turn",
    )
    sealed = await memory.seal_trace(
        host.access, trace_id=receipt.trace_id, reason="done", request_id="seal-skill"
    )
    assert len(sealed.job_ids) == 2

    assert await memory._runtime.run_one("general")
    assert await memory._runtime.run_one("general")
    if role == "user":
        assert await memory._runtime.run_one("general")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("skill_memory", "grant", "role", "expected"),
    [
        ({}, "missing", "user", "pending"),
        ({}, "allowed", "user", "active"),
        ({"skill": "manual"}, "allowed", "user", "pending"),
        ({}, "revoked", "user", "pending"),
        ({}, "allowed", "assistant", "rejected"),
    ],
    indirect=["skill_memory"],
)
async def test_skill_learning_requires_authorized_user_evidence(
    skill_memory, grant, role, expected
):
    memory, host, sessions = skill_memory
    actions = host.access.actions | {"skill_read", "skill_accept"}
    if grant != "missing":
        actions |= {"skill_auto_accept"}
    host.access = replace(host.access, actions=actions)
    checks = 0

    async def check(access, *, action, scope):
        nonlocal checks
        if action == "skill_auto_accept":
            checks += 1
            if grant == "revoked" and checks == 2:
                raise AccessDeniedError("grant revoked during inference")

    host.check = check
    await learn(memory, host, role=role)
    if expected == "rejected":
        assert checks == 0
        async with sessions() as session:
            job = await session.scalar(
                select(JobRow).where(JobRow.kind == "skill_extract")
            )
            assert (
                job.state == "failed"
                and job.error_kind == "skill_rule_without_user_correction"
            )
            assert await session.scalar(select(SkillCandidateRow)) is None
            assert await session.scalar(select(SkillOverrideRow)) is None
        return
    assert checks == (
        2 if grant != "missing" and memory.config.memory_review.skill == "auto" else 0
    )
    async with sessions() as session:
        jobs = (await session.scalars(select(JobRow))).all()
        candidates = (await session.scalars(select(SkillCandidateRow))).all()
        overrides = (await session.scalars(select(SkillOverrideRow))).all()
        assert await session.scalar(select(SkillDeliveryRow)) is None
        assert await session.scalar(select(SkillProposalRow)) is None
        rule = (await session.scalars(select(SkillRuleRow))).one()
    assert all(job.state == "succeeded" for job in jobs)
    assert len(candidates) == 1 and candidates[0].status == "applied"
    assert len(overrides) == 1 and overrides[0].status == expected
    assert overrides[0].new_behavior == "Use ISO 8601 dates"

    run = SkillRunContext(("reporting",), {"reporting": "SKILL.md"})
    if expected == "pending":
        assert rule.current_override_id is None
        assert not await host.skill.contribute(host.access, run=run)
        await host.skill.accept(
            host.access,
            override_id=overrides[0].override_id,
            expected_revision=overrides[0].revision,
            request_id="confirm",
        )
    else:
        assert rule.current_override_id == overrides[0].override_id
        assert rule.current_override_revision == overrides[0].revision
    (fragment,) = await host.skill.contribute(host.access, run=run)
    assert fragment.required and fragment.anchor == "SKILL.md"
    assert "Use ISO 8601 dates" in fragment.content


@pytest.mark.asyncio
@pytest.mark.parametrize("direct", [True, False])
async def test_automatic_learning_protects_existing_rule_and_open_review(
    skill_memory, direct
):
    from nonebot_plugin_memory.types import ContextReference

    memory, host, sessions = skill_memory
    actions = host.access.actions | {
        "skill_read",
        "skill_auto_accept",
        "skill_correct",
        "remember",
        "skill_accept",
    }
    if direct:
        actions |= {"skill_correct_activate"}
    host.access = replace(host.access, actions=actions)
    entry = await memory.remember(
        host.access,
        target=host.scope,
        memory_key="dates",
        content="Use slashes",
        category="preference",
        request_id="entry",
    )
    original = await host.skill.correct(
        host.access,
        target=host.scope,
        skill_key="reporting",
        rule_key="date-format",
        condition="When writing dates",
        old_behavior="Use dashes",
        new_behavior="Use slashes",
        evidence=(
            ContextReference(
                "memory", entry.entry_id, host.scope, entry.generation, entry.revision
            ),
        ),
        request_id="correct",
    )
    await learn(memory, host)
    pending = await host.skill.list_overrides(
        host.access, target=host.scope, status="pending"
    )
    assert len(pending.items) == 1
    if direct:
        assert pending.items[0].revision > original.revision
        active = await host.skill.list_overrides(
            host.access, target=host.scope, status="active"
        )
        assert active.items == (original,)
    else:
        assert pending.items == (original,)
        accepted = await host.skill.accept(
            host.access,
            override_id=original.override_id,
            expected_revision=original.revision,
            request_id="approve",
        )
        assert accepted.new_behavior == "Use slashes"


@pytest.mark.asyncio
async def test_skill_retry_reuses_its_candidates_without_repeating_base_distillation(
    skill_memory,
):
    from collections import Counter

    from workflow_fixtures import Host

    from nonebot_plugin_memory.storage.models import EntryRow

    memory, host, sessions = skill_memory
    host.access = replace(
        host.access, actions=host.access.actions | {"consolidate", "forget"}
    )
    calls = Counter()
    original = host.generate_structured
    base = Host()

    async def generate(*, purpose, system, user):
        skill = (
            '"skill_keys"' in user
            or "Consolidate this authorized candidate batch" in user
        )
        calls[skill, purpose] += 1
        if skill and purpose == "consolidation" and calls[skill, purpose] == 1:
            raise TimeoutError("retry this phase")
        if skill:
            return await original(purpose=purpose, system=system, user=user)
        return await base.generate_structured(purpose=purpose, system=system, user=user)

    turn = Turn(
        "t1",
        "event-1",
        "user",
        "person",
        ("person",),
        datetime.now(timezone.utc),
        (
            TurnSegment(
                "text", "Correction: use ISO 8601 dates", allowed_domains={"skill"}
            ),
            TurnSegment("text", "我用 Rust", allowed_domains={"memory"}),
        ),
        metadata={"extensions": {"skill": {"used_skills": ["reporting"]}}},
    )

    async def matching(**kwargs):
        result = await generate(**kwargs)
        if '"skill_keys"' in kwargs["user"]:
            result["candidates"][0]["evidence"][0]["turn_id"] = "t1"
        return result

    host.generate_structured = matching
    receipt = await memory.record_turn(
        host.access, turn, target=host.scope, request_id="turn"
    )
    await memory.seal_trace(
        host.access, trace_id=receipt.trace_id, reason="done", request_id="seal"
    )
    for _ in range(4):
        assert await memory._runtime.run_one("general")
    async with sessions.begin() as db:
        entry = await db.scalar(select(EntryRow))
        assert entry and entry.content == "Rust"
        retry = await db.scalar(
            select(JobRow).where(JobRow.kind == "skill_consolidate")
        )
        assert retry.state == "retry_wait"
        retry.run_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    await memory.stop()
    await memory.start()
    assert await memory._runtime.run_one("general")
    assert calls == {
        (True, "extraction"): 1,
        (False, "extraction"): 1,
        (True, "consolidation"): 2,
        (False, "consolidation"): 1,
    }
    await memory.forget(host.access, entry_id=entry.entry_id, request_id="erase")
    assert await memory._runtime.run_one("erasure")
    async with sessions() as db:
        rule = (await db.scalars(select(SkillOverrideRow))).one()
        assert rule.status == "pending" and rule.new_behavior == "Use ISO 8601 dates"
        assert rule.evidence[0]["segment_index"] == 0
