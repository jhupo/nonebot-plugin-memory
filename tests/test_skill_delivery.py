from datetime import datetime, timedelta, timezone

import nonebot_plugin_orm
import pytest
from nonebot_plugin_orm import Model
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import Memory, MemoryAccess, MemoryConfig, MemoryScope
from nonebot_plugin_memory.exceptions import RevisionConflictError
from nonebot_plugin_memory.skills import (
    DeliveryReceipt,
    DeliveryStatus,
    DeliveryTarget,
    SkillActivation,
    SkillMemory,
)
from nonebot_plugin_memory.storage.models import (
    SkillActivationRow,
    SkillDeliveryRow,
    SkillProposalRow,
)
from nonebot_plugin_memory.types import ContextReference


@pytest.mark.asyncio
@pytest.mark.parametrize("lost_response", [False, True])
async def test_skill_proposal_submits_and_syncs_authoritative_activation(
    monkeypatch, lost_response
):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(nonebot_plugin_orm, "get_session", sessions)

    class Policy:
        async def check(self, access, *, action, scope):
            return None

    scope = MemoryScope("test", "skill-delivery")
    actions = frozenset(
        {
            "remember",
            "skill_correct",
            "skill_correct_activate",
            "skill_read",
            "skill_accept",
            "skill_reject",
            "skill_propose",
            "skill_validate",
            "skill_submit",
            "skill_sync",
        }
    )
    access = MemoryAccess(
        "operator",
        "chat",
        ("operator",),
        (scope,),
        (scope,),
        actions,
        "policy-1",
        "grant-1",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "trace",
    )
    target = DeliveryTarget("repo-main", "repo", scope)

    class Delivery:
        submitted = False
        submit_count = 0
        request_ids = set()
        delivery_snapshot = None
        status_reads = 0

        async def submit(self, request):
            assert request.target == target
            if lost_response and self.submitted:
                assert request.request_id in self.request_ids
                return "external-req-1"
            self.submitted = True
            self.submit_count += 1
            assert request.request_id not in self.request_ids
            self.request_ids.add(request.request_id)
            if lost_response:
                raise TimeoutError("accepted but lost reply")
            return "external-req-1"

        async def get_delivery(self, external_request_id):
            self.status_reads += 1
            return self.delivery_snapshot or DeliveryStatus(
                external_request_id, 4, "completed", "candidate-digest"
            )

        async def get_activation(self, actual_target, *, skill_key):
            if not self.submitted:
                return SkillActivation(
                    actual_target,
                    skill_key,
                    "artifact-v1",
                    "sha256:old",
                    1,
                    (),
                    datetime.now(timezone.utc),
                )
            return SkillActivation(
                actual_target,
                skill_key,
                "artifact-v2",
                "sha256:abc",
                2,
                ((override.override_id, override.revision),),
                datetime.now(timezone.utc),
            )

    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="skill-secret",
            memory_skill_enabled=True,
            memory_skill_delivery_enabled=True,
            memory_skill_proposal_threshold=1,
        )
    )
    memory.use_access_policy(Policy())
    skill = SkillMemory(memory)
    delivery = Delivery()
    skill.use_delivery(delivery)
    await memory.start()
    try:
        entry = await memory.remember(
            access,
            target=scope,
            memory_key="style",
            content="Use concise headings",
            category="preference",
            request_id="remember-1",
        )
        override = await skill.correct(
            access,
            target=scope,
            skill_key="writer",
            rule_key="headings",
            condition="When creating reports",
            old_behavior="Use long headings",
            new_behavior="Use concise headings",
            evidence=(
                ContextReference(
                    "memory", entry.entry_id, scope, entry.generation, entry.revision
                ),
            ),
            request_id="correct-1",
        )
        assert override.status == "active"
        activation = await delivery.get_activation(target, skill_key="writer")
        draft = await skill.propose_if_ready(
            access, activation=activation, request_id="auto"
        )
        assert draft and not delivery.submitted
        proposal = await skill.propose(
            access,
            target=target,
            skill_key="writer",
            base_artifact_id="artifact-v1",
            expected_activation_generation=1,
            override_refs=((override.override_id, override.revision),),
            request_id="propose-1",
        )
        assert proposal == draft
        assert (
            await skill.validate_proposal(access, proposal_id=proposal.proposal_id)
        ).valid
        if lost_response:
            with pytest.raises(TimeoutError):
                await skill.submit(access, proposal_id=proposal.proposal_id)
            async with sessions() as db:
                pending = await db.get(SkillDeliveryRow, proposal.proposal_id)
                assert (
                    pending.status == "submitting"
                    and pending.external_request_id in delivery.request_ids
                )
        receipt = await skill.submit(access, proposal_id=proposal.proposal_id)
        assert receipt == DeliveryReceipt(proposal.proposal_id, "external-req-1")
        assert await skill.submit(access, proposal_id=proposal.proposal_id) == receipt
        assert delivery.submit_count == 1
        delivery.delivery_snapshot = DeliveryStatus(
            "external-req-1", 4, "completed", "candidate-digest"
        )
        status = await skill.sync_delivery(access, proposal_id=proposal.proposal_id)
        assert status.local_state == "completed"
        assert status.delivery is not None and status.delivery.status_sequence == 4
        assert status.delivery.candidate_digest == "candidate-digest"
        assert delivery.status_reads == 1
        async with sessions() as session:
            saved = await session.get(SkillProposalRow, proposal.proposal_id)
            saved_delivery = await session.get(SkillDeliveryRow, proposal.proposal_id)
            assert saved_delivery.candidate_digest == "candidate-digest"
            assert saved_delivery.result_refs == []
            activation = (
                await session.execute(
                    select(SkillActivationRow).where(
                        SkillActivationRow.target_id == target.target_id
                    )
                )
            ).scalar_one()
            assert saved.status == "completed"
            assert activation.artifact_id == "artifact-v2"
        delivery.delivery_snapshot = DeliveryStatus(
            "external-req-1", 4, "completed", "different-digest"
        )
        with pytest.raises(RevisionConflictError, match="same status sequence"):
            await skill.sync_delivery(access, proposal_id=proposal.proposal_id)
        delivery.delivery_snapshot = DeliveryStatus(
            "external-req-1", 3, "reviewing", "stale-digest"
        )
        stale = await skill.sync_delivery(access, proposal_id=proposal.proposal_id)
        assert stale.delivery is not None
        assert stale.delivery.status_sequence == 4
        assert stale.delivery.candidate_digest == "candidate-digest"
        assert (
            await skill.propose_if_ready(
                access,
                activation=await delivery.get_activation(target, skill_key="writer"),
                request_id="included",
            )
            is None
        )
        for generation, artifact in [(3, "artifact-v1"), (4, "artifact-v3")]:

            async def authoritative(
                actual_target, *, skill_key, identity=artifact, seq=generation
            ):
                return SkillActivation(
                    actual_target,
                    skill_key,
                    identity,
                    "sha256:" + identity,
                    seq,
                    (),
                    datetime.now(timezone.utc),
                )

            delivery.get_activation = authoritative
            await skill.sync_delivery(
                access,
                proposal_id=proposal.proposal_id,
            )
            async with sessions() as db:
                current = await db.scalar(select(SkillActivationRow))
                assert (current.activation_generation, current.artifact_id) == (
                    generation,
                    artifact,
                )

        # A malformed target must not inherit its scope or generation from an override.
        async with sessions() as db, db.begin():
            row = await db.get(SkillProposalRow, proposal.proposal_id)
            missing = "generation" if lost_response else "scope_id"
            row.target = {
                key: value for key, value in row.target.items() if key != missing
            }
        assert (
            await skill.get_proposal(access, proposal_id=proposal.proposal_id) is None
        )
    finally:
        await memory.stop()
        await engine.dispose()
