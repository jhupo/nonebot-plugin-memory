from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import nonebot_plugin_orm
import pytest
import pytest_asyncio
from nonebot_plugin_orm import Model
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import Memory, MemoryAccess, MemoryConfig, MemoryScope
from nonebot_plugin_memory.exceptions import (
    IdempotencyConflictError,
    RevisionConflictError,
)
from nonebot_plugin_memory.storage.models import (
    EvidenceRow,
    ObservationRow,
    ScopeRow,
    TraceRow,
    TurnRow,
)

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def candidates(monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(nonebot_plugin_orm, "get_session", sessions)
    now = datetime.now(timezone.utc)
    scope_id, trace_id = str(uuid4()), str(uuid4())
    async with sessions.begin() as session:
        session.add(
            ScopeRow(
                scope_id=scope_id,
                deployment="default",
                namespace="test",
                key="a",
                generation=0,
                revision=0,
            )
        )
        session.add(
            TraceRow(
                trace_id=trace_id,
                scope_id=scope_id,
                generation=0,
                stream_key="s",
                status="sealed",
                revision=1,
                last_active_at=now,
            )
        )
        await session.flush()

    class Policy:
        changed = False
        calls = 0

        async def check(self, access, *, action, scope):
            if self.changed:
                self.calls += 1
                if self.calls == 2:
                    async with sessions.begin() as session:
                        turn = await session.get(TurnRow, "candidate-turn")
                        turn.content = [
                            {"text": "edited", "allowed_domains": ["memory"]}
                        ]

    target = MemoryScope("test", "a")
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (target,),
        (target,),
        frozenset({"list_candidates", "accept_candidate", "reject_candidate"}),
        "v",
        "g",
        now + timedelta(hours=1),
        "r",
    )
    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="secret", memory_retention={"trace_days": 30}
        )
    )
    policy = Policy()
    memory.use_access_policy(policy)
    await memory.start()
    try:
        yield memory, access, sessions, scope_id, trace_id, now, policy
    finally:
        await memory.stop()
        await engine.dispose()


async def test_candidate_pagination_is_bound_to_grant_and_scope(candidates):
    memory, access, sessions, scope_id, trace_id, now, policy = candidates
    target = access.readable_scopes[0]
    async with sessions.begin() as session:
        session.add(
            TurnRow(
                turn_id="candidate-turn",
                trace_id=trace_id,
                sequence=1,
                source_event_id="event",
                scope_id=scope_id,
                generation=0,
                stream_key="s",
                source_digest="digest",
                actor_id="p",
                role="user",
                audience=["p"],
                content=[{"text": "source", "allowed_domains": ["memory"]}],
                metadata_json={},
                observed_at=now,
            )
        )
        await session.flush()
        for i in range(3):
            candidate_id = str(uuid4())
            session.add(
                ObservationRow(
                    observation_id=candidate_id,
                    scope_id=scope_id,
                    trace_id=trace_id,
                    extraction_id=trace_id,
                    ordinal=i,
                    revision=1,
                    created_at=now,
                    memory_key=str(i),
                    content=str(i),
                    observed_at=now,
                    status="pending",
                )
            )
            await session.flush()
            session.add(
                EvidenceRow(
                    evidence_id=str(uuid4()),
                    observation_id=candidate_id,
                    turn_id="candidate-turn",
                    segment_index=0,
                    start=0,
                    end=6,
                )
            )

    first = await memory.list_candidates(access, target=target, limit=2)
    assert len(first.items) == 2 and first.next_cursor
    second = await memory.list_candidates(
        access, target=target, limit=2, cursor=first.next_cursor
    )
    assert len(second.items) == 1 and second.next_cursor is None
    assert not {x.candidate_id for x in first.items} & {
        x.candidate_id for x in second.items
    }

    policy.changed = True
    with pytest.raises(RevisionConflictError, match="evidence changed"):
        await memory.list_candidates(access, target=target, limit=2)
    policy.changed = False
    async with sessions.begin() as session:
        await session.execute(
            delete(EvidenceRow).where(
                EvidenceRow.observation_id == first.items[0].candidate_id
            )
        )
    with pytest.raises(RevisionConflictError, match="evidence"):
        await memory.list_candidates(access, target=target, limit=2)
    with pytest.raises(ValueError):
        await memory.list_candidates(
            replace(access, grant_id="other"),
            target=target,
            limit=2,
            cursor=first.next_cursor,
        )
    with pytest.raises(ValueError):
        await memory.list_candidates(
            access, target=target, limit=2, cursor=first.next_cursor[:-2] + "xx"
        )


async def test_reject_candidate_is_revision_checked_and_idempotent(candidates):
    memory, access, sessions, scope_id, trace_id, now, _ = candidates
    candidate_id = str(uuid4())
    async with sessions.begin() as session:
        session.add(
            ObservationRow(
                observation_id=candidate_id,
                scope_id=scope_id,
                trace_id=trace_id,
                extraction_id=trace_id,
                ordinal=0,
                revision=1,
                created_at=now,
                memory_key="x",
                content="candidate",
                observed_at=now,
                status="needs_confirmation",
            )
        )

    first = await memory.reject_candidate(
        access, candidate_id=candidate_id, expected_revision=1, request_id="r"
    )
    assert first.status == "dismissed" and first.revision == 2
    assert (
        await memory.reject_candidate(
            access, candidate_id=candidate_id, expected_revision=1, request_id="r"
        )
        == first
    )
    with pytest.raises(IdempotencyConflictError):
        await memory.reject_candidate(
            access, candidate_id=candidate_id, expected_revision=2, request_id="r"
        )
    with pytest.raises(RevisionConflictError):
        await memory.reject_candidate(
            access, candidate_id=candidate_id, expected_revision=1, request_id="other"
        )


async def test_accept_candidate_requires_evidence_and_is_idempotent(candidates):
    memory, access, sessions, scope_id, trace_id, now, _ = candidates
    candidate_id = str(uuid4())
    async with sessions.begin() as session:
        session.add(
            TurnRow(
                turn_id="t",
                trace_id=trace_id,
                sequence=1,
                source_event_id="ev",
                scope_id=scope_id,
                generation=0,
                stream_key="s",
                source_digest="digest",
                actor_id="p",
                role="user",
                audience=["p"],
                content=[
                    {
                        "kind": "text",
                        "text": "I prefer Chinese",
                        "allowed_domains": ["memory"],
                    }
                ],
                metadata_json={},
                observed_at=now,
            )
        )
        session.add(
            ObservationRow(
                observation_id=candidate_id,
                scope_id=scope_id,
                trace_id=trace_id,
                extraction_id=trace_id,
                ordinal=0,
                revision=1,
                created_at=now,
                category="preference",
                memory_key="language",
                content="Chinese",
                observed_at=now,
                status="needs_confirmation",
            )
        )

    with pytest.raises(RevisionConflictError):
        await memory.accept_candidate(
            access, candidate_id=candidate_id, expected_revision=1, request_id="r"
        )
    async with sessions.begin() as session:
        session.add(
            EvidenceRow(
                evidence_id=str(uuid4()),
                observation_id=candidate_id,
                turn_id="t",
                segment_index=0,
                start=9,
                end=16,
            )
        )
    first = await memory.accept_candidate(
        access, candidate_id=candidate_id, expected_revision=1, request_id="r"
    )
    assert first.content == "Chinese" and first.category == "preference"
    again = await memory.accept_candidate(
        access, candidate_id=candidate_id, expected_revision=1, request_id="r"
    )
    assert again.entry_id == first.entry_id and again.revision == first.revision
    with pytest.raises(RevisionConflictError):
        await memory.accept_candidate(
            access, candidate_id=candidate_id, expected_revision=1, request_id="other"
        )
