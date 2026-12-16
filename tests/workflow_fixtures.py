"""Integration coverage for durable processing, without network model calls."""

import json
from datetime import datetime, timedelta, timezone

import nonebot_plugin_orm as orm
import pytest_asyncio
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import (
    AccessDeniedError,
    Memory,
    MemoryAccess,
    MemoryConfig,
    MemoryScope,
    Turn,
    TurnSegment,
)


class Host:
    def __init__(self):
        self.scope = MemoryScope("account", "one")
        self.access = MemoryAccess(
            "p",
            "c",
            ("p",),
            (self.scope,),
            (self.scope,),
            frozenset(
                {
                    "remember",
                    "search",
                    "record_turn",
                    "seal_trace",
                    "extract",
                    "consolidate",
                    "get_entry",
                    "forget",
                    "get_erasure_status",
                    "clear_scope",
                    "list_candidates",
                }
            ),
            "v",
            "grant",
            datetime.now(timezone.utc) + timedelta(hours=1),
            "r",
        )
        self.calls = []
        self.hook = None
        self.revoked = False

    async def resolve(self, *, grant_id, policy_version):
        if self.revoked:
            raise AccessDeniedError("revoked")
        assert (grant_id, policy_version) == ("grant", "v")
        return self.access

    async def check(self, access, *, action, scope):
        assert scope == self.scope

    async def generate_structured(self, *, purpose, system, user):
        self.calls.append(purpose)
        assert "private" not in user
        payload = json.loads(user[user.index("{") :])
        if self.hook:
            await self.hook()
        if purpose == "extraction":
            assert payload["segments"][0]["segment_index"] == 1
            return {
                "rollout_summary": "summary",
                "raw_memory": "notes",
                "rollout_slug": "lang",
                "candidates": [
                    {
                        "candidate_key": "local",
                        "memory_key": "lang",
                        "content": "Rust",
                        "category": "preference",
                        "basis": "explicit",
                        "confidence": 0.95,
                        "outcome": "not_applicable",
                        "observed_at": None,
                        "evidence": [
                            {"turn_id": "t1", "segment_index": 1, "quote": "Rust"}
                        ],
                    }
                ],
            }
        cid = payload["candidates"][0]["candidate_id"]
        entry = next(iter(payload["entries"]), {})
        return {
            "decisions": [
                {
                    "candidate_ids": [cid],
                    "evidence_candidate_ids": [cid],
                    "memory_key": "lang",
                    "target_entry_id": entry.get("entry_id"),
                    "expected_revision": entry.get("expected_revision"),
                    "action": "upsert",
                    "content": "Rust",
                    "category": "preference",
                    "reason": "preference",
                }
            ]
        }


@pytest_asyncio.fixture
async def running(tmp_path, monkeypatch):
    engine = create_async_engine(
        "sqlite+aiosqlite:///" + (tmp_path / "test.db").as_posix()
    )
    async with engine.begin() as conn:
        await conn.run_sync(orm.Model.metadata.create_all)
    sessions = async_sessionmaker(engine)
    monkeypatch.setattr(orm, "get_session", sessions)
    host = Host()
    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="secret",
            memory_extraction_enabled=True,
            memory_retention={"trace_days": 10},
            memory_worker={"poll_seconds": 60},
        )
    )
    memory.use_model(host)
    memory.use_access_policy(host)
    await memory.start()
    try:
        yield memory, host, sessions
    finally:
        await memory.stop()
        await engine.dispose()


async def enqueue(memory, host):
    turn = Turn(
        "t1",
        "event",
        "user",
        "p",
        ("p",),
        datetime.now(timezone.utc),
        (
            TurnSegment("text", "private", allowed_domains={"skill"}),
            TurnSegment("text", "我用 Rust", allowed_domains={"memory"}),
        ),
    )
    receipt = await memory.record_turn(
        host.access, turn, target=host.scope, request_id="turn"
    )
    return await memory.seal_trace(
        host.access, trace_id=receipt.trace_id, reason="done", request_id="seal"
    )
