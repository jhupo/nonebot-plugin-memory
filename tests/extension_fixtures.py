from datetime import datetime, timedelta, timezone

import nonebot_plugin_orm as orm
import pytest_asyncio
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import (
    Memory,
    MemoryAccess,
    MemoryConfig,
    MemoryScope,
)
from nonebot_plugin_memory.extensions import MemoryEvent


class HostPolicy:
    def __init__(self, access):
        self.access = access

    async def resolve(self, *, grant_id, policy_version):
        assert grant_id == self.access.grant_id
        assert policy_version == self.access.policy_version
        return self.access

    async def check(self, access, *, action, scope):
        assert scope in access.readable_scopes


class AuditExtension:
    name = "audit"
    event_types = frozenset({"entry.changed", "scope.cleared"})
    handler_version = "1"
    task_types = frozenset({"refresh"})

    def __init__(self):
        self.events = []

    async def start(self, context):
        self.started_as = context.name

    async def stop(self, context):
        self.stopped_as = context.name

    async def on_event(self, event: MemoryEvent, *, access: MemoryAccess):
        self.events.append((event.event_type, event.object_id, access.principal_id))

    async def erase(self, event: MemoryEvent):
        self.erased = (event.event_type, event.object_id)

    async def run_task(self, task_type, payload, *, job_id, access, context):
        if not hasattr(self, "tasks"):
            self.tasks = []
        self.tasks.append((task_type, payload, job_id))


@pytest_asyncio.fixture
async def event_memory(tmp_path, monkeypatch):
    engine = create_async_engine(
        "sqlite+aiosqlite:///" + (tmp_path / "events.db").as_posix()
    )
    async with engine.begin() as connection:
        await connection.run_sync(orm.Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(orm, "get_session", sessions)
    scope = MemoryScope("tenant", "one")
    access = MemoryAccess(
        "person",
        "conversation",
        ("person",),
        (scope,),
        (scope,),
        frozenset(
            {
                "remember",
                "clear_scope",
                "get_erasure_status",
                "extension:audit:event",
                "extension:audit:read_trace",
                "extension:audit:task:refresh",
                "record_turn",
                "seal_trace",
            }
        ),
        "policy-v1",
        "grant-v1",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "correlation-1",
    )
    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="event-test-secret", memory_retention={"trace_days": 30}
        )
    )
    memory.use_access_policy(HostPolicy(access))
    extension = AuditExtension()
    from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table

    table = Table(
        "audit_facts",
        MetaData(),
        Column("id", String, primary_key=True),
        Column("scope_id", String, nullable=False),
        Column("generation", Integer),
        Column("expires_at", DateTime(timezone=True)),
    )
    async with sessions.begin() as db:
        await (await db.connection()).run_sync(table.create)
    extension.tables = (table,)
    memory.register_extension(extension)
    await memory.start()
    try:
        yield memory, access, scope, extension, sessions
    finally:
        await memory.stop()
        await engine.dispose()
