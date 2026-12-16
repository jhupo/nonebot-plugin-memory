import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from nonebot_plugin_orm import Model
from sqlalchemy import inspect, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory.storage.models import JobRow
from nonebot_plugin_memory.tasks import claim, finish, renew, retry


@pytest.mark.asyncio
async def test_priority_and_stale_lease():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    now = datetime.now(timezone.utc)
    async with sessions.begin() as session:
        for name, priority in (("slow", 1), ("erasure", 10)):
            session.add(
                JobRow(
                    job_id=name,
                    domain="memory",
                    kind=name,
                    priority=priority,
                    dedupe_key=name,
                    state="pending",
                    policy_version="v1",
                    source={},
                    run_at=now,
                    lease_token=0,
                    attempts=0,
                )
            )
    async with sessions.begin() as session:
        first = await claim(session, owner="a", now=now, duration=timedelta(seconds=2))
        assert first and first.job_id == "erasure"
    async with sessions.begin() as session:
        second = await claim(
            session,
            owner="b",
            now=now + timedelta(seconds=3),
            duration=timedelta(seconds=3),
        )
        assert second and second.token == first.token + 1
        assert first.attempts == 1 and second.attempts == 2
        assert not await finish(session, first, now=now + timedelta(seconds=3))
        assert await renew(
            session,
            second,
            now=now + timedelta(seconds=4),
            duration=timedelta(seconds=4),
        )
        assert await finish(session, second, now=now + timedelta(seconds=5))
    await engine.dispose()


@pytest.mark.asyncio
async def test_claim_can_select_a_priority_class_for_weighted_slots():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    now = datetime.now(timezone.utc)
    async with sessions.begin() as session:
        for job_id, priority in (("index", 70), ("event", 50), ("distill", 10)):
            session.add(
                JobRow(
                    job_id=job_id,
                    domain="memory",
                    kind=job_id,
                    priority=priority,
                    dedupe_key=job_id,
                    state="pending",
                    policy_version="v1",
                    source={},
                    run_at=now,
                    lease_token=0,
                    attempts=0,
                )
            )
    async with sessions.begin() as session:
        lease = await claim(
            session,
            owner="fast-slot",
            now=now,
            duration=timedelta(seconds=30),
            priorities=(50,),
        )
        assert lease and lease.job_id == "event"
    await engine.dispose()


@pytest.mark.asyncio
async def test_retry_respects_limit_and_due_time():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    now = datetime.now(timezone.utc)
    async with sessions.begin() as session:
        session.add(
            JobRow(
                job_id="j",
                domain="memory",
                kind="test",
                priority=0,
                dedupe_key="j",
                state="pending",
                policy_version="v1",
                source={},
                run_at=now,
                lease_token=0,
                attempts=0,
            )
        )
    async with sessions.begin() as session:
        lease = await claim(session, owner="a", now=now, duration=timedelta(seconds=30))
        assert await retry(
            session,
            lease,
            now=now,
            run_at=now + timedelta(seconds=5),
            error_kind="temporary",
            max_attempts=2,
        )
    async with sessions.begin() as session:
        assert (
            await session.execute(select(JobRow.state))
        ).scalar_one() == "retry_wait"
        assert (
            await claim(session, owner="b", now=now, duration=timedelta(seconds=30))
            is None
        )
        lease = await claim(
            session,
            owner="b",
            now=now + timedelta(seconds=5),
            duration=timedelta(seconds=30),
        )
        assert await retry(
            session,
            lease,
            now=now + timedelta(seconds=5),
            run_at=now + timedelta(seconds=10),
            error_kind="temporary",
            max_attempts=2,
        )
        assert (await session.execute(select(JobRow.state))).scalar_one() == "failed"
    await engine.dispose()


def _migration_modules():
    root = Path(__file__).parents[1] / "src/nonebot_plugin_memory/migrations"
    modules = []
    for filename in (
        "0001_initial.py",
        "0002_runtime.py",
        "0003_skill_delivery_results.py",
        "0004_memory_event_contract.py",
        "0005_turn_audience.py",
        "0006_trace_origin.py",
        "0007_skill_partition.py",
        "0008_retention.py",
        "0009_event_targets.py",
        "0010_lexical.py",
    ):
        spec = importlib.util.spec_from_file_location(
            f"migration_{filename}", root / filename
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        modules.append(module)
    return modules


@pytest.mark.asyncio
async def test_initial_migration_matches_registered_tables():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    modules = _migration_modules()

    def run(connection):
        with Operations.context(MigrationContext.configure(connection)):
            for module in modules:
                module.upgrade()
            assert set(inspect(connection).get_table_names()) == set(
                Model.metadata.tables
            )
            for module in reversed(modules):
                module.downgrade()
            assert inspect(connection).get_table_names() == []

    async with engine.begin() as connection:
        await connection.run_sync(run)
    await engine.dispose()


@pytest.mark.asyncio
async def test_migration_columns_match_models():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    modules = _migration_modules()

    def run(connection):
        context = MigrationContext.configure(connection)
        with Operations.context(context):
            for module in modules:
                module.upgrade()
        columns = {
            c["name"]: c for c in inspect(connection).get_columns("memory_events")
        }
        for key in ("object_id", "object_type"):
            assert columns[key]["default"] is None and not columns[key]["nullable"]
        differences = compare_metadata(context, Model.metadata)
        assert differences == []

    async with engine.begin() as connection:
        await connection.run_sync(run)
    await engine.dispose()


@pytest.mark.asyncio
async def test_slow_general_job_does_not_exhaust_fast_and_erasure_slots(event_memory):
    import asyncio

    from nonebot_plugin_memory.extensions import ExtensionContext

    memory, access, scope, extension, _ = event_memory
    entered, release = asyncio.Event(), asyncio.Event()

    async def slow(task_type, payload, *, job_id, access, context):
        entered.set()
        await release.wait()

    extension.run_task = slow
    await memory.remember(
        access,
        target=scope,
        memory_key="active",
        category="fact",
        content="one",
        request_id="create",
    )
    assert await memory._runtime.run_one("fast")
    context = ExtensionContext("audit", memory)
    for i in range(2):
        await context.enqueue(
            access,
            task_type="refresh",
            target=scope,
            idempotency_key=str(i),
            payload={},
        )
    slow_job = asyncio.create_task(memory._runtime.run_one("general"))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        assert not await memory._runtime.run_one("general")
        await memory.remember(
            access,
            target=scope,
            memory_key="active",
            category="fact",
            content="two",
            request_id="change",
        )
        assert await memory._runtime.run_one("fast")
        receipt = await memory.clear_scope(
            access, target=scope, expected_generation=0, request_id="clear"
        )
        for _ in range(2):
            assert await memory._runtime.run_one("erasure")
        status = await memory.get_erasure_status(access, erasure_id=receipt.erasure_id)
        assert status.state == "completed"
    finally:
        release.set()
        await slow_job
