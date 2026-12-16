from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from nonebot_plugin_memory import AccessDeniedError
from nonebot_plugin_memory.exceptions import IdempotencyConflictError
from nonebot_plugin_memory.extensions import ExtensionContext
from nonebot_plugin_memory.storage.models import EventRow, JobRow, TurnRow
from nonebot_plugin_memory.traces import Turn, TurnSegment


@pytest.mark.asyncio
async def test_events_run_without_distillation_and_are_transactional(event_memory):
    memory, access, scope, extension, sessions = event_memory
    entry = await memory.remember(
        access,
        target=scope,
        memory_key="format",
        content="Use ISO dates",
        category="preference",
        request_id="remember-1",
    )
    async with sessions() as session:
        event = await session.scalar(select(EventRow))
        job = await session.scalar(select(JobRow))
    assert (event.kind, event.object_type, event.object_id) == (
        "entry.changed",
        "entry",
        entry.entry_id,
    )
    assert job.kind == "event" and job.domain == "audit"
    assert extension.started_as == "audit"
    assert not memory.config.memory_extraction_enabled

    assert await memory._runtime.run_one("fast")
    assert extension.events == [("entry.changed", entry.entry_id, "person")]
    async with sessions() as session:
        assert (await session.get(JobRow, job.job_id)).state == "succeeded"
    assert not await memory._runtime.run_one("fast")


@pytest.mark.asyncio
async def test_clear_invalidates_pending_events_for_the_old_generation(event_memory):
    memory, access, scope, extension, sessions = event_memory
    await memory.remember(
        access,
        target=scope,
        memory_key="format",
        content="Use ISO dates",
        category="preference",
        request_id="remember-1",
    )
    await memory.clear_scope(
        access, target=scope, expected_generation=0, request_id="clear-1"
    )
    async with sessions() as session:
        cleared = await session.scalar(
            select(EventRow).where(EventRow.kind == "scope.cleared")
        )
        cleared_id = cleared.object_id

    assert await memory._runtime.run_one("fast")
    assert await memory._runtime.run_one("fast")
    assert extension.events == [("scope.cleared", cleared_id, "person")]
    async with sessions() as session:
        jobs = (
            await session.scalars(select(JobRow).where(JobRow.kind == "event"))
        ).all()
    assert sorted(job.state for job in jobs) == ["cancelled", "succeeded"]


@pytest.mark.asyncio
async def test_extension_erasure_uses_reserved_worker_and_lifecycle_stops(event_memory):
    memory, access, scope, extension, sessions = event_memory
    await memory.remember(
        access,
        target=scope,
        memory_key="format",
        content="Use ISO dates",
        category="preference",
        request_id="remember-before-clear",
    )
    await memory.clear_scope(
        access, target=scope, expected_generation=0, request_id="clear-lifecycle"
    )
    async with sessions() as session:
        erase_job = await session.scalar(
            select(JobRow).where(JobRow.kind == "extension_erase")
        )
        assert erase_job and erase_job.priority == 100
    for _ in range(2):
        if getattr(extension, "erased", None):
            break
        assert await memory._runtime.run_one("erasure")
    assert extension.erased[0] == "scope.cleared"
    await memory.stop()
    assert extension.stopped_as == "audit"


@pytest.mark.asyncio
async def test_extension_context_filters_trace_by_domain_and_original_audience(
    event_memory,
):
    memory, access, scope, extension, sessions = event_memory
    turn = Turn(
        turn_id="turn-audit",
        source_event_id="source-audit",
        role="user",
        actor_id="person",
        audience=access.audience,
        observed_at=datetime.now(timezone.utc),
        segments=(
            TurnSegment(kind="text", text="audit-visible", allowed_domains={"audit"}),
            TurnSegment(kind="text", text="memory-only", allowed_domains={"memory"}),
        ),
    )
    receipt = await memory.record_turn(
        access, turn, target=scope, request_id="turn-request"
    )
    await memory.seal_trace(
        access,
        trace_id=receipt.trace_id,
        reason="test",
        request_id="seal-request",
    )
    context = ExtensionContext("audit", memory)
    visible = await context.read_trace(access, trace_id=receipt.trace_id)
    assert len(visible) == 1
    assert [segment.text for segment in visible[0].segments] == ["audit-visible"]
    job_id = await context.enqueue(
        access,
        task_type="refresh",
        target=scope,
        idempotency_key="refresh-1",
        payload={"trace_id": receipt.trace_id},
    )
    assert (
        await context.enqueue(
            access,
            task_type="refresh",
            target=scope,
            idempotency_key="refresh-1",
            payload={"trace_id": receipt.trace_id},
        )
        == job_id
    )
    for caller, trace_id in (
        (access, "different"),
        (replace(access, policy_version="changed"), receipt.trace_id),
    ):
        with pytest.raises(IdempotencyConflictError):
            await context.enqueue(
                caller,
                task_type="refresh",
                target=scope,
                idempotency_key="refresh-1",
                payload={"trace_id": trace_id},
            )
    assert await memory._runtime.run_one("general")
    assert extension.tasks == [("refresh", {"trace_id": receipt.trace_id}, job_id)]
    mismatch = replace(access, audience=("other",), grant_id="other-grant")
    with pytest.raises(AccessDeniedError, match="trace audience"):
        await context.read_trace(mismatch, trace_id=receipt.trace_id)

    # A marked turn must be invisible even if its original payload is still present.
    async with sessions() as session, session.begin():
        stored = await session.get(TurnRow, turn.turn_id)
        stored.purged_at = datetime.now(timezone.utc)
    assert await context.read_trace(access, trace_id=receipt.trace_id) == ()


@pytest.mark.asyncio
async def test_idle_seal_then_duplicate_and_late_turn(event_memory):
    from nonebot_plugin_memory.storage.models import TraceRow
    from nonebot_plugin_memory.traces.streams import seal_idle

    memory, access, scope, _, sessions = event_memory
    turn = Turn(
        "idle-turn",
        "s1",
        "user",
        "person",
        access.audience,
        datetime.now(timezone.utc),
        (TurnSegment("text", "hello", allowed_domains={"audit"}),),
        metadata={"extensions": {"audit": {"note": "yes"}, "other": {"note": "no"}}},
    )
    first = await memory.record_turn(access, turn, target=scope, request_id="one")
    assert not await seal_idle(memory)
    async with sessions.begin() as db:
        trace = await db.get(TraceRow, first.trace_id)
        trace.last_active_at = datetime.now(timezone.utc) - timedelta(hours=1)
    assert await seal_idle(memory) == 1 and not await seal_idle(memory)
    visible = await ExtensionContext("audit", memory).read_trace(
        access, trace_id=first.trace_id
    )
    assert visible[0].metadata == {"extensions": {"audit": {"note": "yes"}}}
    duplicate = await memory.record_turn(access, turn, target=scope, request_id="two")
    assert duplicate.duplicate and duplicate.trace_id == first.trace_id
    late = await memory.record_turn(
        access,
        replace(turn, turn_id="late", source_event_id="s2"),
        target=scope,
        request_id="three",
    )
    async with sessions() as db:
        assert (
            await db.get(TraceRow, late.trace_id)
        ).previous_trace_id == first.trace_id
        assert (await db.get(TraceRow, first.trace_id)).end_reason == "idle"


@pytest.mark.asyncio
@pytest.mark.parametrize("violation", [None, "scope", "retention", "foreign_table"])
async def test_extension_inserts_commit_only_with_valid_job(event_memory, violation):
    from nonebot_plugin_memory.storage.models import ScopeRow

    memory, access, scope, extension, sessions = event_memory
    (table,) = extension.tables
    extension.tables = (
        ScopeRow.__table__,
    )  # Changes after startup must not affect the allowlist.

    async def run(task_type, payload, *, job_id, access, context):
        rows = [(table, {"id": job_id})]
        if violation == "scope":
            rows.append((table, {"id": "invalid", "scope_id": "elsewhere"}))
        if violation == "retention":
            rows.append(
                (
                    table,
                    {
                        "id": "invalid",
                        "expires_at": datetime.now(timezone.utc) + timedelta(days=90),
                    },
                )
            )
        if violation == "foreign_table":
            rows.append((ScopeRow.__table__, {}))
        context.transaction(lambda: rows)

    extension.run_task = run
    await memory.remember(
        access,
        target=scope,
        memory_key="key",
        content="record",
        category="fact",
        request_id="init",
    )
    job = await ExtensionContext("audit", memory).enqueue(
        access, task_type="refresh", target=scope, idempotency_key="key", payload={}
    )
    for _ in range(3):
        if not await memory._runtime.run_one("general"):
            break
    async with sessions() as db:
        assert (await db.get(JobRow, job)).state == (
            "cancelled" if violation else "succeeded"
        )
        rows = (await db.execute(select(table))).all()
        if violation:
            assert not rows
        else:
            assert (
                len(rows) == 1
                and rows[0].id == job
                and rows[0].generation == 0
                and rows[0].expires_at
            )


@pytest.mark.asyncio
async def test_extension_declarations_are_frozen_and_tasks_are_reference_only(
    event_memory,
):
    from nonebot_plugin_memory.exceptions import ExtensionUnavailableError

    memory, access, scope, extension, _ = event_memory
    extension.task_types = {"unregistered"}
    context = ExtensionContext("audit", memory)

    async def submit(kind, payload):
        return await context.enqueue(
            access,
            task_type=kind,
            target=scope,
            idempotency_key="refresh",
            payload=payload,
        )

    with pytest.raises(ExtensionUnavailableError):
        await submit("unregistered", {})
    for payload in (
        {"content": "copy"},
        {"trace_id": "unbounded body text"},
        {"entry_revision": True},
    ):
        with pytest.raises(ValueError):
            await submit("refresh", payload)
    await memory.remember(
        access,
        target=scope,
        memory_key="format",
        content="ISO",
        category="fact",
        request_id="format",
    )
    await submit("refresh", {"entry_id": "test-id", "entry_revision": 1})
    assert await memory._runtime.run_one("fast")
    assert await memory._runtime.run_one("general")
    assert extension.tasks[0][0] == "refresh"


@pytest.mark.asyncio
async def test_unconfirmed_extension_cleanup_is_visible_to_caller(event_memory):
    from nonebot_plugin_memory.exceptions import RevisionConflictError

    memory, access, scope, extension, _ = event_memory

    async def failed(event):
        raise RevisionConflictError("cannot confirm cleanup")

    extension.erase = failed
    await memory.remember(
        access,
        target=scope,
        memory_key="x",
        content="test",
        category="fact",
        request_id="write",
    )
    receipt = await memory.clear_scope(
        access, target=scope, expected_generation=0, request_id="clear"
    )
    for _ in range(2):
        assert await memory._runtime.run_one("erasure")
    status = await memory.get_erasure_status(access, erasure_id=receipt.erasure_id)
    assert status.state == "partial" and status.failed_backends == ("extension:audit",)
