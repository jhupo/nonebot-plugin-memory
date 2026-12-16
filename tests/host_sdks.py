"""Optional offline integration tests; no network model, credentials or SDK in the library."""

from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone

import pytest
from agents import (
    Agent,
    Model,
    ModelResponse,
    RunConfig,
    RunHooks,
    Runner,
    SQLiteSession,
    Usage,
)
from agents.run_config import ModelInputData
from openai.types.responses import ResponseOutputMessage, ResponseOutputText
from pydantic_ai import Agent as OtherAgent
from pydantic_ai.models.test import TestModel as OfflineModel
from sqlalchemy import select

from examples.host_context import render_instructions
from nonebot_plugin_memory import ContextBudget, MemoryQuery, Turn, TurnSegment
from nonebot_plugin_memory.storage.models import TurnRow


class Capture(Model):
    def __init__(self):
        self.requests = []

    async def get_response(self, system_instructions, input, **kwargs):
        self.requests.append((system_instructions, deepcopy(input)))
        message = ResponseOutputMessage(
            id="m",
            role="assistant",
            status="completed",
            type="message",
            content=[
                ResponseOutputText(text="done", annotations=[], type="output_text")
            ],
        )
        return ModelResponse(output=[message], usage=Usage(), response_id=None)

    def stream_response(self, *args, **kwargs):
        raise NotImplementedError


class Observer(RunHooks):
    calls = 0

    async def on_llm_end(self, context, agent, response):
        self.calls += 1


@pytest.mark.asyncio
async def test_native_filters_and_session_do_not_persist_injected_memory(running):
    memory, host, sessions = running
    access = replace(host.access, actions=host.access.actions | {"context.compose"})
    entry = await memory.remember(
        access,
        target=host.scope,
        memory_key="lang",
        content="Use Rust",
        category="fact",
        request_id="lang",
    )

    async def instructions():
        context = await memory.context.compose(
            access, budget=ContextBudget(1000, 500, {}, len)
        )
        return render_instructions(
            "base", {}, context, count_tokens=len, max_tokens=1000
        )

    async def final_filter(data):
        return ModelInputData(
            input=deepcopy(data.model_data.input), instructions=await instructions()
        )

    config = RunConfig(call_model_input_filter=final_filter, tracing_disabled=True)
    model = Capture()
    agent = Agent(name="host", instructions="base", model=model)
    observer = Observer()
    session = SQLiteSession("local")
    try:
        await session.add_items([{"role": "user", "content": "previous"}])
        for _ in range(2):
            result = await Runner.run(
                agent, "hello", run_config=config, hooks=observer, session=session
            )
            assert result.final_output == "done"
            assert model.requests[-1][0].count("Use Rust") == 1
        assert observer.calls == 2 and agent.instructions == "base"
        assert "previous" in str(model.requests[0][1]) and "Use Rust" not in str(
            await session.get_items()
        )
        other = OtherAgent(
            OfflineModel(custom_output_text="done"), instructions=instructions
        )
        other_result = await other.run("hello")
        assert other_result.all_messages()[0].instructions == model.requests[-1][0]
        turn = Turn(
            "answer",
            "source",
            "assistant",
            "bot",
            access.audience,
            datetime.now(timezone.utc),
            (TurnSegment("text", result.final_output, allowed_domains={"memory"}),),
        )
        for rid in ("first", "replay"):
            await memory.record_turn(access, turn, target=host.scope, request_id=rid)
        async with sessions() as db:
            assert (await db.scalars(select(TurnRow.turn_id))).all() == ["answer"]
        await memory.forget(access, entry_id=entry.entry_id, request_id="forget")
        assert not (await memory.search(access, MemoryQuery())).hits
        await Runner.run(agent, "hello", run_config=config, session=session)
        assert model.requests[-1][0] == "base" and "Use Rust" not in str(
            model.requests[-1][1]
        )
    finally:
        session.close()


@pytest.mark.asyncio
async def test_shared_agent_concurrent_requests_revocation_and_cancellation(running):
    import asyncio

    from nonebot_plugin_memory import AccessDeniedError, MemoryScope

    memory, host, sessions = running
    revoked = set()

    async def check(access, *, action, scope):
        if access.grant_id in revoked or scope.key != access.principal_id:
            raise AccessDeniedError("grant revoked")

    host.check = check
    model = Capture()
    agent = Agent(name="shared", instructions="base", model=model)

    async def prepare(user):
        scope = MemoryScope("personal", user)
        access = replace(
            host.access,
            principal_id=user,
            grant_id=user,
            audience=(user,),
            readable_scopes=(scope,),
            writable_scopes=(scope,),
            actions=host.access.actions | {"context.compose"},
        )
        await memory.remember(
            access,
            target=scope,
            memory_key="lang",
            content="only-" + user,
            category="preference",
            request_id="remember",
        )

        async def request(data):
            context = await memory.context.compose(
                access, budget=ContextBudget(1000, 500, {}, len)
            )
            return ModelInputData(
                input=deepcopy(data.model_data.input),
                instructions=render_instructions(
                    "base", {}, context, count_tokens=len, max_tokens=1000
                ),
            )

        return RunConfig(call_model_input_filter=request, tracing_disabled=True)

    a, b = await prepare("alpha"), await prepare("beta")
    await asyncio.gather(
        Runner.run(agent, "first", run_config=a),
        Runner.run(agent, "second", run_config=b),
    )
    for instructions, inputs in model.requests:
        expected, other = (
            ("alpha", "beta") if "first" in str(inputs) else ("beta", "alpha")
        )
        assert (
            "only-" + expected in instructions and "only-" + other not in instructions
        )
    revoked.add("alpha")
    with pytest.raises(AccessDeniedError):
        await Runner.run(agent, "revoked", run_config=a)
    await Runner.run(agent, "allowed", run_config=b)
    assert len(model.requests) == 3 and "only-beta" in model.requests[-1][0]
    entered = asyncio.Event()

    async def blocked(data):
        entered.set()
        await asyncio.Event().wait()

    task = asyncio.create_task(
        Runner.run(
            agent,
            "cancel",
            run_config=RunConfig(
                call_model_input_filter=blocked, tracing_disabled=True
            ),
        )
    )
    await asyncio.wait_for(entered.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(model.requests) == 3 and agent.instructions == "base"
    async with sessions() as db:
        assert await db.scalar(select(TurnRow)) is None


def test_openai_agents_example_runs_without_credentials(tmp_path):
    """Exercise the documented entry point, not a reimplementation of its filter."""
    import os
    import subprocess
    import sys
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    env = dict(
        os.environ,
        PYTHONPATH=os.pathsep.join((str(root), str(root / "src"))),
        PYTHONUTF8="1",
    )
    env.pop("OPENAI_API_KEY", None)
    result = subprocess.run(
        [sys.executable, "-m", "examples.openai_agents"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        encoding="utf-8",
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Your preferred programming language is Rust." in result.stdout
    assert "Trace: sealed, revision=2" in result.stdout
