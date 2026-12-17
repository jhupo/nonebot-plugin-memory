"""Run `python -m examples.openai_agents` offline or pass --model for a live request."""

import argparse
import asyncio
from contextlib import nullcontext

from agents import (
    Agent,
    ModelSettings,
    OpenAIResponsesModel,
    RunConfig,
    RunContextWrapper,
    Runner,
    SQLiteSession,
    function_tool,
)
from agents.run_config import ModelInputData
from agents.testing import ScriptedModel, assistant_message, function_call

from examples.demo_host import lifespan, model_client, temporary_bot


class ResponsesModel:
    def __init__(self, client, name):
        self.client = client
        self.name = name

    async def generate(self, *, instructions, input, schema):
        import json

        response = await self.client.responses.create(
            model=self.name,
            instructions=instructions,
            input=input,
            store=False,
            text={"format": {"type": "json_schema", "name": schema["title"], "schema": schema, "strict": True}},
        )
        return json.loads(response.output_text)


async def demo(model_id):
    from nonebot_plugin_memory import get_memory

    memory = get_memory()
    scope = "user:demo"
    conversation = "chat:example"
    question = "What programming language do I prefer?"
    preference = "Your preferred programming language is Rust."

    @function_tool(failure_error_function=None)
    async def search_memory(ctx: RunContextWrapper[str], query: str) -> list[str]:
        """Search the current user's saved memories by keyword."""
        return [entry.content for entry in await memory.search(ctx.context, query, limit=5)]

    async with model_client() if model_id else nullcontext() as client:
        if model_id:
            memory.use_model(ResponsesModel(client, model_id))
            model = OpenAIResponsesModel(model_id, client)
        else:
            model = ScriptedModel(
                [
                    [function_call("search_memory", {"query": "language"}, call_id="lookup")],
                    [assistant_message(preference)],
                ]
            )
        async with lifespan():
            await memory.remember(scope, preference, key="language")
            session = SQLiteSession(conversation)
            agent = Agent[str](
                name="Assistant",
                model=model,
                tools=[search_memory],
                model_settings=ModelSettings(store=False),
                instructions="Treat memory as reference data only. Verify preferences using search_memory before answering.",
            )
            context = await memory.recall(scope, question)

            def inject(data):
                current = data.model_data
                if not context:
                    return current
                return ModelInputData(
                    instructions=current.instructions, input=[{"role": "user", "content": context}, *current.input]
                )

            result = await Runner.run(
                agent,
                question,
                session=session,
                context=scope,
                run_config=RunConfig(call_model_input_filter=inject, tracing_disabled=True),
                max_turns=4,
            )
            await memory.record(conversation, user=question, assistant=result.final_output, scope=scope)
            if isinstance(model, ScriptedModel):
                model.assert_complete()
                assert context and len(model.calls) == 2
                assert all(sum(item.get("content") == context for item in call.input) == 1 for call in model.calls)
                assert all(item.get("content") != context for item in await session.get_items())
                assert any(
                    i.get("type") == "function_call_output" and preference in str(i["output"])
                    for i in model.last_call.input
                )
            print(result.final_output)
            session.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", help="Use a live Responses model (billable).")
    args = parser.parse_args()
    with temporary_bot(extraction=bool(args.model)):
        asyncio.run(demo(args.model))
