"""Run `python -m examples.extraction` to exercise both model calls without a network."""

import asyncio
import json

from examples.demo_host import lifespan, temporary_bot


class DemoModel:
    async def generate(self, *, instructions, input, schema):
        data = json.loads(input)
        if "turns" in data:
            return {
                "candidates": [
                    {
                        "turn_id": data["turns"][0]["turn_id"],
                        "role": "user",
                        "quote": "prefer Rust",
                        "content": "The user prefers Rust.",
                    }
                ]
            }
        return {
            "decisions": [
                {"candidate_ids": [0], "action": "add", "target_id": None, "content": "The user prefers Rust."}
            ]
        }


async def main():
    from nonebot_plugin_memory import get_memory

    memory = get_memory()
    memory.use_model(DemoModel())
    async with lifespan():
        await memory.record("chat", user="I prefer Rust.", assistant="Noted.")
        await memory.extract("chat")
        assert (await memory.search("chat", "Rust"))[0].content == "The user prefers Rust."
        print(await memory.recall("chat", "Rust"))


if __name__ == "__main__":
    with temporary_bot(extraction=True):
        asyncio.run(main())
