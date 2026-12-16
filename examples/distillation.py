"""Two-stage extraction and injection. Offline unless --model is given."""

import argparse
import asyncio
import json
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone

from examples.demo_host import lifespan, model_client, temporary_bot


class OfflineModel:
    """A deterministic ModelClient for one fixture, not a general-purpose extractor."""

    async def generate_structured(self, *, purpose, system, user):
        # Only this test double parses the fixture. A real client forwards both prompts.
        print(f"Model: {purpose}")
        payload = json.loads(user.rsplit("\n", 1)[1])
        if purpose == "extraction":
            (segment,) = payload["segments"]
            quote = segment["visible"][0]["text"]
            return {
                "rollout_summary": "The user specified a response preference.",
                "rollout_slug": "reply-style",
                "raw_memory": quote,
                "candidates": [
                    {
                        "candidate_key": "style",
                        "memory_key": "reply_style",
                        "content": quote,
                        "category": "preference",
                        "basis": "explicit",
                        "confidence": 0.95,
                        "observed_at": None,
                        "outcome": "not_applicable",
                        "evidence": [
                            {
                                "turn_id": segment["turn_id"],
                                "segment_index": segment["segment_index"],
                                "quote": quote,
                            }
                        ],
                    }
                ],
            }
        if purpose == "consolidation":
            (candidate,) = payload["candidates"]
            return {
                "decisions": [
                    {
                        "candidate_ids": [candidate["candidate_id"]],
                        "memory_key": candidate["memory_key"],
                        "action": "upsert",
                        "target_entry_id": None,
                        "expected_revision": None,
                        "category": candidate["category"],
                        "content": candidate["content"],
                        "evidence_candidate_ids": [candidate["candidate_id"]],
                        "reason": "The user explicitly requested this style.",
                    }
                ]
            }
        if purpose == "summary":
            (entry,) = payload
            return {
                "content": entry["content"],
                "entry_refs": [
                    {"entry_id": entry["entry_id"], "revision": entry["revision"]}
                ],
            }
        raise ValueError(purpose)


class LiveModel:
    """Forward the actual prompts. Never replace failed model output with a fixture."""

    def __init__(self, client, model_id):
        self.client = client
        self.model_id = model_id

    async def generate_structured(self, *, purpose, system, user):
        response = await self.client.responses.create(
            model=self.model_id,
            instructions=system,
            input=user,
            text={"format": {"type": "json_object"}},
            max_output_tokens=2048,
            store=False,
        )
        if response.status != "completed" or not response.output_text:
            raise RuntimeError(f"Incomplete {purpose} response")
        print(f"Model: {purpose} ({response.model})")
        return json.loads(response.output_text)


async def demo(model_id: str | None) -> None:
    from nonebot_plugin_memory import (
        AccessDeniedError,
        BackgroundPolicy,
        MemoryAccess,
        MemoryScope,
        get_memory,
    )

    memory = get_memory()
    scope = MemoryScope("account", "demo")
    review = memory.config.memory_review.memory == "manual"
    access = MemoryAccess(
        principal_id="demo",
        conversation_key="private",
        audience=("demo",),
        readable_scopes=(scope,),
        writable_scopes=(scope,),
        actions=frozenset(
            {
                "record_turn",
                "seal_trace",
                "extract",
                "consolidate",
                "search",
                "context.compose",
                "context.summarize",
            }
            | ({"list_candidates", "accept_candidate"} if review else set())
        ),
        policy_version="v1",
        grant_id="demo-grant",
        expires_at=datetime.now(timezone.utc) + timedelta(minutes=5),
        correlation_id="run-1",
    )

    class DemoPolicy(BackgroundPolicy):
        async def resolve(self, *, grant_id, policy_version):
            # Production: look up the live, revocable grant in the host's own store.
            if (grant_id, policy_version) != (access.grant_id, access.policy_version):
                raise AccessDeniedError("unknown grant")
            return access

        async def check(self, grant, *, action, scope):
            if (
                grant != access
                or scope not in access.readable_scopes
                or action not in access.actions
            ):
                raise AccessDeniedError("outside demo grant")

    memory.use_access_policy(DemoPolicy())
    async with model_client() if model_id else nullcontext() as client:
        memory.use_model(LiveModel(client, model_id) if model_id else OfflineModel())
        async with lifespan():
            await learn(memory, access, scope, review, live=bool(model_id))


async def learn(memory, access, scope, review, *, live):
    from nonebot_plugin_memory import (
        ContextBudget,
        MemoryQuery,
        Turn,
        TurnSegment,
        monitoring,
    )

    turn = Turn(
        turn_id="turn-1",
        source_event_id="event-1",
        role="user",
        actor_id="demo",
        audience=access.audience,
        observed_at=datetime.now(timezone.utc),
        segments=(
            TurnSegment(
                "text", "Please keep replies concise.", allowed_domains={"memory"}
            ),
        ),
    )
    receipt = await memory.record_turn(
        access, turn, target=scope, request_id="record-1"
    )
    sealed = await memory.seal_trace(
        access, trace_id=receipt.trace_id, reason="completed", request_id="seal-1"
    )
    assert sealed.job_ids
    # Bounded polling is for demonstration only. No private worker APIs are used.
    query = (
        MemoryQuery(categories=("preference",), mode="keyword")
        if live
        else MemoryQuery(text="concise", mode="keyword")
    )
    async with asyncio.timeout(105 if live else 20):
        if review:
            while True:
                page = await memory.list_candidates(access, target=scope)
                if page.items and page.items[0].status == "needs_confirmation":
                    break
                await asyncio.sleep(0.1)
            candidate = page.items[0]
            print(f"Review: {candidate.status}")
            assert not (await memory.search(access, query)).hits
            # Only this fixture simulates a human approving the displayed revision.
            if candidate.content != "Please keep replies concise.":
                raise ValueError("not the reviewed preference")
            entry = await memory.accept_candidate(
                access,
                candidate_id=candidate.candidate_id,
                expected_revision=candidate.revision,
                request_id="approve-1",
            )
            entry_id = entry.entry_id
        else:
            while not (hits := (await memory.search(access, query)).hits):
                if live:
                    counts = await monitoring.snapshot(memory)
                    if any(
                        k.startswith("jobs.memory.") and k.endswith(".failed") and v
                        for k, v in counts.items()
                    ):
                        raise RuntimeError(
                            "Distillation failed; inspect the worker diagnostics"
                        )
                await asyncio.sleep(0.5 if live else 0.1)
            entry_id = hits[0].entry_id
            print("Review: auto")
    assert (await memory.search(access, query)).hits[0].entry_id == entry_id
    await memory.context.summarize(access, scope, request_id="summary-1")
    context = await memory.context.compose(
        access, budget=ContextBudget(500, 300, {}, len)
    )
    (fragment,) = context.fragments
    if fragment.source != "summary" or fragment.references[0].object_id != entry_id:
        raise RuntimeError("The next request did not use the learned preference")
    print(f"Next call: {fragment.content}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--review", action="store_true", help="Require and simulate manual approval"
    )
    parser.add_argument(
        "--model", help="Use the Responses API for all three stages (billable)"
    )
    args = parser.parse_args()
    if args.model and args.review:
        parser.error("Simulated manual approval is for the offline fixture only.")
    with temporary_bot(extraction=True, review=args.review):
        asyncio.run(demo(args.model))
