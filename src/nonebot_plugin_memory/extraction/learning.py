"""Learn from recorded turns without holding connections during model calls."""

import asyncio
import json

from nonebot import logger
from sqlalchemy.exc import SQLAlchemyError

from ..config import MODEL_TIMEOUT_SECONDS, POLL_SECONDS
from ..exceptions import ConflictError
from ..search import related
from ..storage import conversations
from ..storage.entries import fingerprint
from .prompts import CONSOLIDATE, EXTRACT, ConsolidationResult, ExtractionResult


async def generate(model, prompt, data, output):
    async with asyncio.timeout(MODEL_TIMEOUT_SECONDS):
        value = await model.generate(
            instructions=prompt, input=json.dumps(data, ensure_ascii=False), schema=output.model_json_schema()
        )
    return output.model_validate(value)


async def extract(model, batch, guidance):
    turns = batch.turns
    result = await generate(model, EXTRACT, {"turns": turns, "guidance": guidance}, ExtractionResult)
    sources = {t["turn_id"]: t for t in turns}
    evidence = []
    observations = []
    for candidate in result.candidates:
        text = sources.get(candidate.turn_id, {}).get(candidate.role, "")
        start = text.find(candidate.quote)
        if (
            start < 0
            or start != text.rfind(candidate.quote)
            or not candidate.quote.strip()
            or not candidate.content.strip()
        ):
            raise ValueError("Expected a unique verbatim quote and nonblank observation")
        revoked = batch.revocations
        if revoked and (fingerprint(candidate.quote) in revoked or fingerprint(candidate.content) in revoked):
            continue
        observations.append(candidate)
        evidence.append(
            dict(turn=candidate.turn_id, role=candidate.role, start=start, end=start + len(candidate.quote))
        )
    return observations, evidence


async def consolidate(model, candidates, entries):
    data = {
        "candidates": [{"id": i, **c.model_dump()} for i, c in enumerate(candidates)],
        "memories": [{"id": e.id, "content": e.content, "key": e.key} for e in entries],
    }
    result = await generate(model, CONSOLIDATE, data, ConsolidationResult)
    covered = [i for d in result.decisions for i in d.candidate_ids]
    if sorted(covered) != list(range(len(candidates))):
        raise ValueError("Incomplete or overlapping decisions")
    available = {e.id for e in entries}
    for d in result.decisions:
        if d.action == "update":
            if d.target_id not in available:
                raise ValueError("Unknown or repeated target")
            available.remove(d.target_id)
        elif d.target_id is not None:
            raise ValueError("Only updates can reference a target")
        if d.action != "skip" and not (d.content and d.content.strip()):
            raise ValueError("Missing decision content")
    return result.decisions


async def process(config, model, scope, conversation, instructions=None, *, manual=False):
    batch = await conversations.claim(scope, conversation, manual)
    if not batch:
        return
    try:
        guidance = [
            s for s in (config.memory_extraction_instructions, batch.turns[0]["instructions"], instructions) if s
        ]
        observations, evidence = await extract(model, batch, guidance)
        decisions = []
        if observations:
            entries = await related(batch, observations)
            decisions = await consolidate(model, observations, entries)
        await conversations.commit(batch, decisions, evidence, config.memory_review == "manual")
    except Exception as exc:
        await conversations.failed(batch, conflict=isinstance(exc, ConflictError))
        raise


async def run(config, model):
    while True:
        try:
            for scope, conversation in await conversations.pending(config):
                try:
                    await process(config, model, scope, conversation)
                except Exception as exc:
                    logger.warning(
                        "Memory extraction failed for conversation {}: {}",
                        fingerprint(conversation)[:12],
                        type(exc).__name__,
                    )
        except SQLAlchemyError as exc:
            logger.warning("Pending conversations unavailable: {}", type(exc).__name__)
        await asyncio.sleep(POLL_SECONDS)
