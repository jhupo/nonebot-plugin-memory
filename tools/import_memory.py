"""One-time import from a stopped memory_0010 database into an empty memory_0011 database."""

import argparse
import asyncio
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine

LEGACY = """scopes entries jobs observations evidence idempotency erasures summaries events index_state traces streams turns skill_candidates skill_overrides skill_rules skill_proposals skill_deliveries skill_activations""".split()


def reviewed_data(db, plan):
    meta = sa.MetaData()
    old = {n: sa.Table("memory_" + n, meta, autoload_with=db) for n in LEGACY}
    counts = {name: db.scalar(sa.select(sa.func.count()).select_from(table)) for name, table in old.items()}
    if plan["counts"] != counts or plan["external_work_resolved"] is not True:
        raise ValueError("Reconcile legacy counts, external delivery, erasure and pending work first")
    if db.scalar(sa.select(old["erasures"].c.erasure_id).where(old["erasures"].c.state != "completed").limit(1)):
        raise ValueError("Unfinished erasures block migration")
    scopes = {row.scope_id: row for row in db.execute(sa.select(old["scopes"]))}
    mapping = plan["scopes"]
    if (
        set(mapping) != set(scopes)
        or len(set(mapping.values())) != len(scopes)
        or not all(s.strip() for s in mapping.values())
    ):
        raise ValueError("Every scope needs a distinct destination")
    spaces = [dict(scope=mapping[k], revision=v.revision, generation=v.generation) for k, v in scopes.items()]
    entries = []
    src = old["entries"].c
    for r in db.execute(
        sa.select(old["entries"]).where(
            src.status == "active", src.expires_at.is_(None) | (src.expires_at > sa.func.now())
        )
    ):
        if r.generation == scopes[r.scope_id].generation:
            entries.append(
                dict(
                    id=r.entry_id,
                    scope=mapping[r.scope_id],
                    key=r.memory_key,
                    content=r.content,
                    revision=r.revision,
                    updated_at=r.observed_at,
                    expires_at=r.expires_at,
                    evidence=[],
                )
            )
    if sorted(plan["active_ids"]) != sorted(r["id"] for r in entries):
        raise ValueError("Reconcile visible entry IDs before upgrading")
    messages = []
    dialogs = {}
    turns = old["turns"]
    seen = set()
    migrated_turns = {}
    for pair in plan["pairs"]:
        rows = [
            db.execute(
                sa.select(turns).where(
                    turns.c.turn_id == key, turns.c.purged_at.is_(None), turns.c.expires_at > sa.func.now()
                )
            ).one()
            for key in pair["ids"]
        ]
        user, assistant = rows
        if (
            (user.role, assistant.role) != ("user", "assistant")
            or user.trace_id != assistant.trace_id
            or user.sequence >= assistant.sequence
            or user.audience != assistant.audience
        ):
            raise ValueError("Only reviewed dialogue pairs may be transferred")
        texts = []
        for row in rows:
            if (
                row.turn_id in seen
                or row.scope_id != user.scope_id
                or row.generation != scopes[row.scope_id].generation
                or not row.content
                or not all(s["kind"] == "text" and "memory" in s["allowed_domains"] for s in row.content)
            ):
                raise ValueError("Invalid or restricted turn")
            seen.add(row.turn_id)
            texts.append("".join(s["text"] for s in row.content))
        scope = mapping[user.scope_id]
        conversation = pair["conversation"]
        if not conversation.strip() or type(pair["processed"]) is not bool:
            raise ValueError("Expected a conversation ID and processed flag")
        dialogs[scope, conversation] = dict(
            scope=scope, conversation=conversation, available=datetime.now(UTC), failures=0
        )
        messages.append(
            dict(
                id=str(uuid4()),
                scope=scope,
                conversation=conversation,
                turn_id=user.turn_id,
                user=texts[0],
                assistant=texts[1],
                created_at=user.observed_at,
                expires_at=min(t.expires_at for t in rows),
                processed=pair["processed"],
            )
        )
        for row in rows:
            migrated_turns[row.turn_id] = (messages[-1], row)
    by_id = {e["id"]: e for e in entries}
    for evidence in db.execute(sa.select(old["evidence"])):
        if evidence.entry_id not in by_id or evidence.turn_id not in migrated_turns:
            continue
        message, row = migrated_turns[evidence.turn_id]
        item = by_id[evidence.entry_id]
        if item["scope"] != message["scope"]:
            raise ValueError("Cross-scope evidence must be resolved before migration")
        offset = sum(len(s["text"]) for s in row.content[: evidence.segment_index or 0])
        item["evidence"].append(
            dict(
                turn=message["id"],
                role=row.role,
                start=offset + (evidence.start or 0),
                end=offset + evidence.end if evidence.end is not None else len(message[row.role]),
            )
        )
    if seen.intersection(plan["excluded_turns"]) or seen.union(plan["excluded_turns"]) != set(
        db.scalars(sa.select(turns.c.turn_id))
    ):
        raise ValueError("Account for every legacy turn explicitly")
    return spaces, entries, list(dialogs.values()), messages


def restore(db, data):
    meta = sa.MetaData()
    tables = [
        sa.Table("memory_" + name, meta, autoload_with=db)
        for name in ("spaces", "items", "dialogs", "messages", "suggestions")
    ]
    if any(db.scalar(sa.select(sa.literal(1)).select_from(t).limit(1)) for t in tables):
        raise ValueError("Destination memory tables must be empty")
    for table, rows in zip(tables[:4], data, strict=True):
        if rows:
            db.execute(table.insert(), rows)


async def main(plan):
    source = create_async_engine(os.environ["MEMORY_SOURCE_URL"])
    destination = create_async_engine(os.environ["MEMORY_DESTINATION_URL"])
    try:
        async with source.connect() as db:
            data = await db.run_sync(reviewed_data, plan)
        async with destination.begin() as db:
            await db.run_sync(restore, data)
        print(f"Imported {len(data[1])} memories and {len(data[3])} turns.")
    finally:
        await source.dispose()
        await destination.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    args = parser.parse_args()
    asyncio.run(main(json.loads(args.plan.read_text(encoding="utf-8-sig"))))
