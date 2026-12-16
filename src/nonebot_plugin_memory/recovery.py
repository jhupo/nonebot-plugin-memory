"""Offline recovery: host stores the latest manifest and its checkpoint outside backups."""

import json
from datetime import datetime
from hmac import compare_digest

import nonebot_plugin_orm as orm
from sqlalchemy import select

from ._utils import db_utc, keyed_digest
from .exceptions import ConfigurationError
from .storage.erasure import scrub
from .storage.events import EventOrigin
from .storage.isolation import isolate
from .storage.models import EntryRow, ErasureRow, ScopeRow
from .storage.receipts import pending_receipts, register_erasure


async def export_manifest(memory) -> tuple[str, str]:
    """Privileged backup operation. The manifest contains identifiers, not user content."""
    deployment = memory.config.memory_namespace
    async with orm.get_session() as session:
        rows = await session.execute(
            select(ErasureRow, ScopeRow)
            .join(ScopeRow)
            .where(ScopeRow.deployment == deployment)
            .order_by(ScopeRow.scope_id, ErasureRow.revision, ErasureRow.erasure_id)
        )
        records = [
            dict(
                id=r.erasure_id,
                scope=s.scope_id,
                namespace=s.namespace,
                key=s.key,
                target=r.target_id,
                generation=r.generation,
                revision=r.revision,
                cutoff=db_utc(r.cutoff).isoformat(),
                key_digest=r.key_digest,
                backends=sorted(r.backend_receipts),
            )
            for r, s in rows
        ]
    manifest = json.dumps(
        {"version": 1, "deployment": deployment, "records": records},
        sort_keys=True,
        separators=(",", ":"),
    )
    return manifest, keyed_digest(memory._key, ["restore", manifest])


async def replay(memory, manifest, expected_digest):
    """Before startup, replay all missing watermarks atomically or leave the library closed."""
    if not compare_digest(keyed_digest(memory._key, ["restore", manifest]), expected_digest):
        raise ConfigurationError("erasure manifest does not match the external checkpoint")
    data = json.loads(manifest)
    if data["version"] != 1 or data["deployment"] != memory.config.memory_namespace:
        raise ConfigurationError("erasure manifest belongs to another deployment")
    async with orm.get_session() as session, session.begin():
        for record in data["records"]:
            if not set(record["backends"]) <= pending_receipts(memory).keys():
                raise ConfigurationError("missing cleanup backend during recovery")
            existing = await session.get(ErasureRow, record["id"])
            if existing:
                if (existing.scope_id, existing.target_id, existing.generation) != (
                    record["scope"],
                    record["target"],
                    record["generation"],
                ):
                    raise ConfigurationError("inconsistent erasure history")
                continue
            await _restore(session, memory, record)


async def _restore(session, memory, record):
    deployment = memory.config.memory_namespace
    scope = await session.get(ScopeRow, record["scope"], with_for_update=True)
    if scope is None:
        scope = ScopeRow(
            scope_id=record["scope"],
            deployment=deployment,
            namespace=record["namespace"],
            key=record["key"],
            generation=0,
            revision=0,
        )
        session.add(scope)
        await session.flush()
    if (scope.deployment, scope.namespace, scope.key) != (
        deployment,
        record["namespace"],
        record["key"],
    ) or scope.generation != record["generation"]:
        raise ConfigurationError("scope diverged from the erasure manifest")
    isolated: tuple[str, ...] = ()
    target = record["target"]
    if target == "scope":
        scope.generation += 1
    else:
        entry = await session.get(EntryRow, target, with_for_update=True)
        if entry is None:
            # Without the source links we cannot prove which historical turns to scrub.
            raise ConfigurationError("missing erasure provenance; replay the host transaction log first")
        if (
            entry.scope_id != scope.scope_id
            or entry.generation != scope.generation
            or keyed_digest(memory._key, [entry.memory_key]) != record["key_digest"]
        ):
            raise ConfigurationError("erasure target does not match restored entry")
        isolated = await isolate(session, entry)
        entry.status, entry.memory_key, entry.topic, entry.content = (
            "forgotten",
            None,
            "",
            "",
        )
        entry.revision += 1
    scope.revision = max(scope.revision + 1, record["revision"])
    register_erasure(
        session,
        memory,
        EventOrigin("", "restore", record["id"], ""),
        scope,
        target_id=target,
        generation=record["generation"],
        erasure_id=record["id"],
        cutoff=datetime.fromisoformat(record["cutoff"]),
        key_digest=record["key_digest"],
        isolated=isolated,
    )
    await session.flush()
    await scrub(session, deployment, record["id"])
