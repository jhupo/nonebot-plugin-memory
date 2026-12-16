"""Optional PostgreSQL candidate filter. Python remains the only scorer."""

from __future__ import annotations

from binascii import crc_hqx
from unicodedata import unidata_version

import nonebot_plugin_orm as orm
from sqlalchemy import SmallInteger, bindparam, or_, select, text, update
from sqlalchemy.dialects.postgresql import ARRAY

from .._utils import utc_now
from ..storage.models import EntryRow, ScopeRow
from .lexical import fold

VERSION = f"nfkc-casefold-crc16-v1:{unidata_version}"


def _grams(value: str) -> set[int]:
    # Hash collisions only broaden recall. The authoritative scorer checks the text.
    return {crc_hqx(value[i : i + 3].encode("utf-8"), 0) - 32768 for i in range(len(value) - 2)}


def _document(row):
    title = fold(f"{row.topic} {row.memory_key}")
    return sorted(_grams(title) | _grams(fold(row.content)))


def _outdated():
    # Separate ranges, rather than !=, allow a B-tree to cover the residual rows.
    version = EntryRow.lexical_version
    return or_(version.is_(None), version < VERSION, version > VERSION)


async def available(session) -> bool:
    conn = await session.connection(bind_arguments={"mapper": EntryRow})
    if conn.dialect.name != "postgresql":
        return False
    return bool(await conn.scalar(_AVAILABLE))


_AVAILABLE = text("""
        SELECT EXISTS (
            SELECT FROM pg_trigger WHERE tgrelid = 'memory_entries'::regclass
            AND tgname = 'memory_invalidate_lexical' AND tgenabled IN ('O', 'A')
        ) AND 2 = (
            SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
            WHERE i.indrelid = 'memory_entries'::regclass AND i.indisvalid AND i.indisready
            AND c.relname IN ('ix_memory_lexical_grams', 'ix_memory_lexical_version')
        )
    """)


def candidates(needle: str, aliases):
    # A subset of the query grams is still necessary for every literal hit.
    grams = sorted(_grams(needle[:66]))
    filters = [
        _outdated(),
        EntryRow.lexical_grams.bool_op("@>")(bindparam("query_grams", grams, type_=ARRAY(SmallInteger))),
    ]
    if aliases:
        # Aliases are dynamic and may participate in phrases crossing word boundaries.
        filters.append(EntryRow.memory_key.in_(tuple(aliases)))
    return or_(*filters)


async def project(session, entries):
    """Called after the authoritative flush, with the same transaction's row locks."""
    conn = await session.connection(bind_arguments={"mapper": EntryRow})
    if conn.dialect.name != "postgresql":
        return
    stmt = (
        update(EntryRow.__table__)
        .where(
            EntryRow.entry_id == bindparam("_oid"),
            EntryRow.revision == bindparam("_revision"),
            EntryRow.scope_id == bindparam("_scope"),
            EntryRow.generation == bindparam("_generation"),
            EntryRow.status == "active",
        )
        .values(
            lexical_grams=bindparam("_document", type_=ARRAY(SmallInteger)),
            lexical_version=VERSION,
        )
    )
    await conn.execute(
        stmt,
        [
            dict(
                _oid=e.entry_id,
                _revision=e.revision,
                _scope=e.scope_id,
                _generation=e.generation,
                _document=_document(e),
            )
            for e in entries
        ],
    )


async def backfill(memory, *, batch_size: int = 128) -> int:
    """Operator-only: repair one bounded batch for this deployment; repeat until zero."""
    if type(batch_size) is not int or not 1 <= batch_size <= 1000:
        raise ValueError("batch_size must be between 1 and 1000")
    async with orm.get_session() as session, session.begin():
        if memory.config.memory_lexical_index == "scan" or not await available(session):
            raise RuntimeError("PostgreSQL lexical indexes are not enabled and ready")
        rows = (
            await session.scalars(
                select(EntryRow)
                .join(ScopeRow)
                .where(
                    ScopeRow.deployment == memory.config.memory_namespace,
                    EntryRow.generation == ScopeRow.generation,
                    EntryRow.status == "active",
                    EntryRow.expires_at.is_(None) | (EntryRow.expires_at > utc_now()),
                    _outdated(),
                )
                .order_by(EntryRow.entry_id)
                .limit(batch_size)
                .with_for_update(of=EntryRow)
            )
        ).all()
        if rows:
            await project(session, rows)
        return len(rows)
