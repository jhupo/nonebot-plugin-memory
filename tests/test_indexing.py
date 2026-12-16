"""Exercise real job leases, index generations, fallback and cleanup receipts."""

from datetime import datetime, timedelta, timezone

import nonebot_plugin_orm as orm
import pytest
import pytest_asyncio
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import (
    Memory,
    MemoryAccess,
    MemoryConfig,
    MemoryQuery,
    MemoryScope,
)
from nonebot_plugin_memory.exceptions import RetrievalUnavailableError
from nonebot_plugin_memory.retrieval import RetrievalMatch
from nonebot_plugin_memory.storage.models import (
    EntryRow,
    EventRow,
    IndexStateRow,
    JobRow,
)

pytestmark = pytest.mark.asyncio


class Backend:
    modes = frozenset({"semantic"})
    model_id = "test-1"
    dimensions = 2
    unavailable = False
    reject_purge = False
    during_write = None

    def __init__(self):
        self.docs = {}
        self.purges = {}
        self.retired = set()
        self.verified = []

    async def write(self, partition, *, revision, documents):
        if self.during_write:
            callback, self.during_write = self.during_write, None
            await callback()
        for doc in documents:
            assert doc.document_id(partition).endswith(
                f":{doc.entry_id}:{doc.revision}:0"
            )
            key = (partition, doc.entry_id)
            if revision <= max(
                self.purges.get((partition.scope_id, entry), -1)
                for entry in (None, doc.entry_id)
            ):
                continue
            if self.docs.get(key, (-1, None))[0] <= revision:
                self.docs[key] = revision, doc

    async def erase(self, scope_id, *, revision, entry_ids):
        if self.reject_purge:
            raise TimeoutError
        for entry_id in entry_ids or (None,):
            self.purges[scope_id, entry_id] = revision
        for (partition, entry_id), (seq, _) in list(self.docs.items()):
            if (
                partition.scope_id == scope_id
                and seq <= revision
                and (entry_ids is None or entry_id in entry_ids)
            ):
                del self.docs[partition, entry_id]

    async def verify(self, partition, *, revision):
        self.verified.append((partition.generation, revision))
        return True

    async def retire(self, partition):
        self.retired.add(partition.generation)
        self.docs = {key: doc for key, doc in self.docs.items() if key[0] != partition}

    async def search(self, query, *, scopes, top_k, partitions, query_vector=None):
        if self.unavailable:
            raise TimeoutError
        if query.text:
            assert query_vector == (0.5, 0.5)
        return tuple(
            RetrievalMatch(doc.entry_id, doc.revision, partition.scope, 1.0, "semantic")
            for (partition, _), (_, doc) in self.docs.items()
            if partition in partitions
        )[:top_k]

    async def embed(self, texts):
        return ((0.5, 0.5),)


@pytest_asyncio.fixture
async def indexed(tmp_path, monkeypatch):
    engine = create_async_engine(
        "sqlite+aiosqlite:///" + (tmp_path / "index.db").as_posix()
    )
    async with engine.begin() as conn:
        await conn.run_sync(orm.Model.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(orm, "get_session", sessions)
    a, b = MemoryScope("t", "a"), MemoryScope("t", "b")
    access = MemoryAccess(
        "p",
        "c",
        ("p",),
        (a, b),
        (a, b),
        frozenset(
            {
                "remember",
                "search",
                "get_entry",
                "forget",
                "get_erasure_status",
                "clear_scope",
                "rebuild_index",
            }
        ),
        "v",
        "grant",
        datetime.now(timezone.utc) + timedelta(hours=1),
        "c",
    )

    class Policy:
        async def check(self, access, *, action, scope):
            assert scope in access.readable_scopes

        async def resolve(self, **kwargs):
            return access

    backend = Backend()
    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="test",
            memory_worker={"poll_seconds": 300, "max_attempts": 1},
            memory_key_aliases={"lang": "language"},
            memory_retrieval_backends={
                "semantic": {"dimensions": 2, "model_id": "test-1"}
            },
        )
    )
    memory.use_access_policy(Policy())
    memory.use_embeddings(backend)
    memory.use_retrieval_backend("semantic", backend, writer=backend)
    await memory.start()

    async def save(content, key="lang", scope=a, **kw):
        return await memory.remember(
            access,
            target=scope,
            category="fact",
            content=content,
            memory_key=key,
            request_id=content,
            **kw,
        )

    try:
        yield memory, access, backend, sessions, save
    finally:
        await memory.stop()
        await engine.dispose()


async def test_watermark_gap_replay_stale_and_timeout(indexed):
    memory, access, backend, sessions, save = indexed
    entry = await save("Rust")
    await save("Go")
    query = MemoryQuery(mode="semantic", text="Go")
    pending = await memory.search(access, query)
    assert (
        pending.hits[0].excerpt == "Go"
        and pending.is_partial
        and pending.index_watermarks["semantic"] == 0
    )
    async with sessions.begin() as db:
        first = await db.scalar(
            select(JobRow).where(
                JobRow.kind == "index", JobRow.dedupe_key.endswith(":1")
            )
        )
        first.run_at = datetime.now(timezone.utc) + timedelta(days=1)
    assert await memory._runtime.run_one("fast")
    gap = await memory.search(access, query)
    assert gap.index_watermarks["semantic"] == 0 and gap.is_partial
    async with sessions.begin() as db:
        await db.execute(
            update(JobRow)
            .where(JobRow.job_id == first.job_id)
            .values(run_at=datetime.now(timezone.utc) - timedelta(seconds=1))
        )
    assert await memory._runtime.run_one("fast")
    result = await memory.search(access, query)
    assert result.index_watermarks["semantic"] == 2 and not result.is_partial
    assert result.hits[0].entry_id == entry.entry_id and result.hits[0].revision == 2
    await save("Python")
    assert not (await memory.search(access, query)).hits
    backend.unavailable = True
    with pytest.raises(RetrievalUnavailableError):
        await memory.search(access, query)
    hybrid = await memory.search(access, MemoryQuery(text="Python", mode="hybrid"))
    assert (
        hybrid.degraded_backends == ("semantic",) and hybrid.hits[0].excerpt == "Python"
    )


async def test_rebuild_replays_change_and_retires_previous_partition(indexed):
    memory, access, backend, sessions, save = indexed
    await save("before")
    assert await memory._runtime.run_one("fast")
    args = dict(
        target=access.readable_scopes[0], backend="semantic", request_id="rebuild"
    )
    job = await memory.rebuild_index(access, **args)
    assert await memory.rebuild_index(access, **args) == job
    backend.during_write = lambda: save("after")
    assert await memory._runtime.run_one("general")
    async with sessions() as db:
        assert (await db.get(JobRow, job)).state == "succeeded"
        assert (
            await db.scalar(
                select(IndexStateRow.generation).where(IndexStateRow.status == "active")
            )
            == 2
        )
    assert backend.verified == [(2, 2)]
    result = await memory.search(access, MemoryQuery(mode="semantic", text="synonym"))
    assert (
        result.hits[0].excerpt == "after" and result.index_watermarks["semantic"] == 2
    )
    while await memory._runtime.run_one("fast"):
        pass
    assert backend.retired == {1}


@pytest.mark.parametrize("fail", [True, False])
async def test_erase_receipts_never_claim_unconfirmed_cleanup(indexed, fail):
    memory, access, backend, _, save = indexed
    entry = await save("private")
    await memory._runtime.run_one("fast")
    backend.reject_purge = fail
    receipt = await memory.forget(access, entry_id=entry.entry_id, request_id="forget")
    assert not (await memory.search(access, MemoryQuery(mode="semantic"))).hits
    assert await memory._runtime.run_one("erasure")
    interim = await memory.get_erasure_status(access, erasure_id=receipt.erasure_id)
    assert interim.state != "completed" and interim.pending_backends
    assert await memory._runtime.run_one("erasure")
    final = await memory.get_erasure_status(access, erasure_id=receipt.erasure_id)
    assert final.state == ("partial" if fail else "completed")
    assert final.failed_backends == (("index:semantic",) if fail else ())
    assert bool(backend.docs) == fail


async def test_expiry_rechecks_revision_and_dispatches_body_free_delete(indexed):
    memory, access, backend, sessions, save = indexed
    expiry = datetime.now(timezone.utc) + timedelta(days=1)
    expired = await save("old", expires_at=expiry)
    await save("renew", key="other", expires_at=expiry)
    await save("renewed", key="other")
    while await memory._runtime.run_one("fast"):
        pass
    past = datetime.now(timezone.utc) - timedelta(seconds=5)
    async with sessions.begin() as db:
        await db.execute(
            update(EntryRow)
            .where(EntryRow.entry_id == expired.entry_id)
            .values(expires_at=past)
        )
        await db.execute(
            update(JobRow).where(JobRow.kind == "expire").values(run_at=past)
        )
    while await memory._runtime.run_one("erasure"):
        pass
    async with sessions() as db:
        event = (
            await db.scalars(select(EventRow).where(EventRow.kind == "entry.expired"))
        ).one()
        assert event.object_id == expired.entry_id
    assert [doc.content for _, doc in backend.docs.values()] == ["renewed"]


async def test_unicode_aliases_fulltext_and_nonmatching_shadow(indexed):
    memory, access, _, _, save = indexed
    other = await save("过时的系统日志", scope=access.readable_scopes[1])
    await save("Ｒｕｓｔ")
    await save("系统日志分析", key="logs")
    assert not await memory.get_entry(access, entry_id=other.entry_id)
    assert not (
        await memory.search(access, MemoryQuery(text="过时", mode="keyword"))
    ).hits
    for query in (MemoryQuery(memory_key="lang"), MemoryQuery(text="Rust")):
        assert (await memory.search(access, query)).hits[0].excerpt == "Ｒｕｓｔ"
    hits = (
        await memory.search(access, MemoryQuery(text="日志 排查", mode="fulltext"))
    ).hits
    assert [hit.excerpt for hit in hits] == ["系统日志分析"]


@pytest.mark.parametrize("clear", [False, True])
async def test_delete_during_rebuild_never_publishes_old_content(indexed, clear):
    memory, access, backend, sessions, save = indexed
    entry = await save("private")
    await memory._runtime.run_one("fast")
    scope = access.readable_scopes[0]
    job = await memory.rebuild_index(
        access, target=scope, backend="semantic", request_id="race"
    )

    async def remove():
        if clear:
            await memory.clear_scope(
                access, target=scope, expected_generation=0, request_id="clear"
            )
        else:
            await memory.forget(access, entry_id=entry.entry_id, request_id="forget")
        while await memory._runtime.run_one("erasure"):
            pass

    backend.during_write = remove
    assert await memory._runtime.run_one("general")
    async with sessions() as db:
        assert (await db.get(JobRow, job)).state == (
            "cancelled" if clear else "succeeded"
        )
    assert not backend.docs
    assert not (await memory.search(access, MemoryQuery(mode="semantic"))).hits
