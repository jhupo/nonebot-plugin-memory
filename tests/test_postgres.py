"""Opt in via MEMORY_TEST_PG_BIN; never touches an existing PostgreSQL cluster."""

import asyncio
import os
import secrets
import shutil
import socket
import subprocess
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import nonebot_plugin_orm as orm
import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import URL, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from test_jobs import _migration_modules

from nonebot_plugin_memory import (
    Memory,
    MemoryAccess,
    MemoryConfig,
    MemoryScope,
    Turn,
    TurnSegment,
)
from nonebot_plugin_memory.storage.models import EntryRow, JobRow, TraceRow, TurnRow
from nonebot_plugin_memory.tasks import claim
from nonebot_plugin_memory.traces.streams import seal_idle


@pytest.fixture
def pg_workspace(tmp_path):
    if os.name != "nt" or not os.environ.get("MEMORY_TEST_PG_BIN"):
        yield tmp_path
        return
    # Windows initdb drops administrator privileges. pytest's private temp
    # directory is inaccessible to its child processes; inherit project ACLs.
    root = Path.cwd().resolve()
    name = ".pytest-pg-" + secrets.token_hex(12)
    folder = root / name
    folder.mkdir()
    try:
        yield folder
    finally:
        if (
            folder.resolve() == root / name
            and not (folder / "pgdata" / "postmaster.pid").exists()
        ):
            shutil.rmtree(folder)


@pytest.fixture
def postgres_url(pg_workspace):
    tmp_path = pg_workspace
    if not os.environ.get("MEMORY_TEST_PG_BIN"):
        pytest.skip("set MEMORY_TEST_PG_BIN to test with disposable PostgreSQL")
    binaries = Path(os.environ["MEMORY_TEST_PG_BIN"])
    data = tmp_path / "pgdata"
    password = secrets.token_hex(24)
    auth = tmp_path / "init-password"
    auth.write_text(password + "\n", encoding="ascii")

    def pg(name, *args):
        log = tmp_path / f"{name}.log"
        with log.open("ab") as output:
            result = subprocess.run(
                [str(binaries / name), "-D", str(data), *args],
                cwd=binaries,
                stdout=output,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                timeout=60,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        assert result.returncode == 0, log.read_text(errors="replace")

    pg(
        "initdb",
        "--username=memory_test",
        "--auth=scram-sha-256",
        f"--pwfile={auth}",
        "--no-sync",
        "--no-locale",
        "--encoding=UTF8",
    )
    auth.unlink()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    try:
        pg(
            "pg_ctl",
            "-w",
            "-l",
            str(tmp_path / "pg.log"),
            "-o",
            f"-h 127.0.0.1 -p {port}",
            "start",
        )
        yield URL.create(
            "postgresql+asyncpg",
            username="memory_test",
            password=password,
            host="127.0.0.1",
            port=port,
            database="postgres",
        )
    finally:
        if (data / "postmaster.pid").exists():
            pg("pg_ctl", "-w", "-m", "fast", "stop")


def migrate(connection, *, upgrade):
    modules = _migration_modules()
    with Operations.context(MigrationContext.configure(connection)):
        for module in modules if upgrade else reversed(modules):
            if upgrade:
                module.upgrade()
            else:
                module.downgrade()


@pytest.mark.asyncio
async def test_postgres_migrations_and_competing_writers(postgres_url, monkeypatch):
    engine = create_async_engine(postgres_url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(orm, "get_session", sessions)
    now = datetime.now(timezone.utc)
    scope = MemoryScope("tenant", "scope")
    access = MemoryAccess(
        "person",
        "c",
        ("person",),
        (scope,),
        (scope,),
        frozenset({"remember", "record_turn", "forget"}),
        "v1",
        "g",
        now + timedelta(hours=1),
        "c",
    )

    class Policy:
        async def check(self, access, *, action, scope):
            pass

    memory = Memory(
        config=MemoryConfig(
            memory_digest_key="test",
            memory_retention={"trace_days": 30},
            memory_worker={"poll_seconds": 300},
        )
    )
    memory.use_access_policy(Policy())
    try:
        async with engine.begin() as conn:
            await conn.run_sync(migrate, upgrade=True)
        await memory.start()

        async def write():
            return await memory.remember(
                access,
                target=scope,
                memory_key="key",
                category="fact",
                content="Rust",
                request_id="same",
            )

        entries = await asyncio.gather(*(write() for _ in range(6)))
        assert len({(entry.entry_id, entry.revision) for entry in entries}) == 1
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(EntryRow)) == 1
        turn = Turn(
            "t",
            "event",
            "user",
            "person",
            access.audience,
            now,
            (TurnSegment("text", "one"),),
        )
        receipt = await memory.record_turn(access, turn, target=scope, request_id="t")
        async with sessions.begin() as session:
            trace = await session.get(TraceRow, receipt.trace_id)
            trace.last_active_at = now - timedelta(hours=1)
        assert sum(await asyncio.gather(seal_idle(memory), seal_idle(memory))) == 1
        # A competing append either wins the old stream or enters a new one, never both.
        next_turn = replace(turn, turn_id="next", source_event_id="next-event")
        opened = await memory.record_turn(
            access, next_turn, target=scope, request_id="open"
        )
        async with sessions.begin() as session:
            (await session.get(TraceRow, opened.trace_id)).last_active_at = (
                now - timedelta(hours=1)
            )
        racing = replace(turn, turn_id="race", source_event_id="race-event")
        sealed, added = await asyncio.gather(
            seal_idle(memory),
            memory.record_turn(access, racing, target=scope, request_id="race"),
        )
        async with sessions() as session:
            old = await session.get(TraceRow, opened.trace_id)
            assert (
                await session.scalars(
                    select(TurnRow.trace_id).where(TurnRow.turn_id == "race")
                )
            ).one() == added.trace_id
            if sealed:
                assert old.status == "sealed" and old.revision == 1
                assert added.trace_id != old.trace_id and added.sequence == 1
            else:
                assert old.status == "open" and old.revision == 2
                assert added.trace_id == old.trace_id and added.sequence == 2
        from nonebot_plugin_memory.tasks.retention import sweep

        await sweep(memory)
        await memory.forget(access, entry_id=entries[0].entry_id, request_id="forget")

        async def take(owner):
            async with sessions.begin() as db:
                return await claim(
                    db,
                    owner=owner,
                    now=datetime.now(timezone.utc),
                    duration=timedelta(seconds=30),
                )

        leases = await asyncio.gather(*(take(str(i)) for i in range(6)))
        assert sum(lease is not None for lease in leases) == 1
        async with sessions() as session:
            assert (
                await session.scalar(
                    select(JobRow.attempts).where(JobRow.kind == "erasure")
                )
                == 1
            )
        async with engine.begin() as conn:
            await conn.run_sync(migrate, upgrade=False)
    finally:
        await memory.stop()
        await engine.dispose()
