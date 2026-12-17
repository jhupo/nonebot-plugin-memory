"""Opt in via MEMORY_TEST_PG_BIN; never touches an existing PostgreSQL cluster."""

import asyncio
import os
import secrets
import shutil
import socket
import subprocess
from pathlib import Path

import nonebot_plugin_orm as orm
import pytest
from conftest import migrate
from sqlalchemy import URL
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nonebot_plugin_memory import Memory, MemoryConfig
from nonebot_plugin_memory.search import refresh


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
        if folder.resolve() == root / name and not (folder / "pgdata" / "postmaster.pid").exists():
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


@pytest.mark.asyncio
async def test_atomic_scope_and_search(postgres_url, monkeypatch):
    engine = create_async_engine(postgres_url)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(migrate)
        monkeypatch.setattr(orm, "get_session", async_sessionmaker(engine, expire_on_commit=False))

        class Embeddings:
            model_id = "test"

            async def embed(self, texts):
                return [[1.0] for _ in texts]

        embeddings = Embeddings()
        memory = Memory(MemoryConfig(memory_turn_retention_days=1))
        memory.use_embeddings(embeddings)
        rows = await asyncio.gather(
            *(memory.remember("project", f"connection timeout {i}", key="error") for i in range(6))
        )
        assert len({row.id for row in rows}) == 1
        for mode in ("fulltext", "keyword"):
            assert (await memory.search("project", "timeout", mode=mode))[0].id == rows[0].id
        await memory.remember("other", "another record")
        await refresh(embeddings)
        assert (await memory.search("project", "timeout", mode="semantic"))[0].id == rows[0].id
        await memory.record("chat", scope="project", user="keep me", assistant="ok")
        assert await memory.forget("project", rows[0].id)
        assert not await memory.search("project", "timeout", mode="hybrid")
    finally:
        await engine.dispose()
