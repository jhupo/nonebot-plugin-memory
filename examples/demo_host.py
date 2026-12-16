"""Disposable NoneBot host shared by the two examples. Not a production bootstrap."""

import argparse
import os
import secrets
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import nonebot
from sqlalchemy.pool import NullPool
from sqlalchemy.util import greenlet_spawn


@contextmanager
def temporary_bot(*, extraction: bool, review: bool = False):
    with TemporaryDirectory(prefix="memory-demo-") as directory:
        root = Path(directory)
        nonebot.init(
            driver="~fastapi",
            localstore_data_dir=root / "data",
            sqlalchemy_database_url=f"sqlite+aiosqlite:///{(root / 'demo.db').as_posix()}",
            sqlalchemy_engine_options={"poolclass": NullPool},
            alembic_startup_check=True,
            memory_namespace="agents-demo",
            memory_digest_key=secrets.token_hex(32),
            memory_retention={"trace_days": 1},
            memory_extraction_enabled=extraction,
            memory_review={"memory": "manual" if review else "auto"},
            memory_worker={"poll_seconds": 0.1, "max_attempts": 1},
            memory_skill_enabled=False,
        )
        nonebot.require("nonebot_plugin_memory")
        yield


@asynccontextmanager
async def lifespan():
    # Migrate the disposable database only. Production hosts run nb orm upgrade.
    from nonebot_plugin_orm import get_session, migrate

    async with get_session():
        opts = argparse.Namespace(cmd=(migrate.upgrade, [], []))
        with migrate.AlembicConfig(cmd_opts=opts) as migration:
            await greenlet_spawn(migrate.upgrade, migration)
    app = nonebot.get_asgi()
    async with app.router.lifespan_context(app):
        yield


def model_client():
    """Use only the explicitly chosen HTTPS endpoint for billable examples."""
    from openai import AsyncOpenAI, DefaultAsyncHttpxClient

    endpoint = os.environ.get("OPENAI_BASE_URL", "")
    url = urlsplit(endpoint)
    if not os.environ.get("OPENAI_API_KEY") or not (
        url.scheme == "https"
        and url.hostname
        and url.username is None
        and not url.query
        and not url.fragment
    ):
        raise ValueError(
            "Set OPENAI_API_KEY and an HTTPS OPENAI_BASE_URL before using --model"
        )
    return AsyncOpenAI(
        base_url=endpoint,
        max_retries=0,
        timeout=45,
        http_client=DefaultAsyncHttpxClient(follow_redirects=False),
    )
