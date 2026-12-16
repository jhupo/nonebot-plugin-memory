"""Preflight for the NoneBot-managed instance; never migrate from a worker."""

import nonebot_plugin_orm as orm
from alembic.runtime.migration import MigrationContext

from ..exceptions import ConfigurationError
from .models import ScopeRow


async def check_revision():
    async with orm.get_session() as session:
        connection = await session.connection(bind_arguments={"mapper": ScopeRow})
        heads = await connection.run_sync(lambda conn: MigrationContext.configure(conn).get_current_heads())
    if "memory_0010" not in heads:
        raise ConfigurationError("nonebot_plugin_memory requires memory_0010; run nb orm upgrade before starting")
