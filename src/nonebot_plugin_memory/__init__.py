"""NoneBot library plugin for host-managed long-term memory."""

from __future__ import annotations

from nonebot import get_driver, get_plugin_config, require
from nonebot.plugin import PluginMetadata

require("nonebot_plugin_orm")

from .config import MemoryConfig
from .exceptions import AccessDeniedError
from .i18n import Lang
from .memory import Memory
from .scope import AccessPolicy, BackgroundPolicy, MemoryAccess, MemoryScope
from .traces import Turn, TurnSegment
from .types import ContextBudget, MemoryContext, MemoryQuery

__all__ = (
    "AccessDeniedError",
    "AccessPolicy",
    "BackgroundPolicy",
    "ContextBudget",
    "Memory",
    "MemoryAccess",
    "MemoryConfig",
    "MemoryContext",
    "MemoryQuery",
    "MemoryScope",
    "Turn",
    "TurnSegment",
    "get_memory",
)

_memory = Memory(config=get_plugin_config(MemoryConfig))
if _memory.config.memory_skill_enabled:
    from .skills.memory import SkillMemory as _SkillMemory

    _SkillMemory(_memory)


_driver = get_driver()


@_driver.on_startup
async def _startup() -> None:
    from .storage.preflight import check_revision

    await check_revision()
    await _memory.start()


_driver.on_shutdown(_memory.stop)


__plugin_meta__ = PluginMetadata(
    name=Lang.nbp_memory.plugin.name(),
    description=Lang.nbp_memory.plugin.description(),
    usage=Lang.nbp_memory.plugin.usage(),
    type="library",
    homepage="https://github.com/jhupo/nonebot-plugin-memory",
    config=MemoryConfig,
    supported_adapters=None,
)


def get_memory() -> Memory:
    """Return the plugin instance for host configuration or authorized operations."""
    return _memory
