"""NoneBot library plugin for host-managed long-term memory."""

from nonebot import get_driver, get_plugin_config, require
from nonebot.plugin import PluginMetadata

require("nonebot_plugin_orm")

from .config import MemoryConfig
from .i18n import Lang
from .memory import Memory
from .model import EmbeddingModel, LanguageModel
from .types import MemoryEntry

__all__ = ("Memory", "MemoryConfig", "MemoryEntry", "EmbeddingModel", "LanguageModel", "get_memory")

_driver = get_driver()
_memory = Memory(get_plugin_config(MemoryConfig))


@_driver.on_startup
async def _startup() -> None:
    _memory._start(_driver.task_group)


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
    """Return the host-configured plugin instance."""
    return _memory
