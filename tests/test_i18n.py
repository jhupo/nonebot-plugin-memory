import json
from pathlib import Path

from tarina.lang import lang

from nonebot_plugin_memory import MemoryConfig
from nonebot_plugin_memory.exceptions import ConflictError, MemoryNotReadyError
from nonebot_plugin_memory.i18n import Lang


def test_application_language_controls_existing_errors():
    selected = lang.current
    error = MemoryNotReadyError("internal state")
    conflict = ConflictError("internal detail")
    try:
        lang.select("zh-CN")
        assert error.message() == "记忆尚未就绪。"
        assert Lang.nbp_memory.plugin.name() == "记忆"
        assert conflict.message().startswith("记忆")
        lang.select("en-US")
        assert conflict.message().startswith("Memory") and conflict.code == "conflict"
        assert error.message() == "Memory is not ready."
        assert error.code == "memory_not_ready"
        assert Lang.nbp_memory.plugin.name() == "Memory"
        assert "memory_locale" not in MemoryConfig.model_fields
    finally:
        lang.select(selected)


def test_catalog_matches_tarina_template_and_is_namespaced():
    root = Path(__file__).parents[1] / "src/nonebot_plugin_memory/i18n"
    template = json.loads((root / ".template.json").read_text("utf8"))["scopes"][0]
    assert template["scope"] == "nbp-memory"
    assert lang.locales_in("nonebot_plugin_memory") == {"zh-CN", "en-US"}
    for locale in ("zh-CN", "en-US"):
        data = json.loads((root / f"{locale}.json").read_text("utf8"))
        assert set(data) == {"$schema", "nbp-memory"}
        for group in template["types"]:
            key = group["subtype"]
            messages = data["nbp-memory"][key]
            assert set(messages) == set(group["types"])
            for name, value in messages.items():
                item = getattr(getattr(Lang.nbp_memory, key), name)
                assert value and item(locale) == value
