import nonebot

nonebot.init()
assert nonebot.load_plugin("nonebot_plugin_memory")

pytest_plugins = ("workflow_fixtures", "extension_fixtures")
