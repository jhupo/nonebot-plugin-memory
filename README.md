# nonebot-plugin-memory

NoneBot2 长期记忆库插件。宿主提供范围、对话和模型；插件提供记忆读写、检索、召回和两阶段提取。不监听消息、不判断平台身份、不注册 Agent 工具。

> 当前源码的迁移头为 `memory_0012`。v0.2.0（`memory_0011`）可停写备份后原地升级。已有部署请先阅读[数据库迁移](docs/数据库迁移.md)，`memory_0010` 需离线导入新库，不要对旧库直接运行新版迁移或模式同步。

## 安装与接入

Python 3.11–3.14。生产使用 PostgreSQL；SQLite 仅用于单进程开发。数据库连接由 `nonebot-plugin-orm` 配置。

```bash
pip install -e ".[postgres]"
```

宿主插件中加载依赖，确保宿主已初始化 NoneBot。配置好数据库后，在宿主工程执行 `nb orm upgrade`。

```python
from nonebot import require

require("nonebot_plugin_memory")

from nonebot_plugin_memory import get_memory

memory = get_memory()


async def example(scope: str) -> str:
    await memory.remember(scope, "分析订单日志时优先关联 trace_id。", key="order_logs")
    return await memory.recall(scope, "如何分析订单日志？")
```

手工读写和关键词检索不需要模型。自动学习需在启动前 `memory.use_model(model)`，并配置：

```dotenv
MEMORY_TURN_RETENTION_DAYS=7
MEMORY_EXTRACTION_ENABLED=true
```

普通对话在执行前调用 `recall(scope, question)`，完整回答后调用 `record(conversation_id, user=question, assistant=answer, scope=scope)`。`record` 只持久化本轮增量，不等待模型。只需要给 Agent 提供搜索工具时，直接封装 `memory.search()` 即可。

- [Agent 接入与工具示例](docs/Agent接入指南.md) · [可执行 SDK 示例](examples/openai_agents.py) · [离线提取示例](examples/extraction.py)
- [公共 API 与配置](docs/接口与配置.md)
- [数据库升级与数据核对](docs/数据库迁移.md)
