# nonebot-plugin-memory

NoneBot2 长期记忆库插件。宿主可以直接写入和纠正偏好、检索事实、为本次模型请求组合上下文，也可以按需开启对话蒸馏和 Skill 纠偏。插件不监听消息、不推断身份、不注册 Agent 工具，也不运行对话 Agent。提取、整合或生成模型摘要时，调用宿主提供的 `ModelClient`。

| 我想做什么 | 从这里开始 |
| --- | --- |
| 写入偏好、适配 Agent、注入记忆、从原文学习 | [Agent 接入指南](docs/Agent接入指南.md) · [完整 SDK 示例](examples/openai_agents.py) · [两阶段蒸馏示例](examples/distillation.py) |
| 查接口、默认配置、事务和 Skill 交付边界 | [实现架构与公开契约](docs/nonebot2-agent-memory-插件完整架构设计文档.md) |
| 升级数据库、回填关键词索引、运行验证 | [运维与验收](docs/运维与验收.md) |

## 从当前仓库安装

使用 Python 3.11–3.14。在仓库根目录安装到宿主环境：

```bash
pip install -e ".[postgres]"
```

生产并发以 PostgreSQL 为基准，SQLite 仅用于单进程开发。数据库连接由 `nonebot-plugin-orm` 配置。为每个部署提供独立命名空间和稳定的随机密钥，重启和恢复时保持一致：

```dotenv
MEMORY_NAMESPACE=assistant-prod
MEMORY_DIGEST_KEY=replace-with-a-stable-random-secret
```

## 接入已有宿主

下面的 `host_authorization_is_current`、`access`、`scope`、`request_id` 由宿主提供。先在插件加载阶段装配授权，不能等到收到第一条消息才装配：

```python
import nonebot

nonebot.require("nonebot_plugin_memory")
from nonebot_plugin_memory import AccessDeniedError, AccessPolicy, get_memory

memory = get_memory()


class HostAccessPolicy(AccessPolicy):
    async def check(self, access, *, action, scope):
        # 在宿主侧复核当前租户、主体、动作与范围；拒绝时抛 AccessDeniedError。
        if not host_authorization_is_current(access, action, scope):
            raise AccessDeniedError("not authorized")


memory.use_access_policy(HostAccessPolicy())
```

加载插件后，部署阶段执行 `nb orm upgrade`，确认迁移头包含 `memory_0010`，再启动应用。宿主在业务处理函数中签发 `MemoryAccess`，授予相应范围的 `remember` 和 `search`，然后主动调用：

```python
from nonebot_plugin_memory import MemoryQuery

entry = await memory.remember(
    access, target=scope, memory_key="reply_style", category="preference",
    content="回答请简洁。", request_id=request_id,
)
result = await memory.search(access, MemoryQuery(text="简洁", mode="keyword"))
```

同一写入重试复用 `request_id`；新的写入使用新 ID。显式记忆不需要模型、聊天记录或 Skill。若要让模型使用这些记忆，宿主在**每次模型调用前**执行 `memory.context.compose`，把返回片段渲染到本次请求副本。`search` 是主动查询，不会自动注入。

## 可选能力

- **对话学习**：保存原文需要明确 `MEMORY_RETENTION='{"trace_days":7}'` 等保留策略。自动提取另设 `MEMORY_EXTRACTION_ENABLED=true`，装配模型和后台授权，并在原文分段中声明允许学习的领域。
- **人工确认**：基础和 Skill 的本地采纳策略都默认 `auto`，不表示自动开启提取或自动获得权限。若只想人工审核 Skill，设置 `MEMORY_REVIEW='{"memory":"auto","skill":"manual"}'`。待审内容不注入。
- **Skill**：`MEMORY_SKILL_ENABLED=true` 开启本地扩展；学习新规则自动生效还需 `skill_auto_accept` 和用户纠正证据。外部交付默认关闭，必须单独装配 `SkillDelivery`。审批、发布、回滚均归宿主。
- **检索**：内置 `keyword` 与 `fulltext`。默认 `hybrid` 会尝试语义召回，未装配时通过 `degraded_backends` 报告；只需本地查询可明确选 `keyword`。

### PostgreSQL 检索加速

`memory_0010` 在条目上增加可失效的三字符指纹和版本列。默认 `MEMORY_LEXICAL_INDEX=scan`，无需额外数据库扩展。需要加速内置关键词检索时，先用 `shadow` 分批回填和对照，确认没有漏召回后再切换 `indexed`。SQLite、短词和全文模式仍按原文打分。详见[升级、回填与回退步骤](docs/运维与验收.md#3-词法索引投影)。

## 运行离线示例

```bash
uv run --no-project --with-editable ".[openai-example]" python -m examples.openai_agents
uv run --no-project --with-editable ".[test]" python -m examples.distillation
uv run --no-project --with-editable ".[test]" python -m examples.distillation --review
```

示例使用临时 SQLite 和本地模型替身，默认不需要模型密钥。第一条展示宿主工具和逐次注入，后两条对比自动采纳与人工确认。两个示例都可用 `--model` 切换到真实模型，见[在线验证](docs/Agent接入指南.md#在线验证会计费)。
