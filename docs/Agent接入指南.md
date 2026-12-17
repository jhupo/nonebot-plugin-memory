# Agent 接入指南

记忆库不运行 Agent，也不监听 NoneBot 消息。[接口与配置](接口与配置.md)列出了可独立使用的全部方法。

## 1. 运行示例

在仓库根目录安装已声明的示例依赖。两个示例均创建临时 SQLite 库，默认离线运行。

```bash
pip install -e ".[openai-example]"
python -m examples.extraction
python -m examples.openai_agents
```

[提取示例](../examples/extraction.py)使用可预测的模型替身展示两步处理。[OpenAI Agents SDK 示例](../examples/openai_agents.py)使用 `ScriptedModel` 验证主动搜索和两次模型输入。只有手动传 `--model MODEL_ID` 才会用环境变量 `OPENAI_API_KEY`、`OPENAI_BASE_URL` 进行计费请求；这需要支持 Responses API 的 HTTPS 端点。临时示例运行时间短，不保证触发自动提取。

## 2. 宿主装配

```python
from nonebot import require

require("nonebot_plugin_memory")

from nonebot_plugin_memory import get_memory

memory = get_memory()
```

`get_memory()` 可在普通协程中直接使用；Matcher 可以使用 `Annotated[Memory, Depends(get_memory)]`。不要在模型工具中接受模型提供的 `scope`、用户 ID 或权限；宿主根据当前业务确定范围并传递本地上下文。

## 3. 只让 Agent 主动查询

```python
from agents import Agent, RunContextWrapper, function_tool


@function_tool
async def search_memory(ctx: RunContextWrapper[str], query: str) -> list[dict[str, str]]:
    """Search saved facts and past experiences for the current conversation."""
    rows = await memory.search(ctx.context, query, limit=5)
    return [{"id": row.id, "content": row.content} for row in rows]


agent = Agent[str](name="Assistant", tools=[search_memory])
```

执行 `Runner.run(agent, question, context=scope)`。需要开放修改时，宿主可另行封装 `remember`、`update`、`forget`，并决定是否要求确认。插件不安装工具，也不自动开放 `clear`。

## 4. 自动注入与记录

```python
from agents import RunConfig, Runner
from agents.run_config import ModelInputData


async def chat(conversation_id: str, scope: str, question: str, session) -> str:
    context = await memory.recall(scope, question)

    def inject(data) -> ModelInputData:
        current = data.model_data
        if not context:
            return current
        reference = {"role": "user", "content": context}
        return ModelInputData(instructions=current.instructions, input=[reference, *current.input])

    result = await Runner.run(
        agent,
        question,
        context=scope,
        session=session,
        run_config=RunConfig(call_model_input_filter=inject),
    )
    await memory.record(conversation_id, user=question, assistant=result.final_output, scope=scope)
    return result.final_output
```

仅用于完成一轮文本回答的情况。SDK Session 保存短期历史；插件只接收本轮增量。工具循环复用一次召回，不改共享指令。流式等待完整结果，审批暂停时等待恢复；失败或取消不记录成功回答。结构化输出由宿主选取需要保留的文本。多 Agent 切换时按目标范围重新决定是否注入。

## 5. 让插件学习

设置 `MEMORY_TURN_RETENTION_DAYS=7` 才允许记录。启动前向 `memory.use_model(model)` 传入实现 [LanguageModel](../src/nonebot_plugin_memory/model.py) 的对象，无须继承。它接收 `instructions`、JSON 字符串 `input` 和 JSON Schema `schema`，返回解析后的字典。真实调用参考 `examples/openai_agents.py` 的 `ResponsesModel`。

```python
await memory.record(
    "chat-1",
    scope="project:demo",
    user="分析订单日志时先关联 trace_id。",
    assistant="好的。",
    instructions="Prioritize corrections to log analysis procedures.",
    turn_id="message-42",
)
await memory.extract("chat-1", scope="project:demo")
```

启用 `MEMORY_EXTRACTION_ENABLED=true` 后无需每轮执行 `extract()`。`MEMORY_REVIEW=manual` 时用 `await memory.candidates(scope)` 查看建议，分别 `accept` 或 `reject`。普通手工读写不需要上述配置。

## 6. 可选向量模型

在宿主插件加载阶段装配模型和计数函数，不能等到首个对话请求再设置。`memory.use_embeddings(model)` 接收提供 `model_id: str` 与 `async embed(texts: list[str]) -> list[list[float]]` 的对象。模型标识应包含版本和维数，更换向量空间必须换标识。返回顺序与输入一致，每个向量应有限且非零。用 `search(scope, query, mode="hybrid")` 开启混合搜索；调用 `recall` 时要使用混合模式则另设 `MEMORY_RECALL_MODE=hybrid`。

写入、编辑或切换向量模型后，需要等待后台索引。`semantic` 在索引就绪前可能返回空列表；要求新写入的内容立即可按关键词查到时，使用 `keyword` 或 `hybrid`。查询不会触发文档向量生成。
