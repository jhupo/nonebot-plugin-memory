# nonebot-plugin-memory 实现架构与公开契约

数据库迁移头：`memory_0010`。参见 [Agent 接入指南](Agent接入指南.md) 和[运维与验收](运维与验收.md)。

## 1. 运行边界

这是一个由宿主主动调用的 NoneBot2 库插件。基础记忆可以独立完成显式纠正、两阶段学习、检索、摘要和上下文组合。Skill 是可选扩展，不是基础流程的前置步骤。没有平台消息监听器、内置身份推断、SDK 工具注册器或会话代理。

```mermaid
flowchart LR
    H[宿主插件 / Agent] -->|身份、受众、授权、原文| M[Memory]
    H -->|本次预算和扩展输入| C[Context]
    H -->|可选的规则和提案操作| K[SkillMemory]
    N[NoneBot2 配置和生命周期] --> M
    M --> W[条目与流水]
    M --> S[Search]
    M --> C
    C -->|按需取片段| K
    W --> DB[(ORM 权威数据)]
    S --> DB
    C --> DB
    S -->|可选| X[宿主检索后端]
    DB --> J[任务与租约]
    J --> D[TraceJob：授权、分窗、复核]
    D --> A[基础提取与整合]
    D -->|可选| B[Skill 提取与整合]
    A --> L[宿主 ModelClient]
    B --> L
    A --> DB
    B --> DB
    J --> E[扩展任务、索引与清理]
    E --> DB
    K --> DB
    K -->|可选 SkillDelivery| Y[宿主审批、发布、回滚]
```

| 使用方要做什么 | 调用入口 | 谁作最终决定 |
| --- | --- | --- |
| 保存或更正已确认的事实 | `memory.remember`，同一范围与稳定键，更新可传 `expected_revision` | 宿主授权写入，条目仲裁拒绝过期修订 |
| 查找详情或关键词 | `memory.get_entry`、`memory.search` | 本地权威数据与当前访问策略；外部命中不能授予权限 |
| 在本次请求中使用记忆 | `memory.context.compose` | 插件返回片段和省略原因，宿主渲染请求副本 |
| 保存对话并学习 | `record_turn`、`seal_trace`；必要时使用候选审核接口 | 宿主决定保留、领域与授权，后台按证据和采纳策略处理 |
| 本地 Skill 纠偏 | `get_skill_memory()` → `correct`、`accept`、`reject` | 规则作用于获准范围，不直接修改制品 |
| 提交制品变更建议 | `propose` 或 `propose_if_ready` → `submit` | 宿主决定审批、版本、发布、回滚及真实激活状态 |

## 2. 模块与生命周期

| 代码入口 | 职责与约束 |
| --- | --- |
| [插件入口](../src/nonebot_plugin_memory/__init__.py)、[Memory](../src/nonebot_plugin_memory/memory.py) | 插件元数据、ORM 依赖与模型登记、单例装配、生命周期和公开操作 |
| [scope.py](../src/nonebot_plugin_memory/scope.py)、[types.py](../src/nonebot_plugin_memory/types.py) | 宿主提供的授权、策略协议、查询和返回值；不导出活动数据库会话 |
| [entries](../src/nonebot_plugin_memory/entries/)、[traces](../src/nonebot_plugin_memory/traces/) | 显式写入与删除、原文记录、流协调、封存和回执 |
| [distillation](../src/nonebot_plugin_memory/distillation/) | 共享证据窗口、基础记忆提取、整合、落库和候选审核 |
| [retrieval](../src/nonebot_plugin_memory/retrieval/)、[indexing](../src/nonebot_plugin_memory/indexing/) | 通道召回、遮蔽、融合、回表；受管索引追赶和重建 |
| [context](../src/nonebot_plugin_memory/context/) | `Context` 管理范围快照与最终复核；`Composition` 负责选择、合并和预算，`Sources` 按批验证引用，`SummarySource` 生成并缓存摘要 |
| [extensions](../src/nonebot_plugin_memory/extensions/)、[skills](../src/nonebot_plugin_memory/skills/) | 扩展能力和受限执行环境；Skill 复用提取调度与证据读取，自己管理规则、候选、仲裁和提案交付 |
| [storage](../src/nonebot_plugin_memory/storage/)、[tasks](../src/nonebot_plugin_memory/tasks/)、[runtime.py](../src/nonebot_plugin_memory/runtime.py) | ORM、幂等、事件、任务认领、进程内并发与清理；数据库事务不跨模型调用 |

1. **加载**：宿主 `require("nonebot_plugin_memory")`。插件先加载 `nonebot_plugin_orm`，通过 `get_plugin_config(MemoryConfig)` 读取应用配置，登记全部 ORM 模型。Skill 的表与基础表属于同一迁移历史，开关只控制业务实例。
2. **启动前**：通过 `get_memory()` 装配授权策略及所需依赖。开启 Skill 后才可获取 `get_skill_memory()`；未开启会抛 `ExtensionUnavailableError`。配置来自应用环境，不需要再调用另一个配置入口。
3. **启动**：NoneBot 管理的实例检查迁移头包含 `memory_0010`，校验并冻结依赖；需要恢复时先重放遗忘清单，再按依赖启动扩展与后台任务。依赖不完整或恢复校验失败不能对外就绪。不要在每次消息处理时调用 `start()`。
4. **关闭**：运行时停止接收新任务，处理在途工作和租约，关闭扩展。未完成的持久任务依赖下一次认领与复核恢复。生产并发以 PostgreSQL 为基准；SQLite 限单进程开发。

## 3. 身份、授权与写入边界

`MemoryScope(namespace, key)` 是外部提供的不透明标识。部署的 `memory_namespace` 和业务范围的 `namespace` 不是同一个字段。共享数据库时先隔离部署，再在每次调用中提供有序 `readable_scopes` 和明确的 `writable_scopes`。不要把私人内容所在范围授权给公开会话。

`MemoryAccess` 同时携带主体、会话、实际受众、动作、策略版本、授权 ID、到期时间和关联 ID。`AccessPolicy.check` 由宿主检查当前许可，拒绝时抛 `AccessDeniedError`；后台 `BackgroundPolicy.resolve` 用稳定授权标识重新解析权限，而不是相信任务创建时的快照。相同阶段按动作和范围去重，跨外部调用或最终复核重新检查。请求 ID、游标、对象 ID、外部检索结果都不是凭证。

写操作按签名显式传 `request_id`。同一次操作重试复用 ID，业务意图改变时使用新 ID。走 [WriteRequest](../src/nonebot_plugin_memory/storage/idempotency.py) 的写路径按部署、主体、操作、目标摘要和请求 ID 定位回执；相同键而请求体不同会冲突。回执复用仍受保留期、授权和来源有效性约束。`expected_revision` 防止旧写覆盖新值，`clear_scope` 要求 `expected_generation`，二者不能互换。

## 4. 数据与事务

下面按职责列出统一迁移的 20 张表。表名统一省略 `memory_` 前缀。字段、约束和索引以[基础模型](../src/nonebot_plugin_memory/storage/models.py)、[流水模型](../src/nonebot_plugin_memory/storage/trace_models.py)、[Skill 模型](../src/nonebot_plugin_memory/storage/skill_models.py)和[迁移历史](../src/nonebot_plugin_memory/migrations/)为准。

| 数据 | 表 | 一致性边界 |
| --- | --- | --- |
| 范围与条目 | `scopes`、`entries`、`summaries` | 范围代次隔离清空前的数据；条目与范围修订防止复用过时摘要 |
| 流水 | `streams`、`traces`、`turns` | 流协调开放流水与封存竞争；封存后的原文不因迟到消息被改写 |
| 基础学习 | `observations`、`evidence` | 候选与原文证据分开；待审候选不是可检索条目 |
| 运行与事件 | `jobs`、`events` | 任务持久化、并发配额、租约与事件投递；外部处理需要幂等 |
| 回执和派生数据 | `idempotency`、`erasures`、`index_state` | 重试、删除水位及索引进度独立，外部删除未完成不能报完成 |
| Skill 本地学习 | `skill_candidates`、`skill_overrides`、`skill_rules` | 候选、纠偏修订和当前规则指针分离 |
| Skill 外部交付 | `skill_proposals`、`skill_deliveries`、`skill_activations` | 提案、交付状态与实际运行制品分别存储 |

条目变更由 `EntryChanges` 按批协调范围修订、摘要失效、可选索引、到期和事件。基础提取按外键顺序先写候选、再写证据；整合按稳定顺序锁定候选和目标，批量读取遗忘水位及新旧证据，按原决策顺序为每次变更分配范围修订并发出事件。后台工作先读获准输入，释放数据库事务后调用模型，再在写事务中复核租约、代次、来源及目标版本。数据库提交只能保证本地效果，外部调用丢响应时还需要宿主按稳定请求或事件 ID 去重。

## 5. 查询、摘要和本次注入

### 检索

`Memory.search` 不是上下文注入的前置步骤。传 `MemoryQuery` 做按需查询；排名结果没有翻页游标。候选或纠偏管理列表才按 `limit`、`cursor` 翻页，权限或绑定条件变化后不能沿用旧游标。

| 模式 | 当前行为 |
| --- | --- |
| `keyword` | 本地按范围筛选，使用 Unicode 规范化及子串打分；PostgreSQL 可先按三字符指纹取候选，最终仍以原文为准 |
| `fulltext` | 内置词法算法叠加中文二元词项等计分，不是数据库原生全文索引 |
| `semantic` | 需要宿主检索后端；按需装配 `EmbeddingProvider`。单独指定不可用通道时报错 |
| `hybrid` | 默认尝试关键词与语义，按配置加入全文；可选通道不可用时返回 `degraded_backends`，必需通道失败则报错 |

[Search](../src/nonebot_plugin_memory/retrieval/search.py) 先取得授权和范围、索引快照，执行通道召回，按权重和通道内去重名次融合，再回表检查可见性、修订与高优先范围同键遮蔽。[内置词法通道](../src/nonebot_plugin_memory/retrieval/lexical.py) 跨范围流式取候选，与回表共用[可见性判断](../src/nonebot_plugin_memory/retrieval/visibility.py)。高优先值即使不匹配查询，也不能暴露低优先旧值。结果受 `top_k` 和字符预算限制，返回前再次复核。`IndexWriter` 是可选的外部索引维护入口；受管分区重建、追赶和词法回退不能代替本地权威检查。

### 上下文

`memory.context.compose` **不调用模型**。[Composition](../src/nonebot_plugin_memory/context/composition.py) 先核验摘要来源，仅在摘要已选入预算后跳过覆盖的正文，其他条目按范围顺序流式读取。它读取基础条目、可用摘要与扩展片段，合并后复核范围和来源，返回 `MemoryContext`。预算使用宿主的 `count_tokens`：

```text
总上限 = min(budget.total_tokens, memory_context_tokens)
基础上限 = min(总上限, budget.summary_tokens, memory_summary_tokens)
```

`summary_tokens` 约束所有基础片段，不只是摘要。扩展还需显式分配 `extension_tokens`，未分配按零处理。基础片段按顺序选取，已覆盖来源不重复注入；放不下的可选片段完整省略并报告原因。必需纠偏可挤出尾部基础片段；无法完整保留时抛 `ContextRenderError`。宿主仍要按实际锚点渲染、再次计量，在每次模型请求前从可信原始指令重建，不能把上一次注入写回共享 Agent 或历史。

`memory.context.summarize` 是显式调用。命中有效摘要时仅加载来源身份、修订及有效期进行复核，不加载所有条目正文；否则未装配模型时按条目确定性整理，装配 `ModelClient` 时可调用 `purpose="summary"`。摘要按范围与代次存储，并检查策略、受众、范围版本及来源引用。关闭自动提取不等于禁止显式摘要使用已装配的模型。

## 6. 原文与两阶段蒸馏

```mermaid
flowchart TD
    T[宿主提交获准的 Turn] --> O[开放流水]
    O -->|显式封存或空闲到期| Z[封存快照]
    Z --> G{开启学习且授权、领域、保留期有效?}
    G -->|否| N[不执行该领域学习]
    G -->|是| E[按窗口提取候选]
    E --> V[核验原文引用与结构]
    V -->|无有效新事实| F[无新增条目]
    V -->|保存候选检查点| D[结合现有修订整合]
    D --> A{决策与采纳策略}
    A -->|自动且允许写入| U[复核来源和版本后写入]
    A -->|待确认| R[宿主展示原候选]
    R -->|确认| U
    R -->|拒绝| F
    A -->|补证据或忽略| F
    U --> C[下次查询或组合时可见]
```

- **输入**：`record_turn` 需要明确的 `memory_retention.trace_days`。宿主传入稳定来源、原始角色和分段内容，逐段设置 `allowed_domains`；空集合不允许任何领域学习。宿主提供 `outcome`，不从缺失的终态猜测成功。不要把注入片段重新当作用户证据。
- **封存**：`seal_trace` 或空闲任务结束当前流水；迟到数据不能改写封存输入。[TraceJob](../src/nonebot_plugin_memory/distillation/workflow.py) 负责后台授权和当前流水复核。基础与 Skill 共享 `Source` 的可见区间、分窗与引文定位；每个阶段自行校验模型结果。后续窗口重新鉴权，通常只重读该窗口的轮次，范围修订变化时复核完整输入，提交前始终核对全量可见快照。基础和 Skill 各自保存候选及整合进度，某一领域重试不应重做另一领域的已提交工作。
- **提取**：英文提示要求结构化 `candidates`，允许无操作。证据由 `turn_id`、`segment_index` 和逐字 `quote` 定位；程序按原文校验并计算 Unicode 区间，不要求模型数字符。未选入本次窗口的来源不等于被删除或失效。
- **整合**：模型返回 `decisions`，只允许引用获准候选和目标修订。`upsert` 写入或更新，`attach_evidence` 只补证据，`dismiss` 忽略，`needs_confirmation` 不会自动变为有效条目。显式纠正优先，迟到推断不能覆盖更新的明确意图。
- **可选人工确认**：`memory_review.memory=manual` 把原本可采纳的 `upsert` 留待审核。宿主调用 `list_candidates`，再对指定修订执行 `accept_candidate` 或 `reject_candidate`。`auto` 不绕过证据、权限或模型明确要求的确认。显式 `remember` 不经过后台审核队列。

提示词参考 OpenAI Agents Python `fc262f6f8ea2ad39d6f356f6a8149f5eb5da6ad3` 中 `src/agents/sandbox/memory/` 的提取与整合流程，但本插件不让模型读写沙箱文件。实际英文指令、结构与验证分别见[基础提示](../src/nonebot_plugin_memory/distillation/prompts.py)、[共享证据与分窗](../src/nonebot_plugin_memory/distillation/source.py)、[提取校验](../src/nonebot_plugin_memory/distillation/extraction.py)、[整合校验](../src/nonebot_plugin_memory/distillation/consolidation.py)、[Skill 蒸馏](../src/nonebot_plugin_memory/skills/distillation/model.py)。完整输入输出示例见[离线宿主](../examples/distillation.py)。[摘要生成与缓存](../src/nonebot_plugin_memory/context/summary.py) 属于上下文组合，读取已生效条目，不是蒸馏的第三阶段。

## 7. 后台任务、保留和恢复

`memory_jobs` 承载学习、索引、事件及清理等任务。入队统一使用 [enqueue](../src/nonebot_plugin_memory/tasks/__init__.py)，与调用方共享事务。每个进程各自限制 Worker 并发并轮转优先级。任务仍由数据库条件更新认领，因此多个进程可以共享队列；并发额度不再跨进程汇总。运行时使用数据库时间、租约令牌和续租；迟到执行者不能凭过期租约提交。遗忘、快任务、常规任务各有保留容量，慢模型不应占用遗忘槽。失败任务按尝试次数和重试时间处理，外部副作用仍需接收方去重。

[运行时](../src/nonebot_plugin_memory/runtime.py) 启动时根据已启用的能力生成 `(domain, kind)` 处理表。认领过滤和执行分派共用该表，索引任务还要匹配已装配的后端。需要模型或外部 I/O 的任务先在提交事务外准备结果，再在事务内复核、写入并结束租约；本地过期、遗忘清理直接在事务内执行。

扩展声明 `task_types`，通过 `ExtensionContext.enqueue` 提交引用，宿主实现 `run_task`，按 `job_id` 去重外部副作用。这里不接受任意函数或原文。用户委托的任务通过 `JobLease.authorize` 重新解析授权，核对主体、策略版本以及任务所需的会话或受众。删除衍生副本不依赖原用户仍有授权。

- **单条遗忘**：`forget` 指定条目，可携带预期修订。**清空**：`clear_scope` 要求目标及当前代次，换代后旧数据不能重新可见。两者都要区分本地不可读与所有外部副本已清除。使用 `get_erasure_status` 查看实际进度。
- **保留**：未设置 `trace_days` 不代表永久保留，而是不允许持久化流水。`entry_days` 是条目寿命上限，不延长更早的显式到期时间。候选、事件、幂等回执各自有保留期，不能依赖过期回执实现永久去重。
- **备份**：在可信在线实例持续执行 `manifest, digest = await recovery.export_manifest(memory)`，将清单放在备份之外，独立保管最新校验值。恢复时设置 `MEMORY_RESTORE_REQUIRED=true`，启动前调用 `memory.use_restore_manifest(manifest, expected_digest=digest)`。先重放水位，再开放业务。旧备份无法自行证明清单最新，`backup_until` 也不是物理销毁证明。

## 8. 宿主依赖和外部扩展

NoneBot 宿主用 `get_memory()` 取得已装配的实例，不要重复启动。独立装配用 `Memory(config=MemoryConfig(...))`，由调用者管理 `start()` / `stop()`；启用 Skill 时在启动前构造一次 `SkillMemory(memory)`。身份和范围由宿主构造，库不解析平台事件。

```python
from nonebot_plugin_memory import AccessPolicy, BackgroundPolicy, MemoryAccess, MemoryScope, get_memory
from nonebot_plugin_memory.providers import ModelClient, ModelResult
from nonebot_plugin_memory.retrieval import EmbeddingProvider, RetrievalBackend
from nonebot_plugin_memory.indexing import IndexWriter
from nonebot_plugin_memory.extensions import MemoryExtension, ContextContributor, EventHandler, ExtensionTaskHandler
from nonebot_plugin_memory.skills import SkillDelivery, SkillMemory, get_skill_memory
```

按实际能力选择接口。显式继承下列 `Protocol` 时，漏掉抽象方法会在实例化时报错。已有对象也可按方法签名接入，不必继承或套一层适配类。

| 能力 | 实现接口 | 启动前装配 |
| --- | --- | --- |
| 前台授权 / 后台重新授权 | `AccessPolicy.check` / `BackgroundPolicy.resolve`（同时实现 `check`） | `memory.use_access_policy(policy)` |
| 蒸馏与摘要 | `ModelClient.generate_structured` | `memory.use_model(client)` |
| 查询向量 | `EmbeddingProvider.embed` | `memory.use_embeddings(provider)` |
| 检索与索引维护 | `RetrievalBackend.search`、可选 `IndexWriter` | `memory.use_retrieval_backend(name, backend, writer=writer)` |
| Skill 交付 | `SkillDelivery` | `get_skill_memory().use_delivery(delivery)` |

独立领域扩展可继承与 `SkillMemory` 相同的 `MemoryExtension` 基类。只做元数据检查时，无需处理事件、派发任务或维护副本：

```python
from nonebot_plugin_memory.extensions import MemoryExtension


class Notes(MemoryExtension):
    name = "notes"

    def validate_turn_metadata(self, metadata):
        # 只收到 Turn.metadata["extensions"]["notes"] 的只读内容。
        if metadata.get("source") != "host":
            raise ValueError("unknown note source")


memory.register_extension(Notes())  # 在 NoneBot startup 前登记
```

按需实现 `ContextContributor.contribute`、`EventHandler.on_event` 或 `ExtensionTaskHandler.run_task`。声明持久化表的扩展必须提供真实的 `erase`，基类不会代为确认删除。事件和后台任务需要宿主提供 `BackgroundPolicy`。

只读贡献者不需要实现后台任务。通过 `memory.register_extension` 在启动前登记；扩展按登记顺序启动、逆序关闭；依赖装配由宿主负责。`memory_extensions` 只配置必需性、时限、预算和参数。扩展只能读取分配给自己的元数据和获准数据，不能自行提升片段权限。事件和任务可能重投，处理外部副作用时按事件或任务标识去重。第三方自有表由其自身维护迁移，不向内置迁移写入可选分支。

## 9. Skill：本地纠偏与交付分开

### 9.1 哪些情况要确认

| 来源 | 可以直接生效的条件 | 不满足时 |
| --- | --- | --- |
| 显式 `correct` | `skill_correct` 写入且具备 `skill_correct_activate`，证据、范围和修订有效 | 只有写入权限时保留待审；缺少写入权限则拒绝 |
| 学习新规则 | 启用 Skill 和提取，原文允许 `skill`，宿主提供 `used_skills`；`skill_extract`、`skill_consolidate` 获准，`memory_review.skill=auto`，前后均有 `skill_auto_accept`，存在用户纠正证据且规则没有历史修订 | 不自动替换已有规则；冲突或需确认的规则留待审核，重复输入不无限创建修订。只有助手证据时拒收 |
| 审核待审项 | 宿主对指定修订调用 `accept` 并通过相应授权 | `reject` 不激活。两种操作都不是制品审批 |

[规则写入](../src/nonebot_plugin_memory/skills/rules.py) 管理规则锁、修订和有效指针。[SkillContext](../src/nonebot_plugin_memory/skills/context.py) 按本次 `SkillRunContext` 和范围优先级联查并选取，借助[阶段内批量证据](../src/nonebot_plugin_memory/context/references.py)分别读取条目及流水，前后授权并复核证据和选择结果，再排除实际制品已纳入的 `(override_id, revision)`。片段携带 `precedence="override"`、`anchor`、`supersedes`、适用条件和 `required=True`。宿主把它紧贴对应 Skill 渲染，不与普通偏好混排，也不允许它覆盖宿主不可变规则。

[Overrides](../src/nonebot_plugin_memory/skills/overrides.py) 负责本地纠偏的写入、审核和查询。`list_overrides` 可以按状态筛选，但已过期和已遗忘的正文不会返回。规则快照、提案和注入的来源复核共用 `Sources`，不会跨请求缓存授权。

### 9.2 从本地规则到实际制品

[Proposals](../src/nonebot_plugin_memory/skills/proposals.py) 直接按目标选择仍有效且未纳入的规则，不经公开分页接口。达到阈值只会创建草案。[Delivery](../src/nonebot_plugin_memory/skills/delivery.py) 在授权后读取提案与交付状态，先保存提交意图，再调用宿主；同步通知和主动查询共用同一套状态核对。

```mermaid
sequenceDiagram
    participant H as 宿主
    participant K as SkillMemory
    participant D as 宿主 SkillDelivery
    H->>K: propose 或 propose_if_ready，指定实际激活快照
    K-->>H: 草稿或未达到阈值
    H->>K: validate_proposal 复核来源和基线
    H->>K: 显式 submit
    K->>D: submit，按 request_id 去重
    D-->>K: 稳定的外部请求标识
    Note over H,D: 审批、制品生成、发布与回滚在库外执行
    H->>K: sync_delivery
    K->>D: get_delivery / get_activation
    D-->>K: 交付状态与权威激活快照
    H->>K: 下一次运行传入实际制品纳入集合
```

`memory_skill_proposal_threshold` 只影响宿主主动调用 `propose_if_ready` 时是否形成草稿；不会定时提交。`submit` 按提案标识幂等，`sync_delivery` 每次刷新并拒绝旧状态覆盖新状态；两者均无需调用方生成请求 ID。宿主收到交付通知后调用 `sync_delivery` 重新拉取快照，不把通知正文当作权威状态。`status_sequence` 描述交付状态顺序，`activation_generation` 描述激活变更，`artifact_id` 标识制品。A → B → 回滚 A → C 可以复用制品 A 的身份，但不能复用过期的激活代次。审批通过不代表已部署；两个运行目标可以同时使用不同的制品和纠偏集合。

## 10. 配置与可观测性

以下字段对应 [MemoryConfig](../src/nonebot_plugin_memory/config.py)，应用 `.env` 示例使用大写名称。嵌套配置按 JSON 对象提供；不要把模型或策略对象写成环境变量。

| 字段（省略 `memory_`） | 默认及限制 |
| --- | --- |
| `namespace`、`digest_key` | 命名空间默认 `default`；密钥无默认值，启动必需。多进程和恢复实例保持一致 |
| `extraction_enabled`、`skill_enabled`、`skill_delivery_enabled` | 均为 `false`。提取还需要 `ModelClient`、`BackgroundPolicy.resolve`、正数 `trace_days`；交付需要 Skill 和 `use_delivery` |
| `review`、`skill_proposal_threshold` | `memory`、`skill` 均为 `auto`，可分别设 `manual`；提案阈值默认不设置 |
| `retention`、`restore_required` | `candidate_days`、`event_days`、`idempotency_days` 均为 30；`trace_days`、`entry_days`、`backup_days` 未设置。恢复强制检查默认关闭 |
| `idle_timeout_minutes`、`extraction_max_chars`、`observation_window` | 20 分钟、48,000 字符、256；分别约束空闲封存、提取输入和观察窗口 |
| `key_aliases`、`extensions` | 均为空映射。别名直接指向规范键，不允许别名链；扩展依赖和预算按名称指定 |
| `retrieval_mode`、`retrieval_backends`、`rrf_k` | `hybrid`、空映射、60。通道配置默认权重 1、超时 5 秒、候选上限 50 |
| `lexical_index` | `scan`（默认）、`shadow`（全量打分并比对指纹）、`indexed`（候选过滤）。只影响内置关键词通道，详见[部署步骤](运维与验收.md#3-词法索引投影) |
| `search_top_k`、`search_max_top_k` | 10、50；查询不能超过配置上限 |
| `context_tokens`、`summary_tokens` | 1,500、500；实际基础预算见 §5 |
| `worker` | 遗忘、快任务和常规槽各 1；轮询 1 秒、租约 60 秒、续租 15 秒、最多尝试 5 次、重试间隔配置 60 秒、模型超时 90 秒、关闭等待 5 秒 |

公开错误通过 `error.message()` 取得当前应用语言文案；[i18n](../src/nonebot_plugin_memory/i18n/) 使用 Tarina，不额外设置插件语言。模型提示保持英文。宿主按异常的 `code`、`request_id` 和 `retryable` 处理，不把内部异常链直接展示给用户。`await monitoring.snapshot(memory)` 提供队列、候选、索引和清理进度以及进程内调用指标；它不是端到端分位数报告。模型客户端可用 `ModelResult` 返回实际输入和输出用量。

## 附录：核心公开签名

以下为接口摘录，不是需要宿主复制的实现。返回对象和其余类型见 [types.py](../src/nonebot_plugin_memory/types.py) 与 [skills/types.py](../src/nonebot_plugin_memory/skills/types.py)。

```python
from __future__ import annotations

from abc import abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol


def get_memory() -> Memory: ...


@dataclass(frozen=True)
class MemoryScope:
    namespace: str
    key: str


@dataclass(frozen=True)
class MemoryAccess:
    principal_id: str
    conversation_key: str
    audience: tuple[str, ...]
    readable_scopes: tuple[MemoryScope, ...]
    writable_scopes: tuple[MemoryScope, ...]
    actions: frozenset[str]
    policy_version: str
    grant_id: str
    expires_at: datetime
    correlation_id: str


class AccessPolicy(Protocol):
    @abstractmethod
    async def check(
        self, access: MemoryAccess, *, action: str,
        scope: MemoryScope | None,
    ) -> None: ...


class Context:
    async def compose(
        self,
        access: MemoryAccess,
        *,
        budget: ContextBudget,
        extension_inputs: Mapping[str, object] | None = None,
    ) -> MemoryContext: ...

    async def summarize(
        self, access: MemoryAccess, scope: MemoryScope, *, request_id: str,
    ) -> MemorySummary: ...


class Memory:
    context: Context

    def __init__(self, *, config: MemoryConfig) -> None: ...

    def register_extension(self, extension: MemoryExtension | ContextContributor | EventHandler | ExtensionTaskHandler) -> None: ...
    def use_access_policy(self, policy: AccessPolicy) -> None: ...
    def use_model(self, client: ModelClient) -> None: ...
    def use_embeddings(self, provider: EmbeddingProvider) -> None: ...
    def use_retrieval_backend(
        self, name: str, backend: RetrievalBackend, *, writer: IndexWriter | None = None,
    ) -> None: ...
    def use_restore_manifest(self, manifest: str, *, expected_digest: str) -> None: ...
    async def rebuild_index(
        self, access: MemoryAccess, *, target: MemoryScope, backend: str, request_id: str,
    ) -> str: ...
    async def start(self) -> None: ...
    async def stop(self) -> None: ...

    async def record_turn(
        self,
        access: MemoryAccess,
        turn: Turn,
        *,
        target: MemoryScope,
        trace_id: str | None = None,
        request_id: str,
    ) -> TurnReceipt: ...

    async def remember(
        self,
        access: MemoryAccess,
        *,
        target: MemoryScope,
        memory_key: str,
        content: str,
        category: str,
        request_id: str,
        expected_revision: int | None = None,
        expires_at: datetime | None = None,
    ) -> MemoryEntry: ...

    async def seal_trace(
        self, access: MemoryAccess, *, trace_id: str,
        reason: str, request_id: str,
    ) -> TraceReceipt: ...

    async def get_entry(
        self, access: MemoryAccess, *, entry_id: str,
    ) -> MemoryEntry | None: ...

    async def search(
        self,
        access: MemoryAccess,
        query: MemoryQuery,
    ) -> SearchResult: ...

    async def forget(
        self,
        access: MemoryAccess,
        *,
        entry_id: str,
        request_id: str,
        expected_revision: int | None = None,
    ) -> ErasureReceipt: ...

    async def clear_scope(
        self, access: MemoryAccess, *, target: MemoryScope,
        expected_generation: int, request_id: str,
    ) -> ErasureReceipt: ...

    async def get_erasure_status(
        self, access: MemoryAccess, *, erasure_id: str,
    ) -> ErasureStatus: ...

    async def list_candidates(
        self, access: MemoryAccess, *, target: MemoryScope,
        limit: int = 20, cursor: str | None = None,
    ) -> CandidatePage: ...

    async def accept_candidate(
        self, access: MemoryAccess, *, candidate_id: str,
        expected_revision: int, request_id: str,
    ) -> MemoryEntry: ...

    async def reject_candidate(
        self, access: MemoryAccess, *, candidate_id: str,
        expected_revision: int, request_id: str,
    ) -> CandidateReceipt: ...


@dataclass(frozen=True)
class ContextReference:
    domain: str
    object_id: str
    scope: MemoryScope
    generation: int
    revision: int


@dataclass(frozen=True)
class ContextFragment:
    fragment_id: str
    content: str
    source: str
    references: tuple[ContextReference, ...]
    precedence: Literal["normal", "override"] = "normal"
    anchor: str | None = None
    supersedes: tuple[str, ...] = ()
    applicability: str | None = None
    required: bool = False


@dataclass(frozen=True)
class ContextOmission:
    fragment_id: str
    reason: str


@dataclass(frozen=True)
class MemoryContext:
    fragments: tuple[ContextFragment, ...]
    tokens_used: int
    omissions: tuple[ContextOmission, ...]
    degraded_extensions: tuple[str, ...]


class SkillDelivery(Protocol):
    @abstractmethod
    async def submit(self, request: DeliveryRequest) -> str: ...
    @abstractmethod
    async def get_delivery(self, external_request_id: str) -> DeliveryStatus: ...
    @abstractmethod
    async def get_activation(self, target: DeliveryTarget, *, skill_key: str) -> SkillActivation | None: ...
```

### SkillMemory

```python
class SkillMemory(MemoryExtension):
    def __init__(self, memory: Memory) -> None: ...
    def use_delivery(self, delivery: SkillDelivery) -> None: ...
    async def contribute(
        self, access: MemoryAccess, *, run: SkillRunContext,
    ) -> tuple[ContextFragment, ...]: ...
    async def propose_if_ready(
        self, access: MemoryAccess, *, activation: SkillActivation, request_id: str,
    ) -> SkillProposal | None: ...
    async def correct(
        self, access: MemoryAccess, *, target: MemoryScope,
        skill_key: str, rule_key: str, condition: str,
        old_behavior: str, new_behavior: str,
        evidence: tuple[ContextReference, ...],
        request_id: str, expected_revision: int | None = None,
        expires_at: datetime | None = None,
    ) -> SkillOverride: ...

    async def accept(
        self, access: MemoryAccess, *, override_id: str,
        expected_revision: int, request_id: str,
    ) -> SkillOverride: ...

    async def reject(
        self, access: MemoryAccess, *, override_id: str,
        expected_revision: int, request_id: str,
    ) -> SkillOverride: ...

    async def get_override(
        self, access: MemoryAccess, *, override_id: str,
    ) -> SkillOverride | None: ...

    async def list_overrides(
        self, access: MemoryAccess, *, target: MemoryScope,
        skill_key: str | None = None, status: str | None = None,
        limit: int = 20, cursor: str | None = None,
    ) -> SkillOverridePage: ...

    async def propose(
        self, access: MemoryAccess, *, target: DeliveryTarget,
        skill_key: str, base_artifact_id: str,
        expected_activation_generation: int,
        override_refs: tuple[tuple[str, int], ...],
        request_id: str,
    ) -> SkillProposal: ...

    async def submit(
        self, access: MemoryAccess, *, proposal_id: str,
    ) -> DeliveryReceipt: ...

    async def get_proposal(
        self, access: MemoryAccess, *, proposal_id: str,
    ) -> SkillProposalStatus | None: ...

    async def sync_delivery(
        self, access: MemoryAccess, *, proposal_id: str,
    ) -> SkillProposalStatus: ...

    async def validate_proposal(
        self, access: MemoryAccess, *, proposal_id: str,
    ) -> ProposalValidation: ...

```
