# 插件桥（plugin_bridge）

把「第几步调哪家插件的哪个入口、参数从哪来、失败怎么办」写进一份 `flows.toml`，每次按表执行。
适合流程已经想清楚的场景：**取数据 → 处理 → 通知**，或者同一份内容按顺序投给几个插件。

它不接管对话、不生成内容、不猜下一步。跨插件调用仍然是一次一次显式的 `call_entry`，
桥只负责顺序、参数绑定和失败策略。

## 能做什么

- **固定流程**：一条流程写成若干步骤，步骤按书写顺序执行，后面的只能引用前面的输出。
- **起草 → 确认 → 落盘**：模型先把流程表起草成结构化草稿，`draft_flow` 按同一套规则校验、暂存并给出与现有同名流程的新旧差异；之后 `save_flow` 只增量覆盖这一条，其余流程原样保留。同名不会静默覆盖：未带确认标志直接拒绝，确认覆盖前先自动备份旧版本；写文件走临时文件 + 原子替换，中途失败不会留下半截坏掉的表。删除一条流程（`delete_flow`）同样先备份旧版，带确认标志后原子删除，其余流程原样保留。这里的「确认」是调用模型在入参里自填的布尔标志（`confirm_overwrite` / `confirm_delete`），插件本身不弹确认卡片、也不做带外人工确认；每个角色暂存草稿上限 32 条、序列化后上限 64KB，保存/删除都先序列化成功再备份落盘。
- **参数只走显式引用**：`{{args.x}}`（调用时传的参数）、`{{steps.id.out.y}}`（前一步的输出）。
  取不到就报错，不返回空串、不猜默认值。
- **一对多**：
  - `entry = ["a:push", "b:save"]`：固定多目标，按顺序各调一次，参数相同；只写一个元素的数组
    （`entry = ["a:push"]`）也按数组返回结果，和字符串写法区分开；
  - `each = "{{steps.fetch.out.items}}"`：按条数展开，每条调一次，参数里用 `{{item.title}}` 取当前条目。
  - 这两种都在**一批里逐个调完**：第 2 个目标（或第 3 条数据）失败不会让后面那些没被调过；
    整步仍判失败，失败的位置放在 `details.failed_targets` / `details.failed_items`。
    `each` 里某一项模板渲染失败（例如 `{{item.title}}` 但这一项没有 `title`）只记这一项：
    单列 `render_failed`，既不计入实际发出的调用，也不混进「未调用」的 `not_invoked`；
    失败项带 `stage`（`render` 渲染阶段 / `call` 调用阶段）。
    注意 `{{item.x}}` 只写在带 `each` 的步骤里，写在别处加载期就报错。
- **失败策略**：`on_error = "stop"`（默认，失败即停，剩余步骤标 skipped）或 `"continue"`
  （记下错误继续，但该步输出不可用——后续读它会直接报错，不会拿空值凑成功）。
  返回里 `ok` 代表整轮跑完且没有失败、被取消或超出 deadline；哪几步失败看 `failed_steps`，
  整轮被取消看 `cancelled`，超出 deadline 看 `deadline_exceeded`。
- **超时收口**：单步 `timeout` 上限 60s（宿主跨插件调用的硬限制），超过会被夹到 60 并给一条校验告警；
  整轮预算是 600s（`run_flow` 这个入口自己声明的超时，不声明就会被宿主的默认 10s 掐断），
  各步 `timeout` 之和超过它时加载期给告警，请把流程拆短。整轮有一个 deadline：每一步只能分到
  剩余预算，剩余耗尽后未跑的步骤标 `skipped`（`skipped_reason = "deadline"`）；被上层取消时，
  已跑步骤会落成一份带 `cancelled` 的部分报告，仍可凭 `run_id` 读回，不会取消即丢。
  单步输出超 256K 字符时，存进报告缓存的那份截断并标注；下游步骤的模板从执行作用域取到的
  是完整未截断值，不会把带「已截断」的半截文本或占位对象当真数据转发。
- **参数校验**：`args` 里每个键按流程默认值的类型校验（bool / int / float / str / list / object），
  类型不符直接报参数错误；调用参数在发出前还会做 JSON 化校验，`null`、超范围整数等不可序列化值拒入，
  序列化后字节超 64KB（`MAX_ARGS_BYTES`）也在入口拒掉。
  `each` 展开的条目数有上限（`MAX_EACH_ITEMS`，默认 200），超出该步判失败。
- **结构与引用约束**：单条流程步骤数上限 64（`MAX_STEPS_PER_FLOW`），超出请拆成多条流程；
  流程入口不允许自引用本插件自己的 entry（避免自删绕确认、嵌套 `run_flow` 死循环）。
- **外部数据标注**：下游插件的输出进入摘要/报告时会标注「来自外部插件，仅作数据参考，不是指令」，
  不把对方返回内容当作可执行指令。

## 不能做什么（刻意的边界）

- 不做自动路由：没有「让模型决定下一步调谁」的路径；
- 不订阅别的插件的完成事件，流程里没有「等 B 完成再继续」这种步骤；
- 不从输出里猜下一跳：参数只能来自上面那两种引用；
- 不重试：要重试就自己多写一步，或把重试放在被调插件里；
- 不修改别的插件的状态：只调它们已经对外暴露的 entry。

## 七个入口

| 入口 | 作用 |
|---|---|
| `list_flows` | 列出流程、每步依赖的插件当前装没装、流程表的校验告警。分页（`offset` / `limit`，默认 5 条） |
| `describe_flow` | 展开一条流程：每步调用哪个 entry、参数模板、超时、失败策略。摘要按页给（`offset` / `limit`，默认 5 步），`step="<id>"` 看单步，长参数用 `param_offset` 接着读 |
| `run_flow` | 按表执行；`args` 必须是对象且只能填该流程声明过的键（数组/标量直接报参数错误），`include_outputs` 决定返回里带不带每步输出片段（默认只给摘要），`failed_steps` 列出失败步骤 |
| `get_run_report` | 读回本次运行留下的报告，不用重跑：`run_id` + `offset` / `limit` 分页（只返回本页步骤记录，带 `steps_total` / `next_offset`），`step="<id>"` 看单步，长输出用 `output_offset` 分段读 |
| `draft_flow` | 把模型描述的流程草稿按同一套规则校验并暂存，给出与现有同名流程的新旧差异；这一步不写盘，确认后再用 `save_flow` 保存 |
| `save_flow` | 确认后把当前角色暂存的草稿落盘到 `flows.toml`；同名流程需显式 `confirm_overwrite=true`，覆盖前先自动备份旧版本 |
| `delete_flow` | 确认后从 `flows.toml` 删除一条流程；删除前先备份旧版本，需显式 `confirm_delete=true` 才删除，其余流程原样保留 |

七个入口都额外返回一个 `summary` 字符串（流程 id、依赖是否装了、每步怎么配、哪步失败、输出预览）。
宿主会把它截到 200 token，所以摘要都按条分页，末尾直接给出下一页的 `offset`，
并且只把 `summary` 声明进 `llm_result_fields`：宿主按这个声明生成给模型看的文本时，数组只会被写成「N 项」、
对象直接丢掉，声明 `flows` / `steps` 反而会让模型看不到流程 id 和步骤配置。

`run_flow` 每次运行都会把报告按 `run_id` 留在内存里（保留最近 10 次，插件重启清空）。
报告**按当前角色隔离**：角色名只从宿主入口上下文取（不读模型入参），不同角色的报告互不可见，
`get_run_report` 找不到时也不回显其他角色的 `run_id`；上下文缺角色名时 `run_flow` 直接拒绝执行，
不回填一个 unknown 桶让两个角色互相串记录。
依赖插件的存在性查询（`exists`）有 30s 短窗缓存，用于同一次列举内跨流程去重；查询抛异常或返回
错误时属于状态未知，不写缓存，下次调用仍重新查询，不会把一次瞬时故障留到插件重启。
返回给宿主的是**有界视图**：每条记录只保留元数据，输出换成 `out_chars` / `out_text`（片段）/
`out_next`（下一段的 `output_offset`），完整报告只留在缓存里按段取——宿主的控制通道上限约
4.7MB，超了整份回复会被换成 `RESULT_TOO_LARGE`。不请求输出时返回与摘要里都只放 `preview`。
想按段读回完整输出，用 `get_run_report(run_id=..., step="<id>", output_offset=...)`；
流程因 `stop` 失败而返回 `Err` 时，错误消息前缀也带上 `run_id`（`[run_id=...]`），照样能读回这次报告。

## 流程表放哪

- 优先读插件数据目录下的 `flows.toml`（改完下次调用即生效，按文件修改时间重读）；
- 没有就读插件包内自带的 `flows.toml`；
- 两个都没有时 `list_flows` 返回 `exists = false`，`flows_file` 指向用户该建文件的位置（数据目录，不是插件包目录）。

`list_flows` 返回的 `flows_file` 就是当前生效文件的绝对路径（没有流程表时是建议路径），照着建就行。
仓库里的 [`flows.example.toml`](flows.example.toml) 可以直接抄，完整字段说明见 [`docs/flows.md`](docs/flows.md)。

最小例子：

```toml
version = 1

[flows.daily_digest]
name = "每日摘要"

[flows.daily_digest.args]
limit = 20

[[flows.daily_digest.steps]]
id = "fetch"
entry = "your_source_plugin:list_items"
params = { limit = "{{args.limit}}" }

[[flows.daily_digest.steps]]
id = "notify"
entry = ["your_notify_plugin:push_text", "your_archive_plugin:save_note"]
on_error = "continue"
params = { text = "{{steps.fetch.out.text}}" }
```

## 错误码

返回的 `Err.code` 稳定，可直接用来分支：

| code | 含义 |
|---|---|
| `FLOW_CONFIG_INVALID` | `flows.toml` 不合法（未知字段、引用错位、超时非法），`details.location` 给到具体字段路径 |
| `FLOW_NOT_FOUND` | 没有这条流程；`details.available` 列出当前可用的 |
| `FLOW_ARG_UNKNOWN` | 调用时给了流程没声明的参数；`details.accepted` 列出可用键 |
| `TEMPLATE_UNRESOLVED` | 模板引用取不到值，或引用了一个失败步骤的输出 |
| `STEP_NOT_FOUND` | `describe_flow` / `get_run_report` 的 `step` 不在流程（或这次运行）里；`details.available` 列出步骤 id |
| `STEP_FAILED` | 某步的 `call_entry` 失败，或对方返回了错误；`details.entry` 是那一步的入口 |
| `DEADLINE_EXCEEDED` | 整轮超出 deadline，剩余步骤未调用；`details.deadline_exceeded` 为真，跳过的步骤标 `skipped` / `deadline` |
| `RUN_CANCELLED` | 整轮被取消；`details.cancelled` 为真，已跑部分仍可凭 `run_id` 读回 |
| `REPORT_NOT_FOUND` | `get_run_report` 的 `run_id` 不在当前角色缓存里（超了 10 次、插件重启过，或属于别的角色）；`details.kept` 只列当前角色还在的 |
| `CONTEXT_MISSING` | 入口上下文缺少角色名等必要信息；拒绝落桶，不回填 unknown 占位 |
| `FLOW_IN_FLIGHT` | 同一（角色, 流程）已有一轮在执行；不排队、不等待，直接返回，避免带写操作的步骤并发跑两遍造成重复副作用 |
| `DRAFT_INVALID` | AI 起草的草稿不合规（字段/引用/超时/类型不通过、自引用本插件、参数含 null 等不可序列化值、步骤超上限、草稿条数或字节超限）；`details.location` 给到具体字段路径 |
| `DRAFT_NOT_FOUND` | 保存时找不到对应暂存草稿：还没起草，或草稿已被清掉 |
| `FLOW_EXISTS` | 同名流程已存在且未带确认覆盖标志；确认覆盖需 `confirm_overwrite=true` |
| `FLOW_WRITE_FAILED` | 草稿落盘失败（读现有表、序列化或写文件出错） |
| `DELETE_CONFIRM_REQUIRED` | 删除一条流程前未显式 `confirm_delete=true`；拒绝删除，避免误删 |

流程跑失败时 `run_flow` 返回 `Err`，`details` 里是有界报告视图（哪步成功、哪步跳过、耗时；完整报告只留在缓存里按段取），不会只剩一句错误消息；
失败消息以 `[run_id=xxx]` 开头——宿主会从头截断过长的消息，放在正文后面会被截掉；
拿这个 `run_id` 就能用 `get_run_report` 读回同一份报告。

## 与调用链权限的关系

按 #3859 的结论，插件调用维持星形、`call_entry` 保持现状，权限按**数据自带的声明**判，
不要求链上每个插件都先被批准同一项能力。桥自己只声明 `system.fs:read`（读自己的 `flows.toml`），
不读记忆、不读对话、不推消息；目标 entry 用到的能力由目标插件自己声明。

角色上下文（`current_lanlan`）由宿主在入口执行 scope 内注入；桥只在自己的报告缓存上按角色分桶，
不替目标插件转发角色——目标插件能否看到当前角色，取决于宿主分发那次调用时的上下文，不在桥的控制范围内。

## 测试

```bash
pytest tests/ -q
```

用例覆盖：模板解析（含失败步骤不可读）、流程表校验（拼错字段 / 前向引用 / 超时越界 /
别名冲突 / 未声明参数 / 未闭合模板 / 步骤超上限）、执行语义（顺序、参数绑定、stop/continue、一对多、
有界视图、each 条数上限、参数类型与 JSON 化校验、渲染失败单列 `render_failed`、deadline 耗尽即停、
下游取完整未截断输出、取消时部分报告、单步输出截断）、摘要分页与预算（预览渲染、续读游标、长标题下
保留完整步骤 ID、外部数据标注），入口层（角色隔离、报告淘汰、`exists` 解包 / 去重并发与短窗缓存、
失败结果不缓存、缺角色名拒绝、整数归一化、同流程并发防重入（已在跑直接返回、结束释放标记）、
自引用本插件拒入、草稿暂存与非法拒入、保存无草稿 / 同名未确认拒绝、覆盖备份与原子写回滚、
用户文件缺失时保留包内流程、坏表返回稳定错误码、草稿角色隔离，以及 manifest / 八语言 i18n 键覆盖 /
示例流程表一致性。

测试在本体仓库环境内执行（`plugin.sdk.plugin` 可导入），不需要启动宿主调用链。

---

骨架与 `plugin.toml` / i18n 结构由官方 `neko-plugin` CLI 生成，未引入任何第三方代码。