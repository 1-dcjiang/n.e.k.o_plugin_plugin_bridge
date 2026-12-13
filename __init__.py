"""插件桥 —— 按用户写定的流程表执行固定步骤。

定位（维护方在 #3859 的结论）：**不做通用路由**。跨插件调用仍然是一次一次显式的
``call_entry``，只是把「第几步调谁、参数从哪来、失败怎么办」从对话里挪到
``flows.toml`` 里，保证每次执行走同一条路。

因此这里刻意不做这些事：

* 不订阅别的插件的完成事件，不等待回调——流程表里没有「等 B 完成」这种步骤；
* 不从输出里猜下一跳，参数只能来自 ``{{args.x}}`` / ``{{steps.id.out.y}}``；
* 不接管对话、不注入提示词、不起定时器；被调用一次就做一次；
* 不重试：失败按 ``on_error`` 决定停或继续，要重试就自己多写一步。

流程表位置：数据目录下的 ``flows.toml`` 优先（改完下次调用即生效，按 mtime 重读），
没有就用插件包内自带的 ``flows.toml``；两者都没有时 ``list_flows`` 返回 ``exists=false``。
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from pathlib import Path
from typing import Any

from plugin.sdk.plugin import Err, NekoPluginBase, Ok, SdkError, lifecycle, neko_plugin, plugin_entry, tr

from .bridge import draft
from .bridge.errors import (
    BridgeError,
    ContextMissing,
    DeleteConfirmRequired,
    DraftInvalid,
    DraftNotFound,
    FlowConfigError,
    FlowExists,
    FlowInFlight,
    FlowNotFound,
    FlowWriteFailed,
    StepFailed,
)
from .bridge.flows import TOTAL_TIMEOUT, Flow, FlowBook, load_flows_file, parse_flow_dict
from .bridge.runner import FlowRunner, bounded_report
from .bridge.summary import DEFAULT_PAGE, flow_summary, flows_summary, report_summary, run_summary

PLUGIN_ROOT = Path(__file__).resolve().parent

#: 最近几次运行的报告留在这里，get_run_report 按 run_id 取回；只留最近 10 次，免得吃内存。
MAX_KEPT_REPORTS = 10
#: exists 成功结果的缓存时长（秒）：同一次列举内去重，跨列举短窗复用；失败结果不缓存。
PRESENT_CACHE_TTL = 30.0
#: 每个角色最多暂存几条草稿：避免反复起草把内存占满。
MAX_DRAFTS_PER_ROLE = 32
#: 单条草稿序列化后的字节上限（64 KiB）。
MAX_DRAFT_BYTES = 64 * 1024

_FLOW_ID_DOC = "流程 id，见 list_flows / describe_flow"
_RUN_ID_DOC = "run_flow 返回的 run_id；用它可以在不重跑流程的前提下读回这次报告"
_ARGS_DOC = "流程参数：只能填该流程在 [flows.<id>.args] 里声明过的键，没声明的会被拒绝"


@neko_plugin
class PluginBridgePlugin(NekoPluginBase):
    """固定流程执行器。"""

    def __init__(self, ctx):
        super().__init__(ctx)
        self._cache: tuple[str, int, int, FlowBook] | None = None
        # 角色桶：归一化角色名 -> run_id -> 这次运行的完整报告；不同角色互不可见。
        self._reports: dict[str, dict[str, dict[str, Any]]] = {}
        # plugins.exists 成功结果按 plugin_id 缓存（到期时间戳, 布尔值）：同一次 list 里
        # 跨流程去重；失败/异常结果不缓存，避免一次瞬时故障把「状态未知」留到插件重启。
        self._present_cache: dict[str, tuple[float, bool]] = {}
        # 正在执行的 (角色, 流程) 标记：无等待、不排队；已在跑直接返回 FLOW_IN_FLIGHT。
        self._in_flight: set[tuple[str, str]] = set()
        # 暂存草稿：归一化角色名 -> flow_id -> 校验通过的草稿 raw。只在进程内存，重启清空。
        self._drafts: dict[str, dict[str, dict[str, Any]]] = {}

    @lifecycle(id="startup")
    async def on_startup(self, **_):
        # 流程表按 mtime 懒加载，启动期没有要预热的状态；报告缓存随进程存活。
        return Ok({"status": "running"})

    @lifecycle(id="shutdown")
    async def on_shutdown(self, **_):
        self._reports.clear()
        self._present_cache.clear()
        self._in_flight.clear()
        self._drafts.clear()
        self._cache = None
        self.logger.info("PluginBridge shutdown")
        return Ok({"status": "shutdown"})

    # ------------------------------------------------------------------ 流程表
    def _user_flows_path(self) -> Path:
        """用户自己写的那份流程表放在哪（数据目录）。"""
        return Path(self.data_path("flows.toml"))

    def _flows_path(self) -> tuple[Path, bool]:
        user = self._user_flows_path()
        if user.is_file():
            return user, True
        return PLUGIN_ROOT / "flows.toml", False

    def _book(self) -> FlowBook:
        path, is_user = self._flows_path()
        if not path.is_file():
            return FlowBook(flows={}, source=str(path), exists=False)
        try:
            stat = path.stat()
            mtime_ns = stat.st_mtime_ns
            size = stat.st_size
        except OSError:
            mtime_ns, size = 0, 0
        cached = self._cache
        if cached is not None and cached[0] == str(path) and cached[1] == mtime_ns and cached[2] == size:
            return cached[3]
        book = load_flows_file(path)
        self._cache = (str(path), mtime_ns, size, book)
        self._log("info", f"loaded {len(book.flows)} flow(s) from {path.name} (user={is_user})")
        return book

    def _flow(self, flow_id: str) -> tuple[Flow, FlowBook]:
        book = self._book()
        wanted = (flow_id or "").strip()
        flow = book.flows.get(wanted)
        if flow is None:
            raise FlowNotFound(
                f"没有流程 {wanted!r}" if wanted else "flow_id 不能为空",
                details={"flow": wanted, "available": sorted(book.flows)},
            )
        self._assert_no_self_ref(flow)
        return flow, book

    def _assert_no_self_ref(self, flow: Flow) -> None:
        """拒绝流程调用本插件自己的入口：避免自删绕确认、嵌套 run_flow 死循环。"""
        self_id = self.plugin_id
        for ref in flow.entries:
            target_id = ref.split(":", 1)[0].strip()
            if target_id == self_id:
                raise FlowConfigError(
                    f"流程不能调用本插件自己的入口 {ref!r}",
                    details={"flow": flow.id, "entry": ref},
                )

    @staticmethod
    def _read_text(path: Path) -> str | None:
        return path.read_text(encoding="utf-8-sig") if path.is_file() else None

    # ------------------------------------------------------------------ 查询
    @plugin_entry(
        id="list_flows",
        name=tr("entries.listFlows.name", default="列出流程"),
        description=tr(
            "entries.listFlows.description",
            default="列出 flows.toml 里写定的流程、依赖的插件当前是否装了，以及流程表有没有校验告警。",
        ),
        input_schema={
            "type": "object",
            "properties": {
                "offset": {"type": "integer", "minimum": 0, "description": "从第几条开始列；默认 0，摘要里会给出下一页的值"},
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 20,
                    "description": f"这一页最多列几条，默认 {DEFAULT_PAGE}；实际还会按结果长度收敛",
                },
            },
        },
        # 只声明一个字符串字段：宿主按 llm_result_fields 生成给模型看的文本时，
        # 数组只会变成「N 项」、对象直接丢掉，声明 flows 数组等于让模型看不到流程 id。
        # 这里自己拼好 summary，模型读完就能直接选 flow_id 调 describe_flow / run_flow。
        llm_result_fields=["summary"],
    )
    async def list_flows(self, offset: int = 0, limit: int = DEFAULT_PAGE, **_):
        offset = self._as_int(offset, 0)
        limit = self._as_int(limit, DEFAULT_PAGE)
        try:
            book = self._book()
        except BridgeError as exc:
            return _error_result(exc)
        # 去重后并发查询各插件是否安装，避免流程多、冷启动时一个个串行 exists。
        all_pids = sorted({pid for flow in book.flows.values() for pid in flow.plugins})
        present = await asyncio.gather(*(self._plugin_present(pid) for pid in all_pids))
        present_map = dict(zip(all_pids, present))
        flows = []
        for flow in book.flows.values():
            payload = flow.to_public()
            payload["plugins_present"] = {pid: present_map[pid] for pid in flow.plugins}
            flows.append(payload)
        path, is_user = self._flows_path()
        user_path = self._user_flows_path()
        # 没有可用流程表时，flows_file 指向用户该建文件的位置，
        # 而不是插件包目录——那个目录用户不该写。
        flows_file = str(path if book.exists else user_path)
        present = {str(item["id"]): item["plugins_present"] for item in flows}
        return Ok(
            {
                "count": len(flows),
                "exists": book.exists,
                "source": book.source,
                "user_file": is_user,
                "flows_file": flows_file,
                "warnings": list(book.warnings),
                "flows": flows,
                "summary": flows_summary(
                    exists=book.exists,
                    source=book.source,
                    flows_file=flows_file,
                    is_user=is_user,
                    flows=flows,
                    present=present,
                    warnings=list(book.warnings),
                    offset=offset,
                    limit=limit,
                ),
            }
        )

    @plugin_entry(
        id="describe_flow",
        name=tr("entries.describeFlow.name", default="查看流程"),
        description=tr(
            "entries.describeFlow.description",
            default="展开一条流程的每一步：调哪个 entry、参数模板、超时、失败策略。执行前先看这个。",
        ),
        input_schema={
            "type": "object",
            "properties": {
                "flow_id": {"type": "string", "description": _FLOW_ID_DOC},
                "step": {"type": "string", "description": "只看某一步：填步骤 id；不填则按 offset/limit 分页"},
                "offset": {"type": "integer", "minimum": 0, "description": "从第几步开始列；默认 0，摘要里会给出下一页的值"},
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 20,
                    "description": f"这一页最多列几步，默认 {DEFAULT_PAGE}；实际还会按结果长度收敛",
                },
                "param_offset": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "配合 step 用：从这一步参数 JSON 的第几个字符开始读，默认 0；摘要里会给出下一段的值",
                },
            },
            "required": ["flow_id"],
        },
        # 同上：steps 是数组，声明它只会让模型看到「N 项」，看不到每步调谁。
        llm_result_fields=["summary"],
    )
    async def describe_flow(
        self,
        flow_id: str = "",
        step: str = "",
        offset: int = 0,
        limit: int = DEFAULT_PAGE,
        param_offset: int = 0,
        **_,
    ):
        offset = self._as_int(offset, 0)
        limit = self._as_int(limit, DEFAULT_PAGE)
        param_offset = self._as_int(param_offset, 0)
        try:
            flow, book = self._flow(flow_id)
            payload = flow.to_public()
            payload["source"] = book.source
            payload["plugins_present"] = {pid: await self._plugin_present(pid) for pid in flow.plugins}
            # 摘要会被宿主截到 200 token，所以按页给，并告诉模型下一页怎么取。
            payload["summary"] = flow_summary(
                payload, offset=offset, limit=limit, step=step, param_offset=param_offset
            )
        except BridgeError as exc:
            return _error_result(exc)
        return Ok(payload)

    # ------------------------------------------------------------------ 执行
    @plugin_entry(
        id="run_flow",
        name=tr("entries.runFlow.name", default="执行流程"),
        description=tr(
            "entries.runFlow.description",
            default="严格按 flows.toml 的顺序执行一条写定的流程；每一步调哪家插件的哪个入口都来自流程表，不做自动路由。",
        ),
        input_schema={
            "type": "object",
            "properties": {
                "flow_id": {"type": "string", "description": _FLOW_ID_DOC},
                "args": {"type": "object", "description": _ARGS_DOC},
                "include_outputs": {
                    "type": "boolean",
                    "description": "返回里是否带上每一步的完整输出；默认只给摘要，避免把大对象灌进对话",
                },
            },
            "required": ["flow_id"],
        },
        # 一条流程可能连续调好几个插件，按宿主默认的 10s 会把整条流程截断；
        # 单步仍然受 step.timeout 限制（上限 60s），这里只给出整轮的预算。
        timeout=TOTAL_TIMEOUT,
        # include_outputs=true 时输出本身在 steps[].out 里，数组声明同样传不过去；
        # 摘要里带上每步状态、失败原因和输出预览，模型才能回答「结果是什么」。
        llm_result_fields=["summary"],
    )
    async def run_flow(
        self,
        flow_id: str = "",
        args: dict[str, Any] | None = None,
        include_outputs: bool = False,
        **_,
    ):
        try:
            flow, _book = self._flow(flow_id)
        except BridgeError as exc:
            return _error_result(exc)

        # 报告按角色落桶：角色名只从宿主入口上下文取，不读模型入参；
        # 上下文缺角色名时拒绝执行，不回填 unknown 桶让两个角色互相串记录。
        lanlan = self._raw_host_lanlan()
        if lanlan is None:
            return _error_result(
                ContextMissing(
                    "当前上下文缺少角色名，无法执行流程",
                    details={"flow": flow.id},
                )
            )

        # 同一 (角色, 流程) 同时只跑一轮：重复触发直接返回「正在执行」，
        # 不排队、不等待，避免带写操作的步骤并发跑两遍造成重复副作用。
        key = (self._lanlan_key(lanlan), flow.id)
        if key in self._in_flight:
            return _error_result(
                FlowInFlight(
                    f"流程 {flow.id!r} 正在执行，请勿重复触发",
                    details={"flow": flow.id},
                )
            )
        self._in_flight.add(key)
        try:
            runner = FlowRunner(self._call_entry, log=self._log)
            try:
                # 内部一律按「带输出」跑：报告要留给 get_run_report 读回，
                # 不传输出的那一份只在返回前裁掉，不然重跑一次才能看到结果。
                report = await runner.run(flow, args, include_outputs=True)
            except asyncio.CancelledError:
                # 被取消时先把已跑部分存进当前角色桶再重抛，避免取消即丢、连 run_id 都没有。
                partial = runner.partial
                if partial is not None:
                    run_id = uuid.uuid4().hex[:12]
                    partial["run_id"] = run_id
                    self._remember_report(run_id, partial, lanlan)
                raise
            except BridgeError as exc:
                return _error_result(exc)

            run_id = uuid.uuid4().hex[:12]
            report["run_id"] = run_id
            self._remember_report(run_id, report, lanlan)
        finally:
            self._in_flight.discard(key)

        # 返回给调用方的永远是有界视图：三步骤各 2MiB 的完整报告塞不进宿主的
        # 4.7MB 控制通道，超了整份回复会被换成 RESULT_TOO_LARGE，等于什么都读不到。
        # 完整报告留在插件缓存里，按 step / output_offset 分段取。
        visible = bounded_report(report, include_outputs=include_outputs)
        # 摘要必须按「交给调用方的那份」生成，否则 include_outputs=false 时摘要里又把 out 写出来了。
        visible["summary"] = run_summary(visible, run_id=run_id, hidden_outputs=not include_outputs)
        if report.get("ok"):
            return Ok(visible)
        error = report.get("error") or {}
        # 失败原因要带到 code 上：整轮 deadline 耗尽 / 被取消时未必有步骤级 error，
        # 不能一律压成通用 STEP_FAILED，否则模型看不到「为什么没跑完」。
        if report.get("cancelled"):
            code = "RUN_CANCELLED"
            reason = "流程被取消：已跑完的部分已存入报告"
        elif report.get("deadline_exceeded"):
            code = "DEADLINE_EXCEEDED"
            reason = "流程未跑完：达到整轮 deadline，剩余步骤跳过"
        else:
            code = str(error.get("code") or "STEP_FAILED")
            reason = error.get("message") or f"流程 {flow.id!r} 失败"
        # 失败时宿主只格式化 error.message，看不到 details 里的报告；而宿主会从头截断过长的消息，
        # 所以 run_id 放在最前面，保证被截之后仍在。
        return Err(
            SdkError(
                f"[run_id={run_id}] {reason}（用 get_run_report 读回这次报告）",
                code=code,
                details=visible,
            )
        )

    def _raw_host_lanlan(self) -> str | None:
        """取宿主入口上下文注入的角色名；上下文未知返回 ``None``（不回填占位）。

        角色名由宿主在入口执行 scope 内注入（``current_lanlan``），不读模型入参，
        避免两个角色都自填 "user" 而串记录。
        """
        host_ctx = getattr(self, "_host_ctx", None) or self.ctx
        raw = getattr(host_ctx, "current_lanlan", None)
        if isinstance(raw, str):
            raw = raw.strip()
            if raw:
                return raw
        return None

    @staticmethod
    def _lanlan_key(name: str) -> str:
        return name.strip().lower()

    def _bucket(self, lanlan: str) -> dict[str, dict[str, Any]]:
        return self._reports.setdefault(self._lanlan_key(lanlan), {})

    def _remember_report(self, run_id: str, report: dict[str, Any], lanlan: str) -> None:
        reports = self._bucket(lanlan)
        reports[run_id] = report
        while len(reports) > MAX_KEPT_REPORTS:
            reports.pop(next(iter(reports)))

    @staticmethod
    def _as_int(value: Any, default: int) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    # ------------------------------------------------------------------ 读回
    @plugin_entry(
        id="get_run_report",
        name=tr("entries.getRunReport.name", default="读回运行报告"),
        description=tr(
            "entries.getRunReport.description",
            default="用 run_flow 返回的 run_id 读回那次运行的报告，不用重新跑流程；可按页看，也可指定某一步看完整输出。",
        ),
        input_schema={
            "type": "object",
            "properties": {
                "run_id": {"type": "string", "description": _RUN_ID_DOC},
                "step": {"type": "string", "description": "只看某一步：填步骤 id"},
                "offset": {"type": "integer", "minimum": 0, "description": "从第几步开始看；默认 0，摘要里会给出下一页的值"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20, "description": "这一页最多几步，默认 3"},
                "output_offset": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "配合 step 用：从这一步输出的第几个字符开始读，默认 0；摘要里会给出下一段的值",
                },
                "include_outputs": {
                    "type": "boolean",
                    "description": "是否带上每步输出；默认带（这是读回报告的主要用途）",
                },
            },
            "required": ["run_id"],
        },
        llm_result_fields=["summary"],
    )
    async def get_run_report(
        self,
        run_id: str = "",
        step: str = "",
        offset: int = 0,
        limit: int = 3,
        output_offset: int = 0,
        include_outputs: bool = True,
        **_,
    ):
        offset = self._as_int(offset, 0)
        limit = self._as_int(limit, 3)
        output_offset = self._as_int(output_offset, 0)
        wanted = (run_id or "").strip()
        # 只在当前角色的桶里找；缺角色名时与 run_flow 一致拒绝执行，
        # 绝不落 unknown 桶、也不回显其他角色的 run_id。
        lanlan = self._raw_host_lanlan()
        if lanlan is None:
            return _error_result(
                ContextMissing("当前上下文缺少角色名，无法读取运行报告", details={})
            )
        reports = self._bucket(lanlan)
        report = reports.get(wanted)
        if report is None:
            return Err(
                SdkError(
                    f"没有 {wanted!r} 这次运行的报告；只保留最近 {MAX_KEPT_REPORTS} 次"
                    + ("（插件重启后清空）" if not reports else ""),
                    code="REPORT_NOT_FOUND",
                    details={"run_id": wanted, "kept": list(reports)},
                )
            )
        # 同上：不把缓存里的完整报告原样吐回去，只给这一页的记录 + 有界片段。
        visible = bounded_report(
            report,
            include_outputs=include_outputs,
            step=step,
            output_offset=output_offset,
            offset=offset,
            limit=limit,
        )
        try:
            visible["summary"] = report_summary(
                visible,
                run_id=wanted,
                offset=offset,
                limit=limit,
                step=step,
                output_offset=output_offset,
            )
        except BridgeError as exc:
            return _error_result(exc)
        return Ok(visible)

    # ------------------------------------------------------------------ 起草 / 保存
    def _draft_bucket(self, lanlan: str) -> dict[str, dict[str, Any]]:
        return self._drafts.setdefault(self._lanlan_key(lanlan), {})

    @plugin_entry(
        id="draft_flow",
        name=tr("entries.draftFlow.name", default="起草流程"),
        description=tr(
            "entries.draftFlow.description",
            default="把模型描述的流程草稿按流程表规则校验并暂存，给出与现有同名流程的新旧差异；这一步不写盘，确认后再用 save_flow 保存。",
        ),
        input_schema={
            "type": "object",
            "properties": {
                "flow_id": {"type": "string", "description": _FLOW_ID_DOC},
                "name": {"type": "string", "description": "流程展示名；不填用 flow_id"},
                "description": {"type": "string", "description": "流程用途说明"},
                "args": {"type": "object", "description": "流程参数默认值，键要与步骤模板里的 {{args.x}} 对应"},
                "steps": {
                    "type": "array",
                    "description": "步骤数组；每步含 id / entry / params / timeout / on_error / each / as，写法与 flows.toml 一致",
                    "items": {"type": "object"},
                },
            },
            "required": ["flow_id", "steps"],
        },
        llm_result_fields=["summary"],
    )
    async def draft_flow(
        self,
        flow_id: str = "",
        name: str | None = None,
        description: str | None = None,
        args: dict[str, Any] | None = None,
        steps: list[dict[str, Any]] | None = None,
        **_,
    ):
        lanlan = self._raw_host_lanlan()
        if lanlan is None:
            return _error_result(
                ContextMissing("当前上下文缺少角色名，无法起草流程", details={"flow": flow_id})
            )
        flow_id = (flow_id or "").strip()
        if not flow_id:
            return _error_result(FlowNotFound("flow_id 不能为空", details={}))

        raw: dict[str, Any] = {"steps": steps or []}
        if name is not None:
            raw["name"] = name
        if description is not None:
            raw["description"] = description
        if args is not None:
            raw["args"] = args

        try:
            new = parse_flow_dict(flow_id, raw)
            self._assert_no_self_ref(new)
            book = self._book()
        except FlowConfigError as exc:
            return _error_result(DraftInvalid(exc.message, details=dict(exc.details)))
        except BridgeError as exc:
            return _error_result(exc)

        bucket = self._draft_bucket(lanlan)
        if flow_id not in bucket and len(bucket) >= MAX_DRAFTS_PER_ROLE:
            return _error_result(
                DraftInvalid(
                    f"每个角色最多暂存 {MAX_DRAFTS_PER_ROLE} 条草稿；先保存或删除旧草稿",
                    details={"max": MAX_DRAFTS_PER_ROLE},
                )
            )
        draft_bytes = len(json.dumps(raw, ensure_ascii=False).encode("utf-8"))
        if draft_bytes > MAX_DRAFT_BYTES:
            return _error_result(
                DraftInvalid(
                    f"草稿过大：序列化后 {draft_bytes} 字节，上限 {MAX_DRAFT_BYTES} 字节",
                    details={"bytes": draft_bytes, "max": MAX_DRAFT_BYTES},
                )
            )
        old = book.flows.get(flow_id)
        diff = draft.diff_flow(old, new)
        bucket[flow_id] = raw

        return Ok(
            {
                "flow_id": flow_id,
                "is_new": diff["is_new"],
                "diff": diff,
                "warnings": list(new.warnings),
                "summary": self._draft_summary(flow_id, new, diff, list(new.warnings)),
            }
        )

    @plugin_entry(
        id="save_flow",
        name=tr("entries.saveFlow.name", default="保存流程"),
        description=tr(
            "entries.saveFlow.description",
            default="把当前角色暂存的草稿确认落盘到 flows.toml；同名流程需显式确认覆盖，覆盖前自动备份旧版本。",
        ),
        input_schema={
            "type": "object",
            "properties": {
                "flow_id": {"type": "string", "description": _FLOW_ID_DOC},
                "confirm_overwrite": {
                    "type": "boolean",
                    "description": "同名流程已存在时，是否确认覆盖；默认 false，未确认拒绝写盘",
                },
            },
            "required": ["flow_id"],
        },
        llm_result_fields=["summary"],
    )
    async def save_flow(self, flow_id: str = "", confirm_overwrite: bool = False, **_):
        lanlan = self._raw_host_lanlan()
        if lanlan is None:
            return _error_result(
                ContextMissing("当前上下文缺少角色名，无法保存流程", details={"flow": flow_id})
            )
        flow_id = (flow_id or "").strip()
        bucket = self._draft_bucket(lanlan)
        raw = bucket.get(flow_id)
        if raw is None:
            return _error_result(
                DraftNotFound(
                    f"流程 {flow_id!r} 没有暂存草稿；先 draft_flow 起草，确认后再保存",
                    details={"flow": flow_id},
                )
            )

        try:
            book = self._book()
        except BridgeError as exc:
            return _error_result(exc)
        old = book.flows.get(flow_id)
        if old is not None and not confirm_overwrite:
            return _error_result(
                FlowExists(
                    f"流程 {flow_id!r} 已存在；确认覆盖需带 confirm_overwrite=true",
                    details={"flow": flow_id},
                )
            )

        target = self._user_flows_path()
        # 合并基础取当前生效的那份文件（用户文件优先，否则包内自带）；
        # 不能在用户文件不存在时拿空表当基础，否则包内其余流程会被用户文件盖掉。
        eff_path, _ = self._flows_path()
        existing_text = await asyncio.to_thread(self._read_text, eff_path)
        backup: str | None = None
        try:
            # 先序列化成功，再备份、再落盘：序列化失败不该白白留下一份旧备份。
            text = draft.serialize_flow(flow_id, raw, existing_text)
        except BridgeError as exc:
            return _error_result(exc)
        except (OSError, ValueError, TypeError) as exc:
            return _error_result(FlowWriteFailed(f"流程表落盘失败：{exc}", details={"flow": flow_id}))
        try:
            if old is not None:
                backup = await asyncio.to_thread(draft.backup_existing, target, target.parent / "backups")
            await asyncio.to_thread(draft.atomic_write, target, text)
        except BridgeError as exc:
            return _error_result(exc)
        except (OSError, ValueError, TypeError) as exc:
            return _error_result(FlowWriteFailed(f"流程表落盘失败：{exc}", details={"flow": flow_id}))

        bucket.pop(flow_id, None)
        self._cache = None
        backed_up = backup is not None
        return Ok(
            {
                "flow_id": flow_id,
                "saved": True,
                "overwrite": old is not None,
                "backup": backup,
                "path": str(target),
                "summary": (
                    f"流程 {flow_id} 已保存"
                    + ("（覆盖旧版本，已备份）" if old is not None and backed_up else "（新流程）")
                ),
            }
        )

    @plugin_entry(
        id="delete_flow",
        name=tr("entries.deleteFlow.name", default="删除流程"),
        description=tr(
            "entries.deleteFlow.description",
            default="从 flows.toml 删除一条流程；删除前先备份旧版本，需显式确认后才删除。",
        ),
        input_schema={
            "type": "object",
            "properties": {
                "flow_id": {"type": "string", "description": _FLOW_ID_DOC},
                "confirm_delete": {
                    "type": "boolean",
                    "description": "确认删除；默认 false，未确认拒绝删除",
                },
            },
            "required": ["flow_id"],
        },
        llm_result_fields=["summary"],
    )
    async def delete_flow(self, flow_id: str = "", confirm_delete: bool = False, **_):
        lanlan = self._raw_host_lanlan()
        if lanlan is None:
            return _error_result(
                ContextMissing("当前上下文缺少角色名，无法删除流程", details={"flow": flow_id})
            )
        flow_id = (flow_id or "").strip()
        if not flow_id:
            return _error_result(FlowNotFound("flow_id 不能为空", details={}))

        try:
            book = self._book()
        except BridgeError as exc:
            return _error_result(exc)
        old = book.flows.get(flow_id)
        if old is None:
            return _error_result(
                FlowNotFound(
                    f"流程 {flow_id!r} 不存在",
                    details={"flow": flow_id, "available": sorted(book.flows)},
                )
            )
        if not confirm_delete:
            return _error_result(
                DeleteConfirmRequired(
                    f"流程 {flow_id!r} 删除前需确认；带 confirm_delete=true 才会删除",
                    details={"flow": flow_id},
                )
            )

        target = self._user_flows_path()
        eff_path, _ = self._flows_path()
        existing_text = await asyncio.to_thread(self._read_text, eff_path)
        backup: str | None = None
        try:
            # 先序列化成功，再备份、再落盘；序列化失败不留旧备份。
            text = draft.serialize_removal(flow_id, existing_text)
        except BridgeError as exc:
            return _error_result(exc)
        except (OSError, ValueError, TypeError) as exc:
            return _error_result(FlowWriteFailed(f"流程表落盘失败：{exc}", details={"flow": flow_id}))
        try:
            backup = await asyncio.to_thread(draft.backup_existing, target, target.parent / "backups")
            await asyncio.to_thread(draft.atomic_write, target, text)
        except BridgeError as exc:
            return _error_result(exc)
        except (OSError, ValueError, TypeError) as exc:
            return _error_result(FlowWriteFailed(f"流程表落盘失败：{exc}", details={"flow": flow_id}))

        self._draft_bucket(lanlan).pop(flow_id, None)
        self._cache = None
        # 剩余清单用删除前的表快照推算，避免删成功后重读再抛、被误判成删除失败。
        remaining = sorted(f for f in book.flows if f != flow_id)
        return Ok(
            {
                "flow_id": flow_id,
                "deleted": True,
                "backup": backup,
                "remaining": remaining,
                "remaining_count": len(remaining),
                "path": str(target),
                "summary": f"流程 {flow_id} 已删除；剩余 {len(remaining)} 条流程",
            }
        )

    @staticmethod
    def _draft_summary(flow_id: str, new: Flow, diff: dict[str, Any], warnings: list[str]) -> str:
        if diff["is_new"]:
            head = f"新流程 {flow_id}：{len(new.steps)} 步"
        else:
            parts = []
            if diff["steps_added"]:
                parts.append(f"新增 {len(diff['steps_added'])} 步")
            if diff["steps_removed"]:
                parts.append(f"删除 {len(diff['steps_removed'])} 步")
            if diff["steps_changed"]:
                parts.append(f"修改 {len(diff['steps_changed'])} 步")
            head = f"流程 {flow_id} 变更：" + ("、".join(parts) or "无步骤差异")
        lines = [head]
        # 摘要把每步调哪个入口、带什么参数列出来，不只给「新增几步」的计数，
        # 方便对话内核对草稿；超出前 8 步的用 describe_flow 接着看。
        for step in new.steps[:8]:
            entry = step.entries[0] if not step.multi else " / ".join(step.entries)
            params = json.dumps(step.params, ensure_ascii=False)
            if len(params) > 60:
                params = params[:60] + "…"
            lines.append(f"· {step.id} → {entry}({params})")
        if len(new.steps) > 8:
            lines.append(f"… 其余 {len(new.steps) - 8} 步用 describe_flow 查看")
        if warnings:
            lines.append("告警 " + "；".join(warnings))
        return "\n".join(lines)

    # ------------------------------------------------------------------ 宿主调用
    async def _call_entry(self, ref: str, params: dict[str, Any], timeout: float) -> Any:
        result = await self.plugins.call_entry(ref, params, timeout=timeout)
        if isinstance(result, Err):
            detail = result.error
            raise StepFailed(
                f"{ref} 返回错误：{detail}",
                details={"entry": ref, "host_error": _describe_error(detail)},
            )
        return result.value

    async def _plugin_present(self, plugin_id: str) -> bool | None:
        cached = self._present_cache.get(plugin_id)
        if cached is not None and cached[0] > time.monotonic():
            return cached[1]
        try:
            got = await self.plugins.exists(plugin_id)
        except Exception:  # noqa: BLE001 - 查询失败不该让整个列表挂掉
            # 日志只记插件 id，不回显异常正文（可能带他人数据）。失败结果不写缓存。
            self._log("warning", f"plugins.exists({plugin_id}) 查询失败")
            return None
        # exists() 返回的是 Result，不是 bool：直接把 Result 当真值会让每个插件
        # 都显示成「已安装」，所以这里必须解包。
        if isinstance(got, Err):
            self._log("warning", f"plugins.exists({plugin_id}) 查询失败")
            return None
        value = bool(got.value)
        self._present_cache[plugin_id] = (time.monotonic() + PRESENT_CACHE_TTL, value)
        return value

    def _log(self, level: str, message: str) -> None:
        try:
            logger = self.logger
            write = {
                "debug": logger.debug,
                "info": logger.info,
                "warning": logger.warning,
                "error": logger.error,
            }.get(level, logger.info)
            write(message)
        except Exception:  # noqa: BLE001 - 日志失败不该影响主流程
            pass


def _error_result(exc: BridgeError):
    payload = exc.to_dict()
    return Err(SdkError(payload["message"], code=payload["code"], details=payload.get("details")))


def _describe_error(error: Any) -> str:
    return str(error)[:600]