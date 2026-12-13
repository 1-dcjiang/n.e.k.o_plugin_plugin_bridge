"""按流程表顺序执行步骤。

边界（对应维护方在 #3859 的结论）：这里只做「用户写定的固定流程」——
每一步调哪家插件的哪个 entry、参数从哪来，全部写在 flows.toml 里；
执行器不猜下一步、不重试、不订阅别人的完成事件，也不因为某个输出「看起来像」
另一个 entry 的参数就自动转发。

失败语义只有两种：
* ``on_error = "stop"``（默认）：该步失败即整轮失败，剩余步骤标 skipped；
* ``on_error = "continue"``：记下错误继续跑，但这一步的 out 置为 None，
  后续任何对它取值的引用都会报错——不会悄悄用空值凑出一个「成功」。
"""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from . import templating
from .errors import BridgeError, FlowArgsError, StepFailed
from .flows import TOTAL_TIMEOUT, Flow, Step, _jsonish

#: 宿主 call_entry 的签名：ref、params、timeout。
CallEntry = Callable[[str, dict[str, Any], float], Awaitable[Any]]

_PREVIEW_LIMIT = 400
_KEY_LIMIT = 20

#: each 一条流程最多展开多少项：模型传进来的数组不能无限放大调用次数。
MAX_EACH_ITEMS = 200
#: 整轮 deadline 预留的缓冲（秒）：留给报告组装 / 返回，避免压到宿主掐断点。
DEADLINE_GUARD = 5.0
#: 单步输出在内存里最多保留多少字符；超出截断并标注，完整内容不进缓存。
MAX_SINGLE_OUTPUT = 256 * 1024
#: 单次调用参数序列化后的字节上限：超大对象不进宿主编码阶段，直接在入口拒掉。
MAX_ARGS_BYTES = 64 * 1024


class FlowRunner:
    """跑一条 :class:`~bridge.flows.Flow`。"""

    def __init__(
        self,
        call_entry: CallEntry,
        log: Callable[[str, str], None] | None = None,
        *,
        total_timeout: float | None = None,
        deadline_guard: float | None = None,
    ) -> None:
        self._call = call_entry
        self._log = log
        # 整轮预算与组装缓冲留成可注入：测试可压到很小来复现 deadline 耗尽。
        self._total_timeout = total_timeout if total_timeout is not None else TOTAL_TIMEOUT
        self._guard = deadline_guard if deadline_guard is not None else DEADLINE_GUARD
        #: 正常跑完时是完整报告；被取消时是已跑部分组成的报告（带 ``cancelled``）。
        self.partial: dict[str, Any] | None = None

    async def run(
        self,
        flow: Flow,
        args: Any = None,
        *,
        include_outputs: bool = False,
    ) -> dict[str, Any]:
        payload = self._merge_args(flow, args)
        scope: dict[str, Any] = {"args": payload, "steps": {}}

        started_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        started = time.perf_counter()
        # 整轮 deadline：从总超时里扣掉组装/返回的缓冲，每一步只能分到剩余预算。
        deadline = started + max(0.0, self._total_timeout - self._guard)
        records: list[dict[str, Any]] = []
        fatal: dict[str, Any] | None = None
        deadline_exceeded = False

        try:
            for step in flow.steps:
                if fatal is not None:
                    records.append({"id": step.id, "entry": _entry_field(step), "status": "skipped"})
                    continue
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    records.append(
                        {
                            "id": step.id,
                            "entry": _entry_field(step),
                            "status": "skipped",
                            "skipped_reason": "deadline",
                        }
                    )
                    deadline_exceeded = True
                    continue
                try:
                    record = await self._run_step(step, scope, deadline)
                except asyncio.CancelledError:
                    # 取消发生在某一步：先把这一步记为 cancelled，部分报告里留痕再重抛。
                    records.append({"id": step.id, "entry": _entry_field(step), "status": "cancelled"})
                    raise
                records.append(record)
                if record.get("deadline_exhausted"):
                    deadline_exceeded = True
                if record["status"] == "error" and step.on_error == "stop":
                    fatal = record.get("error")
            report = self._build_report(
                flow, started_at, started, records, fatal, include_outputs, payload,
                deadline_exceeded=deadline_exceeded,
            )
            self.partial = report
            self._info(f"flow {flow.id} {'ok' if fatal is None else 'failed'} in {report['duration_ms']}ms")
            return report
        except asyncio.CancelledError:
            # 被宿主/上层取消时，先把已跑步骤落成一份部分报告再重抛：
            # 入口层能据此把结果存进缓存，不至于取消即丢、连 run_id 都没有。
            self.partial = self._build_report(
                flow, started_at, started, records, fatal, include_outputs, payload,
                cancelled=True, deadline_exceeded=deadline_exceeded,
            )
            raise

    @staticmethod
    def _build_report(
        flow: Flow,
        started_at: str,
        started: float,
        records: list[dict[str, Any]],
        fatal: dict[str, Any] | None,
        include_outputs: bool,
        payload: dict[str, Any],
        *,
        cancelled: bool = False,
        deadline_exceeded: bool = False,
    ) -> dict[str, Any]:
        report: dict[str, Any] = {
            "flow": flow.id,
            # 被 deadline 砍掉的步骤不能算成功：ok 只代表跑完且没有失败/取消/超时。
            "ok": fatal is None and not cancelled and not deadline_exceeded,
            "started_at": started_at,
            "duration_ms": int((time.perf_counter() - started) * 1000),
            "args": payload,
            # 失败步骤单独列一遍：on_error=continue 时整体 ok 仍为 true，
            # 只靠 ok 会让调用方以为整轮都成功了。
            "failed_steps": [record["id"] for record in records if record["status"] == "error"],
            "steps": [_public_record(record, include_outputs) for record in records],
        }
        if cancelled:
            report["cancelled"] = True
        if deadline_exceeded:
            report["deadline_exceeded"] = True
        if fatal is not None:
            report["error"] = fatal
        return report

    # ------------------------------------------------------------------ 内部
    def _merge_args(self, flow: Flow, args: Any) -> dict[str, Any]:
        payload = dict(flow.defaults)
        if args is None:
            # 只有 None 才表示「没传」；[] 之类的错误类型不能悄悄当默认值跑。
            supplied: dict[str, Any] = {}
        elif isinstance(args, dict):
            supplied = args
        else:
            raise FlowArgsError(
                f"流程 {flow.id!r} 的 args 必须是对象（键值表），拿到 {type(args).__name__}",
                details={"flow": flow.id, "accepted": sorted(flow.defaults)},
            )
        unknown = sorted(set(supplied) - set(flow.defaults))
        if unknown:
            raise FlowArgsError(
                f"流程 {flow.id!r} 没声明参数 {unknown}；" f"可用的只有 {sorted(flow.defaults)}，新参数要写进 [flows.{flow.id}.args]",
                details={"flow": flow.id, "unknown": unknown, "accepted": sorted(flow.defaults)},
            )
        for name, value in supplied.items():
            self._check_arg_type(flow, name, payload[name], value)
        payload.update(supplied)
        # 调用侧参数同样走 JSON 化校验：超范围整数、null、非 JSON 值在这里拒，
        # 不等到宿主 ormsgpack 编码才炸成笼统的 STEP_FAILED。
        payload = _jsonish(payload, f"flows.{flow.id}.args")
        args_bytes = len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        if args_bytes > MAX_ARGS_BYTES:
            raise FlowArgsError(
                f"流程 {flow.id!r} 参数过大：序列化后 {args_bytes} 字节，"
                f"上限 {MAX_ARGS_BYTES} 字节",
                details={"flow": flow.id, "bytes": args_bytes, "max": MAX_ARGS_BYTES},
            )
        return payload

    @staticmethod
    def _check_arg_type(flow: Flow, name: str, default: Any, value: Any) -> None:
        """按默认值的类型校验传入参数；默认值为 None 时不限制类型。"""
        if default is None:
            return
        expected = _arg_type_name(default)
        if isinstance(default, bool):
            ok = isinstance(value, bool)
        elif isinstance(default, int):
            ok = isinstance(value, int) and not isinstance(value, bool)
        elif isinstance(default, float):
            ok = isinstance(value, (int, float)) and not isinstance(value, bool)
        elif isinstance(default, str):
            ok = isinstance(value, str)
        elif isinstance(default, list):
            ok = isinstance(value, list)
        elif isinstance(default, dict):
            ok = isinstance(value, dict)
        else:
            ok = True
        if not ok:
            raise FlowArgsError(
                f"流程 {flow.id!r} 参数 {name!r} 期望 {expected}，" f"拿到 {type(value).__name__}",
                details={"flow": flow.id, "arg": name, "expected": expected, "got": type(value).__name__},
            )

    async def _run_step(self, step: Step, scope: dict[str, Any], deadline: float) -> dict[str, Any]:
        started = time.perf_counter()
        record: dict[str, Any] = {
            "id": step.id,
            "entry": _entry_field(step),
            "status": "ok",
            "timeout": step.timeout,
            # attempts = 实际发出过几次调用；completed = 其中有几次成功。
            # 中途失败时不能按「本该调用几次」报，否则报告会替失败的那次作证。
            "attempts": 0,
            "completed": 0,
        }
        # 步骤内部是否耗尽整轮预算：耗尽时剩余项/目标不再调用，由 run 层标记 deadline。
        deadline_exhausted = False
        try:
            if step.each is not None:
                items = self._each_items(step, scope)
                record["items"] = len(items)
                values: list[Any] = []
                failures: list[dict[str, Any]] = []
                render_failed = 0
                for index, item in enumerate(items):
                    # 每次调用前重算剩余预算：不能拿步骤开头那一次的旧值一直夹超时，
                    # 否则 each 几十项能把整轮 deadline 吃穿，最后由宿主硬掐断。
                    remaining = deadline - time.perf_counter()
                    if remaining <= 0:
                        deadline_exhausted = True
                        break
                    local = dict(scope)
                    local[step.alias] = item
                    try:
                        # 渲染单独 try：某一项缺字段（{{item.title}}）只让这一项失败，
                        # 不计入实际发出的调用次数，也不算「未调用」。
                        params = templating.render(step.params, local)
                    except BridgeError as exc:
                        render_failed += 1
                        failures.append(
                            {"index": index, "entry": step.entries[0], "stage": "render", "error": exc.to_dict()}
                        )
                        values.append(None)
                        continue
                    try:
                        record["attempts"] += 1
                        values.append(await self._call_ref(step, step.entries[0], params, remaining))
                        record["completed"] += 1
                    except BridgeError as exc:
                        # 一条失败不影响其余条目：一条条都试过，再把整步判失败，
                        # 这样「按条数各调一次」在失败时也成立。
                        failures.append(
                            {"index": index, "entry": step.entries[0], "stage": "call", "error": exc.to_dict()}
                        )
                        values.append(None)
                # 预算耗尽的标记要写进记录：哪怕已有失败项、随后抛 StepFailed，
                # 也不能把「剩余项没调用」这件事丢掉，否则整轮 ok 可能仍被当成成功。
                if deadline_exhausted:
                    record["deadline_exhausted"] = True
                if failures:
                    # not_invoked 只统计真正没发出调用的项（预算耗尽跳过）；
                    # 渲染失败的项单列，不混进「未调用」。
                    not_invoked = len(items) - record["attempts"] - render_failed
                    raise StepFailed(
                        f"步骤 {step.id!r} 有 {len(failures)}/{len(items)} 条失败"
                        + ("，其余项因整轮预算耗尽未调用" if deadline_exhausted else ""),
                        details={
                            "step": step.id,
                            "failed_items": failures,
                            "render_failed": render_failed,
                            "not_invoked": not_invoked,
                        },
                    )
                out: Any = values
            else:
                params = templating.render(step.params, scope)
                if not step.multi and len(step.entries) == 1:
                    # 字符串单目标保持原来的错误语义：宿主/上游的报错原样上抛，不再包一层
                    remaining = deadline - time.perf_counter()
                    if remaining <= 0:
                        # 预算已耗尽：不能再发 timeout=0 的调用（SDK 会判 InvalidArgument），
                        # 这一步按未执行记，整轮由 run 层标 deadline_exceeded。
                        deadline_exhausted = True
                        record["deadline_exhausted"] = True
                        out = None
                    else:
                        record["attempts"] += 1
                        out = await self._call_ref(step, step.entries[0], params, remaining)
                        record["completed"] += 1
                else:
                    # 数组形态（哪怕只有一个元素）一律返回结果数组，与 docs/flows.md 的约定一致
                    values = []
                    failures = []
                    for ref in step.entries:
                        remaining = deadline - time.perf_counter()
                        if remaining <= 0:
                            deadline_exhausted = True
                            break
                        record["attempts"] += 1
                        try:
                            values.append(await self._call_ref(step, ref, params, remaining))
                            record["completed"] += 1
                        except BridgeError as exc:
                            # 固定多目标：每个目标都调一次，失败的记下来，
                            # 不因为前一个失败就不调后面那个。
                            failures.append({"entry": ref, "error": exc.to_dict()})
                            values.append(None)
                    if deadline_exhausted:
                        record["deadline_exhausted"] = True
                    if failures:
                        raise StepFailed(
                            f"步骤 {step.id!r} 的 {len(failures)}/{len(step.entries)} 个目标失败"
                            + ("，其余目标因整轮预算耗尽未调用" if deadline_exhausted else ""),
                            details={
                                "step": step.id,
                                "failed_targets": failures,
                                "not_invoked": len(step.entries) - record["attempts"],
                            },
                        )
                    out = values
            if deadline_exhausted and record["completed"] == 0:
                # 整轮预算耗尽、这一步没有真正调用：输出不可用，下游引用按失败处理，
                # 不能把 None 当成成功结果交给下一个插件。
                scope["steps"][step.id] = {"out": None, "ok": False}
                record["out"] = None
            else:
                truncated = _truncate_output(out)
                # scope 给下游模板的是完整值：截断只作用于存进报告缓存的那份，
                # 不能把带「…[已截断]」的半截文本或假对象当真数据交给下一个插件。
                scope["steps"][step.id] = {"out": out, "ok": True}
                record["out"] = truncated
            if deadline_exhausted:
                record["deadline_exhausted"] = True
        except BridgeError as exc:
            scope["steps"][step.id] = {"out": None, "ok": False, "error": exc.to_dict()}
            record["status"] = "error"
            record["error"] = exc.to_dict()
        except Exception as exc:  # noqa: BLE001 - 未预期异常也要变成可读的步骤失败
            wrapped = StepFailed(
                f"步骤 {step.id!r} 抛出未预期异常：{type(exc).__name__}: {exc}",
                details={"step": step.id},
            )
            scope["steps"][step.id] = {"out": None, "ok": False, "error": wrapped.to_dict()}
            record["status"] = "error"
            record["error"] = wrapped.to_dict()
        record["duration_ms"] = int((time.perf_counter() - started) * 1000)
        if record["status"] == "error":
            # 日志只留步骤 id 与错误码，不回显上游错误正文（可能带他人数据）。
            code = record["error"].get("code") if isinstance(record["error"], dict) else None
            self._info(f"flow step {step.id} failed: code={code}")
        return record

    def _each_items(self, step: Step, scope: dict[str, Any]) -> list[Any]:
        expr = templating.full_expression(step.each or "")
        if expr is None:  # 配置期已校验，这里只兜底
            raise StepFailed("each 不是整值模板", details={"step": step.id})
        items = templating.resolve(scope, expr)
        if not isinstance(items, list):
            raise StepFailed(
                f"步骤 {step.id!r} 的 each 取到的不是数组",
                details={"step": step.id, "expr": expr, "type": type(items).__name__},
            )
        if len(items) > MAX_EACH_ITEMS:
            raise StepFailed(
                f"步骤 {step.id!r} 的 each 有 {len(items)} 项，超过上限 {MAX_EACH_ITEMS}",
                details={"step": step.id, "count": len(items), "limit": MAX_EACH_ITEMS},
            )
        return items

    async def _call_ref(self, step: Step, ref: str, params: dict[str, Any], remaining: float) -> Any:
        # 单步超时夹在整轮剩余预算里，不能让某一步吃掉整轮 deadline。
        timeout = min(step.timeout, max(0.0, remaining))
        try:
            return await self._call(ref, params, timeout)
        except BridgeError:
            raise
        except Exception as exc:  # noqa: BLE001 - 宿主抛什么都要落到 STEP_FAILED
            raise StepFailed(
                f"调用 {ref} 失败：{type(exc).__name__}: {exc}",
                details={"step": step.id, "entry": ref, "timeout": timeout},
            ) from exc

    def _info(self, message: str) -> None:
        if self._log is not None:
            self._log("info", message)


def _entry_field(step: Step) -> Any:
    # 和 Step.to_public 保持一致：写的是数组就回显数组
    return list(step.entries) if step.multi else step.entries[0]


def _public_record(record: dict[str, Any], include_outputs: bool) -> dict[str, Any]:
    public = dict(record)
    out = public.pop("out", None)
    if include_outputs and "status" in public and public["status"] == "ok":
        public["out"] = out
    elif out is not None:
        public["preview"] = preview(out)
    return public


def preview(value: Any) -> dict[str, Any]:
    """给面板/聊天用的输出摘要：不把整个大对象塞进返回里。"""
    if isinstance(value, dict):
        return {
            "type": "object",
            "keys": sorted(str(key) for key in value)[:_KEY_LIMIT],
            "size": len(value),
        }
    if isinstance(value, (list, tuple)):
        return {
            "type": "array",
            "size": len(value),
            "first": preview(value[0]) if value else None,
        }
    text = value if isinstance(value, str) else _dump(value)
    return {
        "type": _type_name(value),
        "preview": text[:_PREVIEW_LIMIT],
        "truncated": len(text) > _PREVIEW_LIMIT,
    }


def _dump(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    except (TypeError, ValueError):
        return repr(value)


def _type_name(value: Any) -> str:
    if value is None:
        return "null"
    return type(value).__name__


def _arg_type_name(default: Any) -> str:
    if isinstance(default, bool):
        return "bool"
    if isinstance(default, int):
        return "int"
    if isinstance(default, float):
        return "float"
    if isinstance(default, str):
        return "str"
    if isinstance(default, list):
        return "list"
    if isinstance(default, dict):
        return "object"
    return type(default).__name__


def _truncate_output(value: Any) -> Any:
    """单步输出超 ``MAX_SINGLE_OUTPUT`` 字符时截断并标注，完整内容不进缓存。"""
    if isinstance(value, str):
        if len(value) <= MAX_SINGLE_OUTPUT:
            return value
        return value[:MAX_SINGLE_OUTPUT] + f"…[单步输出已截断，共 {len(value)} 字符]"
    text = _dump(value)
    if len(text) <= MAX_SINGLE_OUTPUT:
        return value
    return {"_truncated": True, "chars": len(text), "preview": text[:MAX_SINGLE_OUTPUT]}


#: 返回给宿主的数据里，单步文本输出最多带多少字符——完整内容留在缓存里，
#: 靠 ``output_offset`` 分段取。宿主的控制通道只有约 4.7MB，整份报告交出去会
#: 被换成 RESULT_TOO_LARGE，连分页提示都收不到。
OUT_TEXT_LIMIT = 360

_RECORD_FIELDS = (
    "id",
    "entry",
    "status",
    "duration_ms",
    "items",
    "attempts",
    "completed",
    "preview",
    "skipped_reason",
    "deadline_exhausted",
)

#: 一条错误记录在视图里最多留多少字符的 message。
ERROR_TEXT_LIMIT = 200

#: 批量失败（each / 多目标）最多带几条样例，其余只给计数。
ERROR_SAMPLES = 2

_DIGEST_SCALARS = ("code", "step", "entry", "timeout", "index")


def _clip_text(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit] + "…"


def _digest_item(entry: Any, limit: int) -> Any:
    """把批量失败里的一条诊断压成小对象（键 / 计数 / 截断后的正文）。"""
    if isinstance(entry, dict):
        small: dict[str, Any] = {}
        for key in _DIGEST_SCALARS:
            value = entry.get(key)
            if isinstance(value, (int, float, bool)):
                small[key] = value
        error = entry.get("error") if isinstance(entry.get("error"), dict) else entry
        if isinstance(error, dict):
            if error.get("code"):
                small["code"] = str(error.get("code"))
            if error.get("message"):
                small["message"] = _clip_text(str(error.get("message")), limit)
        return small
    return _clip_text(_dump(entry), limit)


def error_digest(error: Any, *, limit: int = ERROR_TEXT_LIMIT, samples: int = ERROR_SAMPLES) -> dict[str, Any]:
    """错误的「有界视图」：留 code、截断后的 message、失败条数与少量样例。

    ``details`` 里可能塞着整张参数表（each 700 项 × 每项一份诊断），原样返回会把
    控制通道撑爆；完整诊断留在插件缓存里，需要时按 ``step`` 再取。
    """
    if not isinstance(error, dict):
        return {"message": _clip_text(str(error), limit)}

    digest: dict[str, Any] = {}
    for key in _DIGEST_SCALARS:
        value = error.get(key)
        if isinstance(value, (int, float, bool)):
            digest[key] = value
        elif isinstance(value, str):
            digest[key] = _clip_text(value, limit)
    if error.get("message"):
        digest["message"] = _clip_text(str(error.get("message")), limit)

    details = error.get("details")
    if isinstance(details, dict):
        for key, value in details.items():
            if isinstance(value, (list, tuple)):
                digest[f"{key}_count"] = len(value)
                digest[key] = [_digest_item(entry, limit) for entry in list(value)[:samples]]
            elif isinstance(value, (int, float, bool)):
                digest[key] = value
            elif isinstance(value, str):
                digest[key] = _clip_text(value, limit)
            # 嵌套大对象（例如整个 args / 大数组）不放视图，缓存里才有
    return digest


def bounded_report(
    report: dict[str, Any],
    *,
    include_outputs: bool = True,
    step: str = "",
    output_offset: int = 0,
    offset: int = 0,
    limit: int = 0,
) -> dict[str, Any]:
    """返回给宿主的那份报告：只带元数据 + 本页记录 + 有界的输出片段。

    - ``step`` 非空：只给这一步（按 id 在整份报告里找，不受分页影响）；
    - 否则按 ``offset`` / ``limit`` 只返回本页步骤，并带 ``total_steps`` /
      ``next_offset``，让调用方知道还有没有下一页；
    - ``output_offset`` 是字符位置，``out_start`` 记下窗口起点，摘要据此算出
      真正展示到哪，避免续读时重复或漏读。

    完整报告（含完整输出与完整错误诊断）始终留在插件缓存里。
    """
    wanted = (step or "").strip()
    try:
        start = max(0, int(output_offset or 0))
    except (TypeError, ValueError):
        start = 0

    all_steps = report.get("steps") or []
    total_steps = len(all_steps)
    if wanted:
        page = [(index, record) for index, record in enumerate(all_steps) if str(record.get("id")) == wanted]
        page_start = page[0][0] if page else 0
        next_offset: int | None = None
    else:
        try:
            page_start = max(0, min(int(offset or 0), total_steps))
        except (TypeError, ValueError):
            page_start = 0
        try:
            page_size = max(1, int(limit)) if int(limit or 0) > 0 else total_steps
        except (TypeError, ValueError):
            page_size = total_steps
        page = list(enumerate(all_steps))[page_start : page_start + page_size]
        next_offset = page_start + len(page) if page_start + len(page) < total_steps else None

    steps: list[dict[str, Any]] = []
    for index, record in page:
        item = {key: record[key] for key in _RECORD_FIELDS if key in record}
        if "error" in record:
            item["error"] = error_digest(record["error"])
        has_out = "out" in record
        if include_outputs and has_out:
            if not wanted or str(record.get("id")) == wanted:
                text = record["out"] if isinstance(record["out"], str) else _dump(record["out"])
                item["out_chars"] = len(text)
                item["out_start"] = start
                item["out_text"] = text[start : start + OUT_TEXT_LIMIT]
                if start + OUT_TEXT_LIMIT < len(text):
                    item["out_next"] = start + OUT_TEXT_LIMIT
        elif has_out:
            item.setdefault("preview", preview(record["out"]))
        steps.append(item)

    view = {
        key: report[key]
        for key in (
            "flow",
            "ok",
            "run_id",
            "duration_ms",
            "failed_steps",
            "deadline_exceeded",
            "cancelled",
        )
        if key in report
    }
    if report.get("error"):
        view["error"] = error_digest(report["error"])
    view["steps"] = steps
    view["steps_total"] = total_steps
    view["offset"] = page_start
    view["next_offset"] = next_offset
    return view
