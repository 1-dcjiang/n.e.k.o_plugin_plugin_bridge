"""执行器语义测试：顺序、参数绑定、stop/continue、一对多、有界视图。

运行前提：本体仓库环境内 `plugin.sdk.plugin` 可导入；插件目录挂载到
`plugin/plugins/plugin_bridge/` 后随仓库 pytest 一起执行。
"""

from __future__ import annotations

from typing import Any

import pytest
from plugin.plugins.plugin_bridge.bridge import flows, runner
from plugin.plugins.plugin_bridge.bridge.errors import FlowArgsError, FlowConfigError, StepFailed


class FakeCall:
    """按 ref 返回预设值；记录每次调用的 ref / params / timeout。"""

    def __init__(self, answers: dict[str, object]) -> None:
        self.answers = answers
        self.calls: list[tuple[str, dict[str, object], float]] = []

    async def __call__(self, ref: str, params: dict[str, object], timeout: float) -> object:
        self.calls.append((ref, dict(params), timeout))
        value = self.answers.get(ref, {"echo": params})
        if isinstance(value, Exception):
            raise value
        return value


def _flow(text: str) -> flows.Flow:
    book = flows.load_flows(text, source="flows.toml")
    return next(iter(book.flows.values()))


def _runner(answers: dict[str, object]) -> runner.FlowRunner:
    return runner.FlowRunner(FakeCall(answers), log=None)


def test_steps_run_in_order_with_bound_params() -> None:
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
limit = 20
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
params = { limit = "{{args.limit}}" }
[[flows.demo.steps]]
id = "digest"
entry = "llm:sum"
params = { text = "{{steps.fetch.out.text}}" }
"""
    )
    fake = FakeCall({"src:list": {"text": "hello"}, "llm:sum": {"summary": "hi"}})
    import asyncio

    report = asyncio.run(runner.FlowRunner(fake).run(flow, {"limit": 20}, include_outputs=True))
    assert report["ok"] is True
    assert [c[0] for c in fake.calls] == ["src:list", "llm:sum"]
    assert fake.calls[0][1] == {"limit": 20}
    assert fake.calls[1][1] == {"text": "hello"}


def test_stop_failure_skips_remaining_steps() -> None:
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
[[flows.demo.steps]]
id = "notify"
entry = "a:push"
"""
    )
    fake = FakeCall({"src:list": StepFailed("boom", details={"entry": "src:list"})})
    import asyncio

    report = asyncio.run(runner.FlowRunner(fake).run(flow, None, include_outputs=True))
    assert report["ok"] is False
    statuses = [s["status"] for s in report["steps"]]
    assert statuses == ["error", "skipped"]
    assert report["failed_steps"] == ["fetch"]


def test_continue_failure_leaves_out_none_and_ok_still_true() -> None:
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
on_error = "continue"
[[flows.demo.steps]]
id = "notify"
entry = "a:push"
"""
    )
    fake = FakeCall({"src:list": StepFailed("boom", details={})})
    import asyncio

    report = asyncio.run(runner.FlowRunner(fake).run(flow, None, include_outputs=True))
    assert report["ok"] is True
    fetch = report["steps"][0]
    assert fetch["status"] == "error"
    assert "out" not in fetch


def test_array_entry_returns_result_array() -> None:
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "broadcast"
entry = ["a:push", "b:save"]
params = { text = "x" }
"""
    )
    fake = FakeCall({"a:push": {"id": 1}, "b:save": {"id": 2}})
    import asyncio

    report = asyncio.run(runner.FlowRunner(fake).run(flow, None, include_outputs=True))
    out = report["steps"][0]["out"]
    assert out == [{"id": 1}, {"id": 2}]


def test_array_partial_failure_records_failed_targets() -> None:
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "broadcast"
entry = ["a:push", "b:save"]
"""
    )
    fake = FakeCall({"a:push": {"ok": True}, "b:save": StepFailed("nope", details={})})
    import asyncio

    report = asyncio.run(runner.FlowRunner(fake).run(flow, None, include_outputs=True))
    record = report["steps"][0]
    assert record["status"] == "error"
    failed_targets = record["error"]["details"]["failed_targets"]
    assert [t["entry"] for t in failed_targets] == ["b:save"]


def test_each_expands_one_call_per_item() -> None:
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
items = []
[[flows.demo.steps]]
id = "send"
entry = "a:push"
each = "{{args.items}}"
as = "row"
params = { text = "{{row.title}}" }
"""
    )
    fake = FakeCall({"a:push": {"sent": True}})
    import asyncio

    report = asyncio.run(
        runner.FlowRunner(fake).run(flow, {"items": [{"title": "t1"}, {"title": "t2"}]}, include_outputs=True)
    )
    assert len(fake.calls) == 2
    assert [c[1]["text"] for c in fake.calls] == ["t1", "t2"]
    assert report["steps"][0]["items"] == 2


def test_unknown_arg_rejected() -> None:
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
topic = "x"
[[flows.demo.steps]]
id = "first"
entry = "a:x"
"""
    )
    import asyncio

    with pytest.raises(FlowArgsError) as exc:
        asyncio.run(runner.FlowRunner(FakeCall({})).run(flow, {"other": 1}))
    assert "没声明参数" in exc.value.message


def test_args_must_be_object() -> None:
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
"""
    )
    import asyncio

    with pytest.raises(FlowArgsError):
        asyncio.run(runner.FlowRunner(FakeCall({})).run(flow, ["not", "a", "dict"]))


def test_bounded_report_pages_steps_and_splits_output() -> None:
    report = {
        "flow": "demo",
        "ok": True,
        "duration_ms": 12,
        "failed_steps": [],
        "steps": [
            {"id": "s1", "entry": "a:x", "status": "ok", "out": "x" * 1000},
            {"id": "s2", "entry": "a:y", "status": "ok", "out": "y" * 1000},
        ],
    }
    view = runner.bounded_report(report, include_outputs=True, offset=0, limit=1)
    assert view["steps_total"] == 2
    assert view["offset"] == 0
    assert view["next_offset"] == 1
    assert len(view["steps"]) == 1
    record = view["steps"][0]
    assert record["out_chars"] == 1000
    assert record["out_start"] == 0
    assert len(record["out_text"]) == runner.OUT_TEXT_LIMIT
    assert record["out_next"] == runner.OUT_TEXT_LIMIT


def test_bounded_report_hides_output_and_keeps_preview() -> None:
    report = {
        "flow": "demo",
        "ok": True,
        "duration_ms": 12,
        "failed_steps": [],
        "steps": [
            {"id": "s1", "entry": "a:x", "status": "ok", "out": {"k": "v"}},
        ],
    }
    view = runner.bounded_report(report, include_outputs=False)
    record = view["steps"][0]
    assert "out" not in record
    assert "out_text" not in record
    assert record["preview"] == runner.preview({"k": "v"})


def test_each_item_count_capped() -> None:
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
items = []
[[flows.demo.steps]]
id = "send"
entry = "a:push"
each = "{{args.items}}"
"""
    )
    import asyncio

    items = [{"i": i} for i in range(runner.MAX_EACH_ITEMS + 1)]
    report = asyncio.run(runner.FlowRunner(FakeCall({})).run(flow, {"items": items}))
    assert report["ok"] is False
    first = report["steps"][0]
    assert first["status"] == "error"
    assert "超过上限" in first["error"]["message"]


def test_arg_type_mismatch_rejected() -> None:
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
limit = 20
name = "x"
tags = []
[[flows.demo.steps]]
id = "first"
entry = "a:x"
"""
    )
    import asyncio

    with pytest.raises(FlowArgsError) as exc:
        asyncio.run(runner.FlowRunner(FakeCall({})).run(flow, {"limit": "not-a-number"}))
    assert "期望" in exc.value.message

    with pytest.raises(FlowArgsError):
        asyncio.run(runner.FlowRunner(FakeCall({})).run(flow, {"name": 123}))

    with pytest.raises(FlowArgsError):
        asyncio.run(runner.FlowRunner(FakeCall({})).run(flow, {"tags": {"k": "v"}}))


def test_cancel_leaves_partial_report() -> None:
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
[[flows.demo.steps]]
id = "notify"
entry = "a:push"
"""
    )
    import asyncio

    class _CancelCall:
        def __init__(self) -> None:
            self.calls: list[str] = []

        async def __call__(self, ref: str, params: dict[str, object], timeout: float) -> object:
            self.calls.append(ref)
            raise asyncio.CancelledError()

    runner_obj = runner.FlowRunner(_CancelCall())
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(runner_obj.run(flow, None, include_outputs=True))
    partial = runner_obj.partial
    assert partial is not None
    assert partial["cancelled"] is True
    assert partial["ok"] is False
    assert [s["id"] for s in partial["steps"]] == ["fetch"]
    assert partial["steps"][0]["status"] == "cancelled"


def test_single_output_truncated() -> None:
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
"""
    )
    import asyncio

    big = "x" * (runner.MAX_SINGLE_OUTPUT + 100)
    report = asyncio.run(
        runner.FlowRunner(FakeCall({"src:list": big})).run(flow, None, include_outputs=True)
    )
    out = report["steps"][0]["out"]
    assert isinstance(out, str)
    assert "单步输出已截断" in out
    assert len(out) <= runner.MAX_SINGLE_OUTPUT + 40


def test_deadline_exhaustion_stops_each_remaining_items() -> None:
    """N1：each 循环每次调用前重算剩余预算；耗尽后剩余项不再调用，报告标未跑完。"""
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
items = []
[[flows.demo.steps]]
id = "send"
entry = "a:push"
each = "{{args.items}}"
"""
    )
    import asyncio

    class _SlowCall:
        def __init__(self) -> None:
            self.calls: list[str] = []

        async def __call__(self, ref: str, params: dict[str, object], timeout: float) -> object:
            self.calls.append(ref)
            await asyncio.sleep(0.03)
            return {"ok": True}

    slow = _SlowCall()
    runner_obj = runner.FlowRunner(slow, total_timeout=0.05, deadline_guard=0.0)
    report = asyncio.run(runner_obj.run(flow, {"items": [1, 2, 3]}))

    # 第 3 项在调用前预算已耗尽，不再发请求。
    assert len(slow.calls) == 2
    record = report["steps"][0]
    assert record["completed"] == 2
    assert record.get("deadline_exhausted") is True
    assert report["deadline_exceeded"] is True
    assert report["ok"] is False


def test_step_after_deadline_marked_skipped_not_success() -> None:
    """N2：被整轮 deadline 跳过的步骤记 skipped + reason，整轮 ok=False，不能写成全部成功。"""
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
[[flows.demo.steps]]
id = "notify"
entry = "a:push"
"""
    )
    import asyncio

    class _SlowCall:
        async def __call__(self, ref: str, params: dict[str, object], timeout: float) -> object:
            await asyncio.sleep(0.06)
            return {"ok": True}

    runner_obj = runner.FlowRunner(_SlowCall(), total_timeout=0.05, deadline_guard=0.0)
    report = asyncio.run(runner_obj.run(flow, None, include_outputs=True))

    assert report["ok"] is False
    assert report["deadline_exceeded"] is True
    second = report["steps"][1]
    assert second["status"] == "skipped"
    assert second["skipped_reason"] == "deadline"


def test_downstream_gets_full_output_not_truncated_copy() -> None:
    """N3：截断只作用于报告缓存；下游步骤模板从 scope 取到的是完整未截断值。"""
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
[[flows.demo.steps]]
id = "echo"
entry = "llm:sum"
params = { text = "{{steps.fetch.out}}" }
"""
    )
    import asyncio

    big = "x" * (runner.MAX_SINGLE_OUTPUT + 100)
    captured: dict[str, object] = {}

    class _Capture:
        async def __call__(self, ref: str, params: dict[str, object], timeout: float) -> object:
            if ref == "src:list":
                return big
            captured["text"] = params["text"]
            return {"summary": "ok"}

    runner_obj = runner.FlowRunner(_Capture())
    report = asyncio.run(runner_obj.run(flow, None, include_outputs=True))

    downstream = captured["text"]
    assert isinstance(downstream, str)
    assert len(downstream) == len(big)
    assert "单步输出已截断" not in downstream
    # 报告缓存里的那份仍是截断版。
    cached = report["steps"][0]["out"]
    assert isinstance(cached, str)
    assert "单步输出已截断" in cached


def test_deadline_with_existing_failure_keeps_exhaustion_marker() -> None:
    """M3：已有失败项时被 deadline 截掉剩余项，耗尽标记不能丢，失败详情带未调用项数。"""
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
items = []
[[flows.demo.steps]]
id = "send"
entry = "a:push"
each = "{{args.items}}"
on_error = "continue"
"""
    )
    import asyncio

    class _FailThenSlow:
        def __init__(self) -> None:
            self.calls: list[str] = []

        async def __call__(self, ref: str, params: dict[str, object], timeout: float) -> object:
            self.calls.append(ref)
            await asyncio.sleep(0.03)
            if len(self.calls) == 1:
                raise StepFailed("boom", details={})
            return {"ok": True}

    fake = _FailThenSlow()
    runner_obj = runner.FlowRunner(fake, total_timeout=0.05, deadline_guard=0.0)
    report = asyncio.run(runner_obj.run(flow, {"items": [1, 2, 3]}, include_outputs=True))

    record = report["steps"][0]
    assert record["status"] == "error"
    assert record.get("deadline_exhausted") is True
    assert report["deadline_exceeded"] is True
    assert report["ok"] is False
    # 3 项里只发了 2 次，未调用的 1 项要进失败详情。
    assert record["error"]["details"]["not_invoked"] == 1
    # 有界视图要把耗尽标记透出来。
    view = runner.bounded_report(report, include_outputs=True)
    assert view["steps"][0]["deadline_exhausted"] is True
    assert view["deadline_exceeded"] is True


def test_single_target_exhausted_does_not_send_zero_timeout() -> None:
    """M4：预算耗尽的单目标不再发 timeout=0 的调用，输出按不可用处理。"""
    flow = _flow(
        """
[flows.demo]
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
"""
    )
    import asyncio
    import time

    class _Count:
        def __init__(self) -> None:
            self.calls = 0

        async def __call__(self, ref: str, params: dict[str, object], timeout: float) -> object:
            self.calls += 1
            return {"ok": True}

    fake = _Count()
    runner_obj = runner.FlowRunner(fake)
    scope: dict[str, Any] = {"args": {}, "steps": {}}
    record = asyncio.run(runner_obj._run_step(flow.steps[0], scope, time.perf_counter() - 1))

    assert fake.calls == 0
    assert record["deadline_exhausted"] is True
    assert record["out"] is None
    assert scope["steps"]["fetch"] == {"out": None, "ok": False}


def test_each_render_failure_separated_from_not_invoked() -> None:
    """渲染失败的项单列 render_failed，不混进「未调用」的 not_invoked。"""
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
items = []
[[flows.demo.steps]]
id = "send"
entry = "a:push"
each = "{{args.items}}"
as = "row"
params = { text = "{{row.title}}" }
"""
    )
    import asyncio

    fake = FakeCall({"a:push": {}})
    report = asyncio.run(
        runner.FlowRunner(fake).run(flow, {"items": [{"title": "t1"}, {}]})
    )
    record = report["steps"][0]
    assert record["status"] == "error"
    details = record["error"]["details"]
    assert details["render_failed"] == 1
    assert details["not_invoked"] == 0
    # 渲染失败的项没有发出调用：只调了完整的那一项。
    assert len(fake.calls) == 1
    assert details["failed_items"][0]["stage"] == "render"


def test_args_out_of_range_integer_rejected() -> None:
    """调用侧超 u64/i64 的整数在编码前就被 JSON 化校验拒掉。"""
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
limit = 20
[[flows.demo.steps]]
id = "first"
entry = "a:x"
"""
    )
    import asyncio

    with pytest.raises(FlowConfigError):
        asyncio.run(runner.FlowRunner(FakeCall({})).run(flow, {"limit": 2**64}))


def test_args_null_value_rejected() -> None:
    """调用侧传 null 被类型校验拒掉，不允许落到下游。"""
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
limit = 20
[[flows.demo.steps]]
id = "first"
entry = "a:x"
"""
    )
    import asyncio

    with pytest.raises(FlowArgsError):
        asyncio.run(runner.FlowRunner(FakeCall({})).run(flow, {"limit": None}))


def test_args_oversize_rejected() -> None:
    """参数序列化后超过字节上限，在入口拒掉，不进宿主编码阶段。"""
    flow = _flow(
        """
[flows.demo]
[flows.demo.args]
note = ""
[[flows.demo.steps]]
id = "first"
entry = "a:x"
"""
    )
    import asyncio

    big = "x" * (runner.MAX_ARGS_BYTES + 1024)
    with pytest.raises(FlowArgsError):
        asyncio.run(runner.FlowRunner(FakeCall({})).run(flow, {"note": big}))
