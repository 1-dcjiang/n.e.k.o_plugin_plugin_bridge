"""执行器语义测试：顺序、参数绑定、stop/continue、一对多、有界视图。

运行前提：本体仓库环境内 `plugin.sdk.plugin` 可导入；插件目录挂载到
`plugin/plugins/plugin_bridge/` 后随仓库 pytest 一起执行。
"""

from __future__ import annotations

import pytest
from plugin.plugins.plugin_bridge.bridge import flows, runner
from plugin.plugins.plugin_bridge.bridge.errors import FlowArgsError, StepFailed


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


def test_hide_outputs_strips_full_out() -> None:
    report = {
        "flow": "demo",
        "ok": True,
        "steps": [{"id": "s1", "entry": "a:x", "status": "ok", "out": {"k": "v"}}],
    }
    visible = runner.hide_outputs(report)
    assert "out" not in visible["steps"][0]
    assert visible["steps"][0]["preview"]["type"] == "object"
