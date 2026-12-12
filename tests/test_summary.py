"""摘要分页与预算确定性测试。

覆盖评审遗留：隐藏视图渲染已有预览（#1）、续读偏移按窗口起点+展示字符（#3）、
长流程名不为步骤 ID 挤占预算（#6）、强制回退时保留完整步骤 ID（#7）。

运行前提：本体仓库环境内 `plugin.sdk.plugin` 可导入；插件目录挂载到
`plugin/plugins/plugin_bridge/` 后随仓库 pytest 一起执行。
"""

from __future__ import annotations

from plugin.plugins.plugin_bridge.bridge import runner, summary


def _full_report(out: object, *, flow: str = "demo", failed: bool = False) -> dict:
    return {
        "flow": flow,
        "ok": not failed,
        "duration_ms": 123456,
        "failed_steps": ["s1"] if failed else [],
        "steps": [
            {"id": "s1", "entry": "src:list", "status": "error" if failed else "ok",
             "duration_ms": 123456, "out": out},
        ],
    }


# ---------------------------------------------------------------- #1 预览渲染

def test_hidden_view_renders_preview_instead_of_skipping() -> None:
    report = _full_report({"k": "v", "keys": [1, 2]})
    view = runner.bounded_report(report, include_outputs=False)
    record = view["steps"][0]
    assert "out" not in record and "out_text" not in record
    assert record["preview"] == runner.preview({"k": "v", "keys": [1, 2]})

    text = summary.report_summary(view, step="s1")
    # 不能因为完整 out 缺失就只剩状态行：已有预览必须进摘要。
    assert "输出预览" in text
    assert "object" in text


def test_hidden_view_batch_page_shows_preview() -> None:
    report = {
        "flow": "demo",
        "ok": True,
        "duration_ms": 12,
        "failed_steps": [],
        "steps": [
            {"id": "s1", "entry": "a:x", "status": "ok", "out": {"k": "v"}},
            {"id": "s2", "entry": "a:y", "status": "ok", "out": ["one", "two"]},
        ],
    }
    view = runner.bounded_report(report, include_outputs=False)
    text = summary.report_summary(view)
    assert "s1" in text and "s2" in text
    assert "预览" in text


# ---------------------------------------------------------------- #3 续读偏移

def test_output_paging_cursor_is_window_start_plus_shown_chars() -> None:
    body = "结果" * 500  # 1000 字符
    report = _full_report(body)

    first = runner.bounded_report(report, include_outputs=True, step="s1", output_offset=0)
    view1 = summary.report_summary(first, step="s1")
    record1 = first["steps"][0]
    assert record1["out_start"] == 0
    assert record1["out_next"] == runner.OUT_TEXT_LIMIT

    # 摘要把窗口又裁短过：游标必须是窗口起点 + 实际展示字符，不能直接跳 out_next。
    import re

    m = re.search(r"output_offset=(\d+)", view1)
    assert m is not None
    cursor1 = int(m.group(1))
    # 摘要里“输出：”之后的片段长度，就是本次实际展示到的位置。
    shown_line = next(line for line in view1.splitlines() if line.startswith("输出："))
    shown = len(shown_line[len("输出："):])
    assert cursor1 == record1["out_start"] + shown
    assert cursor1 <= runner.OUT_TEXT_LIMIT

    second = runner.bounded_report(report, include_outputs=True, step="s1", output_offset=cursor1)
    record2 = second["steps"][0]
    assert record2["out_start"] == cursor1
    # 两段不重叠：第二段起点 ≥ 第一段展示结束。
    assert record2["out_text"][:5] == body[cursor1:cursor1 + 5]


def test_output_paging_last_segment_has_no_next_cursor() -> None:
    body = "短内容"
    report = _full_report(body)
    view = runner.bounded_report(report, include_outputs=True, step="s1")
    text = summary.report_summary(view, step="s1")
    assert "output_offset=" not in text
    assert "输出：" in text


def test_empty_string_output_is_marked_empty() -> None:
    report = _full_report("")
    view = runner.bounded_report(report, include_outputs=True, step="s1")
    text = summary.report_summary(view, step="s1")
    assert "空字符串" in text


# ---------------------------------------------------------------- #6 长名称预算

def test_long_flow_name_keeps_step_ids_and_cursor() -> None:
    steps = [
        {"id": f"s{i}", "entry": "src:list", "params": {"limit": "{{args.limit}}"},
         "timeout": 20, "on_error": "stop"}
        for i in range(6)
    ]
    payload = {
        "id": "flowone",
        "name": "甲" * 40,
        "description": "",
        "args": {"topic": "今天的消息", "limit": 20},
        "steps": steps,
        "plugins_present": {"src": True},
        "warnings": [],
    }
    text = summary.flow_summary(payload)
    # 长标题不能把首步 ID 挤掉；第一页必须能看到 s0。
    assert "s0" in text
    # 游标按本页实际展示步数算，不能因为标题长就错位。
    assert "offset=3" in text


def test_flow_summary_paginates_steps() -> None:
    steps = [
        {"id": f"s{i}", "entry": "a:x", "params": {}, "timeout": 10, "on_error": "stop"}
        for i in range(6)
    ]
    payload = {
        "id": "flowone",
        "name": "演示",
        "description": "",
        "args": {},
        "steps": steps,
        "plugins_present": {},
        "warnings": [],
    }
    first = summary.flow_summary(payload, offset=0, limit=2)
    assert "s0" in first and "s1" in first
    assert "offset=2" in first
    second = summary.flow_summary(payload, offset=2, limit=2)
    assert "s2" in second and "s3" in second


# ---------------------------------------------------------------- #7 完整步骤 ID

def test_forced_byte_fallback_keeps_full_step_id() -> None:
    long_entry = "verylongsourcepluginname:verylongentryidentifier" * 2
    long_err = "错误诊断" + "x" * 160
    report = {
        "flow": "f" * 32,
        "ok": False,
        "duration_ms": 123456,
        "failed_steps": ["s" * 32],
        "steps": [
            {"id": "s" * 32, "entry": long_entry, "status": "error",
             "duration_ms": 123456,
             "error": {"code": "STEP_FAILED", "message": long_err},
             "out_text": "结果" * 40}
            for _ in range(12)
        ],
    }
    view = runner.bounded_report(report, include_outputs=True, offset=0, limit=12)
    text = summary.report_summary(view)
    # 记录行被裁短也必须保住前缀里的完整步骤 ID，不能截成 31 字符 + 省略号。
    assert ("s" * 32) in text
    assert "offset=1" in text


def test_run_summary_lists_failed_step_ids() -> None:
    report = {
        "flow": "demo",
        "ok": False,
        "duration_ms": 12,
        "failed_steps": ["s1"],
        "steps": [
            {"id": "s1", "entry": "a:x", "status": "error", "duration_ms": 5,
             "error": {"code": "STEP_FAILED", "message": "boom"}},
        ],
    }
    text = summary.run_summary(report, run_id="r1")
    assert "s1" in text
    assert "get_run_report" in text


def test_run_summary_hidden_outputs_hint_when_absent() -> None:
    report = {
        "flow": "demo",
        "ok": True,
        "duration_ms": 12,
        "failed_steps": [],
        "steps": [{"id": "s1", "entry": "a:x", "status": "ok", "out": {"k": "v"}}],
    }
    view = runner.bounded_report(report, include_outputs=False)
    text = summary.run_summary(view, run_id="r1", hidden_outputs=True)
    assert "预览" in text
    assert "include_outputs=true" in text


def test_flows_summary_missing_file_message() -> None:
    text = summary.flows_summary(
        exists=False, source="flows.toml", flows_file="/data/flows.toml",
        is_user=False, flows=[], present={}, warnings=[],
    )
    assert "还没有流程表" in text
