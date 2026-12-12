"""flows.toml 加载与确定性校验测试。

运行前提：本体仓库环境内 `plugin.sdk.plugin` 可导入；插件目录挂载到
`plugin/plugins/plugin_bridge/` 后随仓库 pytest 一起执行。
"""

from __future__ import annotations

import pytest
from plugin.plugins.plugin_bridge.bridge import flows
from plugin.plugins.plugin_bridge.bridge.errors import FlowConfigError

VALID = """
version = 1

[flows.demo]
name = "演示"
description = "一句话"

[flows.demo.args]
topic = "今日"
limit = 20

[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
timeout = 20
params = { limit = "{{args.limit}}", topic = "{{args.topic}}" }

[[flows.demo.steps]]
id = "notify"
entry = ["a:push", "b:save"]
on_error = "continue"
params = { text = "{{steps.fetch.out.text}}" }
"""


def _book(text: str) -> flows.FlowBook:
    return flows.load_flows(text, source="flows.toml")


def test_valid_flow_loads_steps_and_entries() -> None:
    book = _book(VALID)
    assert book.exists is True
    demo = book.flows["demo"]
    assert demo.name == "演示"
    assert demo.defaults == {"topic": "今日", "limit": 20}
    assert [s.id for s in demo.steps] == ["fetch", "notify"]
    assert demo.steps[0].entries == ("src:list",)
    assert demo.steps[1].entries == ("a:push", "b:save")
    assert demo.plugins == ["src", "a", "b"]
    assert set(demo.entries) == {"src:list", "a:push", "b:save"}


def test_unknown_top_level_field_rejected() -> None:
    bad = VALID.replace("version = 1", "version = 1\nother = 2")
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "未知字段" in exc.value.message
    assert exc.value.details["location"].startswith("flows")


def test_unknown_flow_field_rejected() -> None:
    bad = VALID.replace('description = "一句话"', 'description = "一句话"\nwrap = true')
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "未知字段" in exc.value.message


def test_unknown_step_field_rejected() -> None:
    bad = VALID.replace('timeout = 20', 'timeout = 20\nretry = 3')
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "未知字段" in exc.value.message


def test_forward_reference_rejected() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
params = { t = "{{steps.second.out.t}}" }

[[flows.demo.steps]]
id = "second"
entry = "b:y"
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "排在当前步骤之后" in exc.value.message


def test_self_reference_rejected() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
params = { t = "{{steps.first.out.t}}" }
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "不能引用自己" in exc.value.message


def test_duplicate_entry_rejected() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = ["a:x", "a:x"]
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "引用重复" in exc.value.message


def test_entry_must_be_plugin_entry_form() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "not-an-entry"
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "插件:入口" in exc.value.message


# --------------------------------------------------------------------- 超时

def test_timeout_clamped_to_max_on_oversized_integer() -> None:
    # 1 后接 309 个 0：tomllib 解析成 int，float() 会 OverflowError；必须在转换前夹住。
    huge = int("1" + "0" * 309)
    book = flows.load_flows(
        f"""
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
timeout = {huge}
"""
    )
    step = book.flows["demo"].steps[0]
    assert step.timeout == flows.MAX_TIMEOUT
    assert any("上限" in w for w in book.warnings)


def test_non_finite_timeout_rejected() -> None:
    for raw in ("nan", "inf", "-inf"):
        with pytest.raises(FlowConfigError) as exc:
            flows.load_flows(
                f"""
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
timeout = {raw}
"""
            )
        assert "有限数字" in exc.value.message


def test_timeout_must_be_positive() -> None:
    for raw in ("0", "-5"):
        with pytest.raises(FlowConfigError) as exc:
            flows.load_flows(
                f"""
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
timeout = {raw}
"""
            )
        assert "大于 0" in exc.value.message


def test_float_timeout_over_max_clamped() -> None:
    book = flows.load_flows(
        """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
timeout = 90.5
"""
    )
    assert book.flows["demo"].steps[0].timeout == flows.MAX_TIMEOUT
    assert any("上限" in w for w in book.warnings)


def test_total_timeout_budget_warns_when_steps_sum_too_long() -> None:
    # 单步已被夹到 60s；11 步 × 60s = 660s 才会越过整轮 600s 预算。
    steps = "\n".join(
        f'[[flows.demo.steps]]\nid = "s{i}"\nentry = "a:x"\ntimeout = 60'
        for i in range(11)
    )
    book = flows.load_flows(f"[flows.demo]\n{steps}")
    assert any("整轮预算" in w for w in book.warnings)


# ------------------------------------------------------------------ 模板校验

def test_unclosed_template_in_params_rejected_at_load() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
params = { text = "{{args.topic" }
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "未闭合" in exc.value.message
    assert exc.value.details["location"].endswith("params")


def test_unclosed_template_in_each_rejected_at_load() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
each = "{{steps.fetch.out.items"
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "未闭合" in exc.value.message


def test_unclosed_template_in_defaults_rejected_at_load() -> None:
    bad = """
[flows.demo]
[flows.demo.args]
topic = "{{args.topic"
[[flows.demo.steps]]
id = "first"
entry = "a:x"
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "未闭合" in exc.value.message


def test_undeclared_arg_reference_rejected_at_load() -> None:
    # 只声明 topic，却引用 topc：调用方也补不上，必须在加载期报错。
    bad = """
[flows.demo]
[flows.demo.args]
topic = "今日"
[[flows.demo.steps]]
id = "first"
entry = "a:x"
params = { t = "{{args.topc}}" }
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "未声明的参数" in exc.value.message


def test_declared_arg_reference_accepted() -> None:
    book = _book(VALID)
    assert book.flows["demo"].steps[0].params["topic"] == "{{args.topic}}"


def test_each_must_be_whole_template() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
each = "steps.fetch.out.items"
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "整值模板" in exc.value.message


def test_each_cannot_combine_array_entry() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = ["a:x", "b:y"]
each = "{{steps.fetch.out.items}}"
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "each" in exc.value.message


def test_reserved_alias_rejected() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
each = "{{steps.fetch.out.items}}"
as = "steps"
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "保留名" in exc.value.message


def test_out_of_range_integer_param_rejected() -> None:
    huge = 2**64
    bad = (
        "[flows.demo]\n"
        "[[flows.demo.steps]]\n"
        'id = "first"\n'
        'entry = "a:x"\n'
        f"params = {{ n = {huge} }}\n"
    )
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "可传输范围" in exc.value.message


def test_on_error_must_be_stop_or_continue() -> None:
    bad = """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
on_error = "retry"
"""
    with pytest.raises(FlowConfigError) as exc:
        _book(bad)
    assert "on_error" in exc.value.message


def test_bool_is_not_valid_timeout() -> None:
    with pytest.raises(FlowConfigError) as exc:
        flows.load_flows(
            """
[flows.demo]
[[flows.demo.steps]]
id = "first"
entry = "a:x"
timeout = true
"""
        )
    assert "数字" in exc.value.message
