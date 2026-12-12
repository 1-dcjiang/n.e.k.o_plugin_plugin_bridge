"""模板解析与取值确定性测试。

运行前提：本体仓库环境内 `plugin.sdk.plugin` 可导入；插件目录挂载到
`plugin/plugins/plugin_bridge/` 后随仓库 pytest 一起执行。
"""

from __future__ import annotations

import pytest
from plugin.plugins.plugin_bridge.bridge import templating
from plugin.plugins.plugin_bridge.bridge.errors import TemplateError


def test_full_expression_detects_whole_template() -> None:
    assert templating.full_expression("{{ args.x }}") == "args.x"
    assert templating.full_expression("plain") is None
    assert templating.full_expression(123) is None


def test_expressions_collects_nested() -> None:
    value = {"a": ["{{args.x}}", "prefix-{{steps.y.out.z}}"]}
    assert templating.expressions(value) == ["args.x", "steps.y.out.z"]


def test_resolve_returns_original_type_for_whole_template() -> None:
    scope = {"args": {"count": 42, "flag": True, "obj": {"k": "v"}}}
    assert templating.resolve(scope, "args.count") == 42
    assert templating.resolve(scope, "args.flag") is True
    assert templating.resolve(scope, "args.obj") == {"k": "v"}


def test_render_whole_template_deepcopies_value() -> None:
    obj = {"k": ["a", "b"]}
    scope = {"args": {"obj": obj}}
    rendered = templating.render("{{args.obj}}", scope)
    assert rendered == obj
    rendered["k"].append("c")
    assert obj["k"] == ["a", "b"]


def test_render_concatenates_multiple_templates() -> None:
    scope = {"args": {"a": 1, "b": 2}}
    assert templating.render("{{args.a}}-{{args.b}}", scope) == "1-2"


def test_render_non_string_value_jsonifies() -> None:
    scope = {"args": {"obj": {"k": "v"}}}
    assert templating.render("x {{args.obj}} y", scope) == 'x {"k": "v"} y'


def test_resolve_missing_key_raises() -> None:
    scope = {"args": {"x": 1}}
    with pytest.raises(TemplateError) as exc:
        templating.resolve(scope, "args.missing")
    assert "不存在" in exc.value.message


def test_resolve_array_index_out_of_range_raises() -> None:
    scope = {"args": {"items": [1, 2]}}
    with pytest.raises(TemplateError):
        templating.resolve(scope, "args.items.5")


def test_resolve_non_numeric_array_index_raises() -> None:
    scope = {"args": {"items": [1, 2]}}
    with pytest.raises(TemplateError):
        templating.resolve(scope, "args.items.two")


def test_resolve_scalar_walk_raises() -> None:
    scope = {"args": {"x": 1}}
    with pytest.raises(TemplateError):
        templating.resolve(scope, "args.x.y")


def test_resolve_unknown_root_raises() -> None:
    with pytest.raises(TemplateError) as exc:
        templating.resolve({"args": {}}, "other.x")
    assert "未知引用根" in exc.value.message


def test_cannot_reference_whole_steps_root() -> None:
    scope = {"args": {}, "steps": {"a": {"out": 1, "ok": True}}}
    with pytest.raises(TemplateError) as exc:
        templating.resolve(scope, "steps")
    assert "整个 steps" in exc.value.message


def test_failed_step_only_ok_readable() -> None:
    scope = {
        "args": {},
        "steps": {
            "a": {"out": None, "ok": False, "error": {"message": "boom"}},
        },
    }
    assert templating.resolve(scope, "steps.a.ok") is False
    with pytest.raises(TemplateError) as exc:
        templating.resolve(scope, "steps.a.out")
    assert "失败了" in exc.value.message


def test_step_refs_collects_step_ids_in_order() -> None:
    value = {"a": "{{steps.b.out.x}}", "c": ["{{steps.a.out.y}}", "{{steps.b.out.z}}"]}
    assert templating.step_refs(value) == ["b", "a"]


def test_render_unclosed_template_raises() -> None:
    scope = {"args": {"x": 1}}
    with pytest.raises(TemplateError) as exc:
        templating.render("{{args.x 未闭合", scope)
    assert "未闭合" in exc.value.message


def test_first_unclosed_detects_open_brace() -> None:
    assert templating.first_unclosed(["{{args.x}}", "plain"]) is None
    assert templating.first_unclosed("{{args.x") == "{{args.x"
    assert templating.first_unclosed({"k": ["{{a.b", "ok"]}) == "{{a.b"


def test_render_plain_string_kept_as_is() -> None:
    scope = {"args": {"x": 1}}
    assert templating.render("no template here", scope) == "no template here"


def test_render_dict_and_list_recurse() -> None:
    scope = {"args": {"x": 7}}
    rendered = templating.render({"a": ["{{args.x}}", "plain"]}, scope)
    assert rendered == {"a": [7, "plain"]}
