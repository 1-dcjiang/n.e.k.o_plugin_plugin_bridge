"""清单、i18n 与示例配置的一致性测试。

保证 plugin.toml 的 id/entry 与代码里的插件类、六个入口方法对齐，八份语言包键集合
一致，自带的 flows.example.toml 能被加载器无告警解析。
"""

from __future__ import annotations

import inspect
import json
import re
import tomllib
from pathlib import Path

from plugin.plugins.plugin_bridge import PluginBridgePlugin
from plugin.plugins.plugin_bridge.bridge import flows

ROOT = Path(__file__).resolve().parents[1]
ENTRIES = {"list_flows", "describe_flow", "run_flow", "get_run_report", "draft_flow", "save_flow", "delete_flow"}


def test_plugin_manifest_ids() -> None:
    with (ROOT / "plugin.toml").open("rb") as fh:
        data = tomllib.load(fh)
    plugin = data["plugin"]
    assert plugin["id"] == "plugin_bridge"
    assert plugin["version"] == "0.1.6"
    assert plugin["entry"] == "plugin.plugins.plugin_bridge:PluginBridgePlugin"


def test_plugin_declares_entries() -> None:
    for name in ENTRIES:
        method = getattr(PluginBridgePlugin, name, None)
        assert method is not None, name
        assert inspect.iscoroutinefunction(method), name


def test_i18n_locales_have_equal_keys() -> None:
    files = sorted((ROOT / "i18n").glob("*.json"))
    assert len(files) == 8
    ref = set(json.loads(files[0].read_text(encoding="utf-8")).keys())
    assert len(ref) == 14  # 7 入口 × (name, description)
    for f in files:
        keys = set(json.loads(f.read_text(encoding="utf-8")).keys())
        assert keys == ref, f.name


def test_tr_keys_present_in_all_locales() -> None:
    source = (ROOT / "__init__.py").read_text(encoding="utf-8")
    referenced = set(re.findall(r'tr\(\s*"([^"]+)"', source))
    assert referenced, "代码里没有 tr() 引用"
    files = sorted((ROOT / "i18n").glob("*.json"))
    for f in files:
        keys = set(json.loads(f.read_text(encoding="utf-8")).keys())
        missing = referenced - keys
        assert not missing, f"{f.name} 缺键 {sorted(missing)}"


def test_example_flows_parse_without_warnings() -> None:
    text = (ROOT / "flows.example.toml").read_text(encoding="utf-8")
    book = flows.load_flows(text, source="flows.example.toml")
    assert set(book.flows) == {"daily_digest", "tags_to_each"}
    assert not book.warnings
    for flow in book.flows.values():
        assert flow.steps, flow.id
