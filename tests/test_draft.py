"""draft_flow / save_flow 端到端测试：草稿暂存、差异、确认覆盖、备份与原子写回滚。

文件路径用 ``tmp_path`` 下的临时流程表，不碰真实数据目录；角色隔离复用既有口径。
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from plugin.plugins.plugin_bridge import PluginBridgePlugin
from plugin.plugins.plugin_bridge.bridge import draft, flows
from plugin.sdk.plugin import Err, Ok


class _Logger:
    def debug(self, *args: Any) -> None:
        pass

    def info(self, *args: Any) -> None:
        pass

    def warning(self, *args: Any) -> None:
        pass

    def error(self, *args: Any) -> None:
        pass


class _Ctx:
    def __init__(self, current_lanlan: str | None, plugin_id: str = "plugin_bridge") -> None:
        self.current_lanlan = current_lanlan
        self.plugin_id = plugin_id


def _plugin(lanlan: str | None) -> PluginBridgePlugin:
    plugin = PluginBridgePlugin.__new__(PluginBridgePlugin)
    plugin._host_ctx = _Ctx(lanlan)
    plugin.ctx = _Ctx(None)
    plugin._reports = {}
    plugin._present_cache = {}
    plugin._in_flight = set()
    plugin._drafts = {}
    plugin._cache = None
    plugin.logger = _Logger()
    return plugin


def _raw(flow_id: str = "demo", **over: Any) -> dict[str, Any]:
    raw: dict[str, Any] = {
        "name": "演示流程",
        "description": "测试用流程",
        "args": {"limit": 20},
        "steps": [
            {
                "id": "fetch",
                "entry": "src:list",
                "params": {"limit": "{{args.limit}}"},
                "timeout": 5.0,
            }
        ],
    }
    raw.update(over)
    return raw


def _point_at_tmp(plugin: PluginBridgePlugin, tmp_path: Path) -> Path:
    target = tmp_path / "flows.toml"
    plugin._user_flows_path = lambda: target  # type: ignore[method-assign]
    return target


def test_draft_new_flow_staged_not_written(tmp_path: Path) -> None:
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    raw = _raw()

    res = asyncio.run(plugin.draft_flow(flow_id="demo", **raw))
    assert isinstance(res, Ok), res
    body = res.value
    assert body["is_new"] is True
    assert body["diff"]["steps_added"] == ["fetch"]
    # 草稿进当前角色桶；磁盘此时还没写。
    assert plugin._draft_bucket("lanlan_A")["demo"] == raw
    assert not target.exists()


def test_draft_invalid_rejected_with_location(tmp_path: Path) -> None:
    plugin = _plugin("lanlan_A")
    _point_at_tmp(plugin, tmp_path)
    raw = _raw()
    raw["steps"][0]["bogus"] = 1  # 未知字段，应在加载期拒掉。

    res = asyncio.run(plugin.draft_flow(flow_id="demo", **raw))
    assert isinstance(res, Err)
    assert res.error.code == "DRAFT_INVALID"
    assert res.error.details["location"]
    # 非法草稿不进桶。
    assert plugin._draft_bucket("lanlan_A") == {}


def test_save_without_draft_not_found(tmp_path: Path) -> None:
    plugin = _plugin("lanlan_A")
    _point_at_tmp(plugin, tmp_path)

    res = asyncio.run(plugin.save_flow(flow_id="demo"))
    assert isinstance(res, Err)
    assert res.error.code == "DRAFT_NOT_FOUND"


def test_save_existing_without_confirm_rejected(tmp_path: Path) -> None:
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    old_text = """
[flows.demo]
name = "旧流程"
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
"""
    target.write_text(old_text, encoding="utf-8")

    raw = _raw(name="新流程")
    asyncio.run(plugin.draft_flow(flow_id="demo", **raw))

    res = asyncio.run(plugin.save_flow(flow_id="demo"))
    assert isinstance(res, Err)
    assert res.error.code == "FLOW_EXISTS"
    # 未确认覆盖：磁盘仍是旧流程，草稿没有被写进去。
    assert "旧流程" in target.read_text(encoding="utf-8-sig")


def test_save_overwrite_backs_up_old_and_keeps_others(tmp_path: Path) -> None:
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    old_text = """
[flows.demo]
name = "旧流程"
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"

[flows.other]
name = "别流程"
[[flows.other.steps]]
id = "ping"
entry = "x:ping"
"""
    target.write_text(old_text, encoding="utf-8")

    raw = _raw(
        name="新流程",
        steps=[
            {"id": "fetch", "entry": "src:list", "params": {}, "timeout": 5.0},
            {"id": "notify", "entry": "a:push", "params": {}, "timeout": 5.0},
        ],
    )
    asyncio.run(plugin.draft_flow(flow_id="demo", **raw))

    res = asyncio.run(plugin.save_flow(flow_id="demo", confirm_overwrite=True))
    assert isinstance(res, Ok), res
    body = res.value
    assert body["overwrite"] is True
    assert body["backup"]

    backups = sorted((tmp_path / "backups").glob("flows.*.toml"))
    assert backups and "旧流程" in backups[0].read_text(encoding="utf-8-sig")

    book = flows.load_flows_file(target)
    assert set(book.flows) == {"demo", "other"}
    demo = book.flows["demo"]
    assert [step.id for step in demo.steps] == ["fetch", "notify"]
    assert book.flows["other"].name == "别流程"
    # 落盘后草稿被清掉。
    assert "demo" not in plugin._draft_bucket("lanlan_A")


def test_atomic_write_failure_leaves_old_file_clean(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    old_text = (
        '[flows.demo]\nname = "旧"\n'
        '[[flows.demo.steps]]\nid = "fetch"\nentry = "src:list"\n'
    )
    target.write_text(old_text, encoding="utf-8")

    def _boom(*_args: Any, **_kwargs: Any) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(draft, "atomic_write", _boom)

    raw = _raw()
    asyncio.run(plugin.draft_flow(flow_id="demo", **raw))
    res = asyncio.run(plugin.save_flow(flow_id="demo", confirm_overwrite=True))

    assert isinstance(res, Err)
    assert res.error.code == "FLOW_WRITE_FAILED"
    # 旧文件没坏，目录里也没有残留临时文件。
    assert target.read_text(encoding="utf-8-sig") == old_text
    assert list(tmp_path.glob("*.tmp.*")) == []


def test_draft_isolated_by_role(tmp_path: Path) -> None:
    plugin = _plugin("lanlan_A")
    _point_at_tmp(plugin, tmp_path)
    raw = _raw()
    asyncio.run(plugin.draft_flow(flow_id="demo", **raw))

    # B 角色取不到 A 的草稿，保存时应报草稿不存在。
    plugin._host_ctx = _Ctx("lanlan_B")
    plugin.ctx = _Ctx(None)
    res = asyncio.run(plugin.save_flow(flow_id="demo"))
    assert isinstance(res, Err)
    assert res.error.code == "DRAFT_NOT_FOUND"


def test_delete_missing_flow_not_found(tmp_path: Path) -> None:
    plugin = _plugin("lanlan_A")
    _point_at_tmp(plugin, tmp_path)

    res = asyncio.run(plugin.delete_flow(flow_id="demo", confirm_delete=True))
    assert isinstance(res, Err)
    assert res.error.code == "FLOW_NOT_FOUND"
    assert res.error.details["flow"] == "demo"


def test_delete_unconfirmed_rejected(tmp_path: Path) -> None:
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    old_text = (
        '[flows.demo]\nname = "旧"\n'
        '[[flows.demo.steps]]\nid = "fetch"\nentry = "src:list"\n'
    )
    target.write_text(old_text, encoding="utf-8")

    res = asyncio.run(plugin.delete_flow(flow_id="demo"))
    assert isinstance(res, Err)
    assert res.error.code == "DELETE_CONFIRM_REQUIRED"
    # 未确认删除：磁盘仍是旧流程。
    assert "旧" in target.read_text(encoding="utf-8-sig")


def test_delete_confirmed_backs_up_old_and_keeps_others(tmp_path: Path) -> None:
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    target.write_text(
        '[flows.demo]\nname = "旧"\n[[flows.demo.steps]]\nid = "fetch"\nentry = "src:list"\n\n'
        '[flows.other]\nname = "别流程"\n[[flows.other.steps]]\nid = "ping"\nentry = "x:ping"\n',
        encoding="utf-8",
    )

    res = asyncio.run(plugin.delete_flow(flow_id="demo", confirm_delete=True))
    assert isinstance(res, Ok), res
    body = res.value
    assert body["deleted"] is True
    assert body["backup"]

    backups = sorted((tmp_path / "backups").glob("flows.*.toml"))
    assert backups and "旧" in backups[0].read_text(encoding="utf-8-sig")

    book = flows.load_flows_file(target)
    assert set(book.flows) == {"other"}
    # 删除后该条草稿一并清掉。
    assert "demo" not in plugin._draft_bucket("lanlan_A")


def test_delete_atomic_write_failure_leaves_old_clean(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    old_text = (
        '[flows.demo]\nname = "旧"\n'
        '[[flows.demo.steps]]\nid = "fetch"\nentry = "src:list"\n'
    )
    target.write_text(old_text, encoding="utf-8")

    def _boom(*_args: Any, **_kwargs: Any) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(draft, "atomic_write", _boom)

    res = asyncio.run(plugin.delete_flow(flow_id="demo", confirm_delete=True))
    assert isinstance(res, Err)
    assert res.error.code == "FLOW_WRITE_FAILED"
    # 旧文件没坏，目录里也没有残留临时文件。
    assert target.read_text(encoding="utf-8-sig") == old_text
    assert list(tmp_path.glob("*.tmp.*")) == []


def test_draft_self_entry_rejected(tmp_path: Path) -> None:
    """流程不能调用本插件自己的入口：避免自删绕确认、嵌套 run_flow 死循环。"""
    plugin = _plugin("lanlan_A")
    _point_at_tmp(plugin, tmp_path)
    raw = _raw()
    raw["steps"][0]["entry"] = "plugin_bridge:delete_flow"

    res = asyncio.run(
        plugin.draft_flow(
            flow_id="demo", name=raw["name"], description=raw["description"],
            args=raw["args"], steps=raw["steps"],
        )
    )
    assert isinstance(res, Err)
    assert res.error.code == "DRAFT_INVALID"
    assert res.error.details["entry"] == "plugin_bridge:delete_flow"


def test_draft_null_param_rejected(tmp_path: Path) -> None:
    """草稿里的 null 在起草阶段拒掉，不等到落盘序列化才炸。"""
    plugin = _plugin("lanlan_A")
    _point_at_tmp(plugin, tmp_path)
    raw = _raw()
    raw["steps"][0]["params"] = {"x": None}

    res = asyncio.run(
        plugin.draft_flow(
            flow_id="demo", name=raw["name"], description=raw["description"],
            args=raw["args"], steps=raw["steps"],
        )
    )
    assert isinstance(res, Err)
    assert res.error.code == "DRAFT_INVALID"


def test_draft_broken_config_returns_stable_error(tmp_path: Path) -> None:
    """流程表语法错误时，起草入口返回稳定错误码，不冒未捕获的 traceback。"""
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    target.write_text("[[[ not toml", encoding="utf-8")

    res = asyncio.run(plugin.draft_flow(flow_id="demo", steps=[{"id": "f", "entry": "src:list"}]))
    assert isinstance(res, Err)
    assert res.error.code == "DRAFT_INVALID"


def test_save_broken_config_returns_stable_error(tmp_path: Path) -> None:
    """草稿已暂存、但现有流程表读坏时，保存入口返回稳定错误码，不冒未捕获异常。"""
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    target.write_text(
        '[flows.other]\nname = "别流程"\n[[flows.other.steps]]\nid = "p"\nentry = "x:ping"\n',
        encoding="utf-8",
    )
    asyncio.run(plugin.draft_flow(flow_id="demo", steps=[{"id": "f", "entry": "src:list"}]))
    # 流程表随后被改坏：草稿仍在桶里，但读现有表会抛配置错误。
    target.write_text("[[[ not toml", encoding="utf-8")

    res = asyncio.run(plugin.save_flow(flow_id="demo", confirm_overwrite=True))
    assert isinstance(res, Err)
    assert res.error.code == "FLOW_CONFIG_INVALID"


def test_draft_too_many_steps_rejected(tmp_path: Path) -> None:
    steps = [{"id": f"s{i}", "entry": "src:list"} for i in range(flows.MAX_STEPS_PER_FLOW + 1)]
    plugin = _plugin("lanlan_A")
    _point_at_tmp(plugin, tmp_path)

    res = asyncio.run(plugin.draft_flow(flow_id="demo", steps=steps))
    assert isinstance(res, Err)
    assert res.error.code == "DRAFT_INVALID"


def test_save_keeps_bundled_flows_when_user_file_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """用户文件不存在时，合并基础取当前生效的包内流程表；其余流程不被盖掉。"""
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    bundled = tmp_path / "bundled.toml"
    bundled.write_text(
        '[flows.other]\nname = "别流程"\n'
        '[[flows.other.steps]]\nid = "ping"\nentry = "x:ping"\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(plugin, "_flows_path", lambda: (bundled, False))

    asyncio.run(plugin.draft_flow(flow_id="demo", steps=[{"id": "f", "entry": "src:list"}]))
    res = asyncio.run(plugin.save_flow(flow_id="demo", confirm_overwrite=True))
    assert isinstance(res, Ok), res

    book = flows.load_flows_file(target)
    assert set(book.flows) == {"demo", "other"}


def test_list_flows_exists_deduped(tmp_path: Path) -> None:
    """列举时对去重后的插件并发查询，同一插件不因多个流程被重复 exists。"""
    plugin = _plugin("lanlan_A")
    target = _point_at_tmp(plugin, tmp_path)
    target.write_text(
        '[flows.a]\n[[flows.a.steps]]\nid = "f"\nentry = "src:list"\n'
        '[flows.b]\n[[flows.b.steps]]\nid = "g"\nentry = "src:ping"\n',
        encoding="utf-8",
    )
    calls: list[str] = []

    class _FakePlugins:
        async def exists(self, plugin_id: str) -> Any:
            calls.append(plugin_id)
            return Ok(True)

        async def call_entry(self, *args: Any, **kwargs: Any) -> Any:
            return Ok({})

    plugin.plugins = _FakePlugins()
    res = asyncio.run(plugin.list_flows())
    assert isinstance(res, Ok)
    assert calls == ["src"]
