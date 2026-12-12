"""入口层端到端测试：角色隔离、报告淘汰、exists 解包、输入归一化。

runner 的执行语义在 ``test_runner.py``；这里直接走插件入口方法（run_flow /
get_run_report / _plugin_present），用带 ``current_lanlan`` 的 fake 上下文，
不复用只塞字段的裸 object。
"""

from __future__ import annotations

import asyncio
from typing import Any

import plugin.plugins.plugin_bridge as bridge_mod
import pytest
from plugin.plugins.plugin_bridge import PluginBridgePlugin
from plugin.plugins.plugin_bridge.bridge import flows, runner
from plugin.sdk.plugin import Err, Ok, SdkError

FLOW_TEXT = """
[flows.demo]
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
"""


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
    def __init__(self, current_lanlan: str | None) -> None:
        self.current_lanlan = current_lanlan


class _FakePlugins:
    """内存版 plugins 门面：exists / call_entry 都返回 Result。"""

    def __init__(self) -> None:
        self.exists_calls: list[str] = []
        self.call_calls: list[tuple[str, dict[str, Any]]] = []

    async def exists(self, plugin_id: str) -> Any:
        self.exists_calls.append(plugin_id)
        return Ok(True)

    async def call_entry(self, ref: str, params: dict[str, Any], timeout: float = 10.0) -> Any:
        self.call_calls.append((ref, dict(params)))
        return Ok({"echo": params})


def _plugin(
    lanlan: str | None,
    plugins: _FakePlugins | None = None,
    host_ctx: bool = True,
) -> PluginBridgePlugin:
    plugin = PluginBridgePlugin.__new__(PluginBridgePlugin)
    # 生产路径：基类把原始宿主上下文存 ``_host_ctx``，把包装层存 ``ctx``；
    # 包装层不暴露 current_lanlan，取值优先走 ``_host_ctx``。默认按生产路径构造；
    # 只有专测 ctx 回退兼容的用例才显式传 host_ctx=False。
    plugin._host_ctx = _Ctx(lanlan) if host_ctx else None
    plugin.ctx = _Ctx(None) if host_ctx else _Ctx(lanlan)
    plugin._reports = {}
    plugin._present_cache = {}
    plugin._in_flight = set()
    plugin._cache = None
    plugin.plugins = plugins or _FakePlugins()
    plugin.logger = _Logger()
    return plugin


def _book() -> flows.FlowBook:
    return flows.load_flows(FLOW_TEXT, source="flows.toml")


def _patch_flow(plugin: PluginBridgePlugin) -> flows.Flow:
    book = _book()
    flow = next(iter(book.flows.values()))
    plugin._flow = lambda flow_id: (flow, book)  # type: ignore[method-assign]
    return flow


def test_run_flow_then_read_back_same_role() -> None:
    plugin = _plugin("lanlan_A")
    _patch_flow(plugin)

    result = asyncio.run(plugin.run_flow(flow_id="demo", include_outputs=True))
    assert isinstance(result, Ok), result
    visible = result.value
    run_id = visible["run_id"]
    assert run_id

    read = asyncio.run(plugin.get_run_report(run_id=run_id))
    assert isinstance(read, Ok), read
    assert read.value["flow"] == "demo"


def test_report_isolated_by_role() -> None:
    plugin = _plugin("lanlan_A")
    _patch_flow(plugin)

    run_a = asyncio.run(plugin.run_flow(flow_id="demo"))
    assert isinstance(run_a, Ok)
    run_id_a = run_a.value["run_id"]

    # 换成 B 角色：A 的报告不可见，错误里也不能回显 A 的 run_id。
    plugin._host_ctx = _Ctx("lanlan_B")
    plugin.ctx = _Ctx(None)
    run_b = asyncio.run(plugin.run_flow(flow_id="demo"))
    assert isinstance(run_b, Ok)
    run_id_b = run_b.value["run_id"]

    read_a = asyncio.run(plugin.get_run_report(run_id=run_id_a))
    assert isinstance(read_a, Err)
    assert read_a.error.code == "REPORT_NOT_FOUND"
    assert read_a.error.details["kept"] == [run_id_b]
    assert run_id_a not in read_a.error.details["kept"]

    read_b = asyncio.run(plugin.get_run_report(run_id=run_id_b))
    assert isinstance(read_b, Ok)


def test_run_flow_without_role_rejected() -> None:
    plugin = _plugin(None)
    _patch_flow(plugin)

    result = asyncio.run(plugin.run_flow(flow_id="demo"))
    assert isinstance(result, Err)
    assert result.error.code == "CONTEXT_MISSING"
    # 缺角色名不落任何桶。
    assert plugin._reports == {}


def test_plugin_present_unwraps_result_and_caches() -> None:
    plugins = _FakePlugins()
    plugin = _plugin("lanlan_A", plugins)

    first = asyncio.run(plugin._plugin_present("src"))
    assert first is True
    # 第二次命中缓存：不再重复 RPC。
    second = asyncio.run(plugin._plugin_present("src"))
    assert second is True
    assert plugins.exists_calls == ["src"]


def test_plugin_present_err_is_none() -> None:
    plugins = _FakePlugins()

    async def _exists(plugin_id: str) -> Any:
        return Err(SdkError("boom"))

    plugins.exists = _exists  # type: ignore[method-assign]
    plugin = _plugin("lanlan_A", plugins)
    assert asyncio.run(plugin._plugin_present("src")) is None


def test_oldest_report_evicted() -> None:
    from plugin.plugins.plugin_bridge import MAX_KEPT_REPORTS

    plugin = _plugin("lanlan_A")
    for index in range(MAX_KEPT_REPORTS + 1):
        plugin._remember_report(f"run_{index}", {"flow": "demo", "steps": []}, "lanlan_A")
    bucket = plugin._bucket("lanlan_A")
    assert len(bucket) == MAX_KEPT_REPORTS
    assert "run_0" not in bucket
    assert f"run_{MAX_KEPT_REPORTS - 1}" in bucket


def test_integer_normalization() -> None:
    plugin = _plugin("lanlan_A")
    assert plugin._as_int("3", 1) == 3
    assert plugin._as_int(7, 1) == 7
    assert plugin._as_int("x", 1) == 1
    assert plugin._as_int(None, 1) == 1


class _YieldPlugins(_FakePlugins):
    """call_entry 先让出事件循环，让并发的第二个任务能进入入口检查。"""

    async def call_entry(self, ref: str, params: dict[str, Any], timeout: float = 10.0) -> Any:
        await asyncio.sleep(0)
        self.call_calls.append((ref, dict(params)))
        return Ok({"echo": params})


def test_run_flow_rejected_when_in_flight() -> None:
    plugins = _FakePlugins()
    plugin = _plugin("lanlan_A", plugins)
    _patch_flow(plugin)
    plugin._in_flight.add(("lanlan_a", "demo"))

    result = asyncio.run(plugin.run_flow(flow_id="demo"))
    assert isinstance(result, Err)
    assert result.error.code == "FLOW_IN_FLIGHT"
    # 已在跑时不重复调用目标入口。
    assert plugins.call_calls == []
    # 预存的标记不被这次拒绝误清掉。
    assert ("lanlan_a", "demo") in plugin._in_flight


def test_concurrent_run_flow_only_one_runs() -> None:
    plugins = _YieldPlugins()
    plugin = _plugin("lanlan_A", plugins)
    _patch_flow(plugin)

    async def _two() -> tuple[Any, Any]:
        return await asyncio.gather(
            plugin.run_flow(flow_id="demo"), plugin.run_flow(flow_id="demo")
        )

    first, second = asyncio.run(_two())
    oks = [r for r in (first, second) if isinstance(r, Ok)]
    errs = [r for r in (first, second) if isinstance(r, Err)]
    assert len(oks) == 1
    assert len(errs) == 1
    assert errs[0].error.code == "FLOW_IN_FLIGHT"
    # 带写操作的步骤只执行一遍。
    assert len(plugins.call_calls) == 1
    # 一轮结束后标记释放，下一轮可以再跑。
    assert plugin._in_flight == set()


def test_lanlan_read_from_host_ctx_first() -> None:
    """N5：生产取值路径优先读 ``_host_ctx``（原始宿主上下文），不是只看包装层 ctx。"""
    plugin = _plugin("lanlan_A", host_ctx=True)
    assert plugin._raw_host_lanlan() == "lanlan_A"


def test_present_failure_not_cached_on_exception() -> None:
    """N4：exists 抛异常属于状态未知，不写缓存；再次调用仍走 RPC。"""
    plugins = _FakePlugins()
    calls: list[str] = []

    async def _exists(plugin_id: str) -> Any:
        calls.append(plugin_id)
        raise RuntimeError("rpc down")

    plugins.exists = _exists  # type: ignore[method-assign]
    plugin = _plugin("lanlan_A", plugins)

    assert asyncio.run(plugin._plugin_present("src")) is None
    assert asyncio.run(plugin._plugin_present("src")) is None
    # 失败结果没进缓存：两次都重新发起 RPC。
    assert calls == ["src", "src"]


def test_present_failure_not_cached_on_err() -> None:
    """N4：exists 返回 Err 同样不缓存，再次调用仍走 RPC。"""
    plugins = _FakePlugins()
    calls: list[str] = []

    async def _exists(plugin_id: str) -> Any:
        calls.append(plugin_id)
        return Err(SdkError("boom"))

    plugins.exists = _exists  # type: ignore[method-assign]
    plugin = _plugin("lanlan_A", plugins)

    assert asyncio.run(plugin._plugin_present("src")) is None
    assert asyncio.run(plugin._plugin_present("src")) is None
    assert calls == ["src", "src"]


def test_get_report_without_role_rejected() -> None:
    """N6：缺角色名读报告与 run_flow 一致返回 CONTEXT_MISSING，不落空桶、不回显。"""
    plugin = _plugin(None)
    _patch_flow(plugin)

    result = asyncio.run(plugin.get_run_report(run_id="any"))
    assert isinstance(result, Err)
    assert result.error.code == "CONTEXT_MISSING"
    assert plugin._reports == {}


def test_run_flow_cancel_stores_partial_report() -> None:
    """取消时入口层把已跑部分落进当前角色桶，重抛后仍能凭 run_id 读回。"""

    class _CancelPlugins(_FakePlugins):
        async def call_entry(self, ref: str, params: dict[str, Any], timeout: float = 10.0) -> Any:
            raise asyncio.CancelledError()

    plugin = _plugin("lanlan_A", _CancelPlugins())
    _patch_flow(plugin)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(plugin.run_flow(flow_id="demo"))

    bucket = plugin._bucket("lanlan_A")
    assert len(bucket) == 1
    partial = next(iter(bucket.values()))
    assert partial["cancelled"] is True
    assert partial["run_id"]

    # 读回的有界视图要透出 cancelled 标志，摘要能看出这是被取消的部分报告。
    read = asyncio.run(plugin.get_run_report(run_id=partial["run_id"]))
    assert isinstance(read, Ok), read
    assert read.value["cancelled"] is True
    assert "被取消" in read.value["summary"]


def test_lanlan_read_fallback_from_ctx_when_no_host_ctx() -> None:
    """回退兼容：没有 ``_host_ctx`` 时从包装层 ``ctx`` 取角色名。"""
    plugin = _plugin("lanlan_A", host_ctx=False)
    assert plugin._host_ctx is None
    assert plugin._raw_host_lanlan() == "lanlan_A"


def test_run_flow_deadline_exceeded_returns_dedicated_code(monkeypatch: pytest.MonkeyPatch) -> None:
    """M1：整轮 deadline 耗尽时视图透出标志、Err 给专门 code，摘要写未跑完。"""
    two_step = """
[flows.demo]
[[flows.demo.steps]]
id = "fetch"
entry = "src:list"
[[flows.demo.steps]]
id = "notify"
entry = "a:push"
"""
    book = flows.load_flows(two_step, source="flows.toml")
    flow = next(iter(book.flows.values()))

    class _SlowPlugins(_FakePlugins):
        async def call_entry(self, ref: str, params: dict[str, Any], timeout: float = 10.0) -> Any:
            await asyncio.sleep(0.03)
            return Ok({"ok": True})

    plugin = _plugin("lanlan_A", _SlowPlugins())
    plugin._flow = lambda flow_id: (flow, book)  # type: ignore[method-assign]

    # 执行器换成极小预算：第一步慢到超预算，后续步骤被整轮 deadline 跳过。
    real_runner = runner.FlowRunner

    def _factory(call_entry, log=None, **kwargs):
        return real_runner(call_entry, log=log, total_timeout=0.02, deadline_guard=0.0)

    monkeypatch.setattr(bridge_mod, "FlowRunner", _factory)

    result = asyncio.run(plugin.run_flow(flow_id="demo"))
    assert isinstance(result, Err), result
    assert result.error.code == "DEADLINE_EXCEEDED"
    visible = result.error.details
    assert visible["deadline_exceeded"] is True
    assert "未跑完" in visible["summary"]
    notify = next(record for record in visible["steps"] if record["id"] == "notify")
    assert notify["status"] == "skipped"
    assert notify["skipped_reason"] == "deadline"
