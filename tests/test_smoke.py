"""市场模板要求的 smoke test（文件名固定为 tests/test_smoke.py）。

``check -r`` 严格模式要求仓库里存在这个文件；真实行为与一致性校验在
``test_flows`` / ``test_templating`` / ``test_runner`` / ``test_summary`` /
``test_manifest`` 里。
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_plugin_manifest_exists() -> None:
    manifest = ROOT / "plugin.toml"
    assert manifest.is_file()
    text = manifest.read_text(encoding="utf-8")
    assert 'id = "plugin_bridge"' in text
    assert 'entry = "plugin.plugins.plugin_bridge:PluginBridgePlugin"' in text


def test_package_files_present() -> None:
    for rel in (
        "__init__.py",
        "bridge/__init__.py",
        "bridge/errors.py",
        "bridge/flows.py",
        "bridge/runner.py",
        "bridge/summary.py",
        "bridge/templating.py",
    ):
        assert (ROOT / rel).is_file(), rel
