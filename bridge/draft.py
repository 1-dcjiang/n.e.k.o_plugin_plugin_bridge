"""草稿暂存、差异对比与原子落盘。

``draft_flow`` 只校验 + 暂存，不碰文件；``save_flow`` 经对话内确认后，
把暂存草稿**增量合并**进用户数据目录的 ``flows.toml``。整份覆盖不在本模块能力内：
AI 起草一次一条，其余流程原样保留。
"""

from __future__ import annotations

import os
import shutil
import tomllib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import tomli_w

from .flows import Flow

#: 旧版流程表最多保留几份备份，超出删最旧。
MAX_BACKUPS = 10


def _step_signature(step: Any) -> dict[str, Any]:
    """步骤参与变更对比的字段（entry 归一为 list，避免 tuple/list 误判）。"""
    return {
        "entry": list(step.entries),
        "params": step.params,
        "timeout": step.timeout,
        "on_error": step.on_error,
        "each": step.each,
        "as": step.alias,
    }


def diff_flow(old: Flow | None, new: Flow) -> dict[str, Any]:
    """对比已有流程与草稿，产出给模型看的步骤级 / 元信息级差异。

    ``old`` 为 ``None`` 表示这是一条全新流程。
    """
    old_steps = {s.id: s for s in old.steps} if old else {}
    new_steps = {s.id: s for s in new.steps}

    added = sorted(set(new_steps) - set(old_steps))
    removed = sorted(set(old_steps) - set(new_steps))
    changed: list[dict[str, Any]] = []
    for step_id in sorted(set(old_steps) & set(new_steps)):
        before = _step_signature(old_steps[step_id])
        after = _step_signature(new_steps[step_id])
        if before != after:
            changes = {
                key: {"old": before[key], "new": after[key]}
                for key in before
                if before[key] != after[key]
            }
            changed.append({"id": step_id, "changes": changes})

    meta_changed: dict[str, Any] = {}
    if old is not None:
        for key in ("name", "description", "args"):
            attr = {"name": "name", "description": "description", "args": "defaults"}[key]
            before = getattr(old, attr)
            after = getattr(new, attr)
            if before != after:
                meta_changed[key] = {"old": before, "new": after}

    return {
        "is_new": old is None,
        "steps_added": added,
        "steps_removed": removed,
        "steps_changed": changed,
        "meta_changed": meta_changed,
    }


def backup_existing(target: Path, backups_dir: Path, keep: int = MAX_BACKUPS) -> str | None:
    """把现有流程表备份到备份目录；新流程没有旧版可备时返回 ``None``。

    备份只保留最近 ``keep`` 份，超出按时间戳删最旧。
    """
    if not target.is_file():
        return None
    backups_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-%f")
    name = f"flows.{stamp}.toml"
    shutil.copy2(target, backups_dir / name)

    backups = sorted(backups_dir.glob("flows.*.toml"), key=lambda p: p.name)
    for stale in backups[:-keep]:
        stale.unlink(missing_ok=True)
    return name


def atomic_write(path: Path, text: str) -> None:
    """写到同目录临时文件，fsync 后原子替换；中途失败不留残缺文件。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    try:
        with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        raise


def _load_book(existing_text: str | None) -> dict[str, Any]:
    book: dict[str, Any] = {}
    if existing_text and existing_text.strip():
        book = tomllib.loads(existing_text)
    return book


def serialize_flow(flow_id: str, draft: dict[str, Any], existing_text: str | None) -> str:
    """把草稿增量合并进现有流程表，序列化成 TOML 文本（不落盘）。

    现有表读成 dict 后只覆盖 ``flows.<flow_id>`` 这一条，其余流程原样保留。
    序列化失败（如含无法转成 TOML 的值）在这里抛，由入口层转稳定错误码。
    """
    book = _load_book(existing_text)
    flows = book.setdefault("flows", {})
    flows[flow_id] = draft
    return tomli_w.dumps(book)


def serialize_removal(flow_id: str, existing_text: str | None) -> str:
    """从现有流程表删除这一条，序列化成 TOML 文本（不落盘）；其余流程原样保留。"""
    book = _load_book(existing_text)
    flows = book.setdefault("flows", {})
    flows.pop(flow_id, None)
    return tomli_w.dumps(book)
