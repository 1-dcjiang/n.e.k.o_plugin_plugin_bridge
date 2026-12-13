"""桥自己抛出的错误：``code`` 稳定、``message`` 给人看。

调用方（面板、使魔、测试）只按 ``code`` 分支，别去匹配消息文本——消息以后可能改。
"""

from __future__ import annotations

from typing import Any


class BridgeError(Exception):
    """所有桥内错误的基类。"""

    code = "BRIDGE_ERROR"

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details: dict[str, Any] = dict(details or {})

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.details:
            payload["details"] = self.details
        return payload


class FlowConfigError(BridgeError):
    """``flows.toml`` 写得不对（含未知字段、引用错位、超时越界）。"""

    code = "FLOW_CONFIG_INVALID"


class FlowNotFound(BridgeError):
    """请求的 flow_id 不在当前流程表里。"""

    code = "FLOW_NOT_FOUND"


class FlowArgsError(BridgeError):
    """调用时给了流程没声明的参数。"""

    code = "FLOW_ARG_UNKNOWN"


class TemplateError(BridgeError):
    """模板引用取不到值。"""

    code = "TEMPLATE_UNRESOLVED"


class StepFailed(BridgeError):
    """某个步骤的 ``call_entry`` 失败，或它返回了错误。"""

    code = "STEP_FAILED"


class StepNotFound(BridgeError):
    """``describe_flow`` 里 step 指向的步骤不在这条流程里。"""

    code = "STEP_NOT_FOUND"


class ContextMissing(BridgeError):
    """入口上下文缺少角色名等必要信息：拒绝落桶，不回填 unknown 占位。"""

    code = "CONTEXT_MISSING"


class FlowInFlight(BridgeError):
    """同一 (角色, 流程) 已有一轮在执行：直接返回，不排队、不重复跑。"""

    code = "FLOW_IN_FLIGHT"


class DraftInvalid(BridgeError):
    """AI 起草的流程草稿不合规（字段/引用/超时/类型不通过）。"""

    code = "DRAFT_INVALID"


class DraftNotFound(BridgeError):
    """保存时找不到对应的暂存草稿：还没起草，或草稿已被清掉。"""

    code = "DRAFT_NOT_FOUND"


class FlowExists(BridgeError):
    """同名流程已存在，且未带确认覆盖标志。"""

    code = "FLOW_EXISTS"


class FlowWriteFailed(BridgeError):
    """草稿落盘失败（读现有表、序列化或写文件出错）。"""

    code = "FLOW_WRITE_FAILED"


class DeleteConfirmRequired(BridgeError):
    """删除一条流程前未显式确认：拒绝删除，避免误删。"""

    code = "DELETE_CONFIRM_REQUIRED"