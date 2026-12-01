"""消费进度领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用。

最后序号只是一条进度登记，不能代替逐编号结项。按节点和连续区间查积压请用
`GET /api/cursor/backlog`（或 `/api/dispatch/backlog/query`），返回的凭证可继续
翻页、追溯迟到回执，并带入 `/api/dispatch/replay/approvals` 核准重放。
"""
from __future__ import annotations

from app.services.base import BaseModuleService


class CursorService(BaseModuleService):
    MODULE = "cursor"
    ENTITY = "消费进度"
    OPERATION_TERM = "登记进度"
    ACTION_HOLD = None
    LIST_FIELDS = ["最后序号", "节点名称", "确认时刻", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["最后序号", "节点名称", "确认时刻"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"登记进度": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def domain_snapshot(self) -> dict:
        snapshot = super().domain_snapshot()
        snapshot["backlog_hint"] = "按节点与连续区间查询待补，最后序号不代表已全部结项"
        return snapshot

