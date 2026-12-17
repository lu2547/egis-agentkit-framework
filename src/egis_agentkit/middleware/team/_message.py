"""从 AgentScope 原生协作提示中提取消息正文。"""

import json
import re

from agentscope.event import HintBlockEvent
from agentscope.message import HintBlock

_TEAM_MESSAGE = re.compile(r'<team-message from="[^"]+">\n(.*)\n</team-message>$', re.S)
_TEAM_MESSAGE_LABELS = ("team", "team_message")


def _source(hint: HintBlock | HintBlockEvent) -> dict:
    try:
        source = json.loads(hint.source or "{}")
    except ValueError:
        return {}
    return source if isinstance(source, dict) else {}


def assigned_report_text(
    hint: HintBlockEvent, sender: str, worker_id: str
) -> str | None:
    """仅转达当前负责人的结果，兼容原生收件箱只提供成员名称的提示。"""
    source = _source(hint)
    if source.get("worker_session_id", worker_id) != worker_id:
        return None
    if source.get("sublabel") == sender and source.get("label") in _TEAM_MESSAGE_LABELS:
        return _team_body(hint)
    # 专家未能汇报时，原生 ChatService 发送系统提醒。
    if (
        source.get("label") != "System"
        or source.get("sublabel") != "Reminder"
        or not isinstance(hint.hint, str)
        or not hint.hint.startswith(f"<system-reminder>Team member {sender!r} ")
    ):
        return None
    if "was interrupted mid-task" in hint.hint:
        return "专家的任务已中断，未收到完整结果。"
    if "hit an error while running" in hint.hint:
        detail = hint.hint.partition("Error: ")[2].partition(
            " Judge from the error type"
        )[0]
        return "专家执行失败。" + detail.removesuffix("</system-reminder>")
    return None


def team_message_text(hint: HintBlock | HintBlockEvent) -> str | None:
    """识别 AgentInvite 和 TeamSay 写入 Inbox 的消息。"""
    if _source(hint).get("label") not in _TEAM_MESSAGE_LABELS:
        return None
    return _team_body(hint)


def _team_body(hint: HintBlock | HintBlockEvent) -> str | None:
    if not isinstance(hint.hint, str):
        return None
    match = _TEAM_MESSAGE.search(hint.hint)
    if match and match[1].strip():
        return match[1]
    return None
