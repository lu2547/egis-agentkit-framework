"""Stop tool loops within a server-side AgentScope reply."""

import hashlib
import json
import logging
import re
from itertools import takewhile
from time import time

from agentscope._utils._common import _json_loads_with_repair
from agentscope.app._tool._team_tool_base import _TeamToolBase
from agentscope.event import ReplyEndEvent
from agentscope.message import (
    DataBlock,
    Msg,
    TextBlock,
    ToolResultBlock,
    ToolResultState,
)
from agentscope.middleware import MiddlewareBase
from agentscope.tool import Bash, Read, TaskGet, TaskList, ToolResponse, Write
from agentscope.types import ErrorInfo, ErrorType, ReplyFinishedReason

from egis_agentkit.client.nacos._settings import ToolLoopConfig
from egis_agentkit.core.agent._image_review import (
    PRESENTED_IMAGE,
    REPEATED_READS,
    has_new_review_note,
)

logger = logging.getLogger(__name__)
_STATE_KEY = "egis_tool_loop"
_RULES = {
    "image_review_no_progress": "持续重复读取本轮已返回且内容相同的图片",
    "terminal_error": "重复返回相同的终态错误",
    "repeat_no_progress": "连续返回相同结果",
    "poll_no_progress": "持续查询同一任务且进度未变",
    "ping_pong": "两个调用交替执行且结果未变",
}


def _fingerprint(value):
    encoded = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )
    return hashlib.sha256(encoded.encode()).hexdigest()


def _poll_progress(agent, tool, target, result):
    """Only a real progress field or a terminal status proves a stalled poll."""
    data = result.metadata
    if isinstance(tool, TaskGet):
        task = next(
            (t for t in agent.state.tasks_context.tasks if t.id == target), None
        )
        if task is None:
            return None
        data = {**task.metadata, "status": task.state}
    elif (
        not data
        and len(result.content) == 1
        and isinstance(result.content[0], TextBlock)
    ):
        try:
            data = json.loads(result.content[0].text)
        except ValueError:
            return None
    if not isinstance(data, dict):
        return None
    progress = {
        k: data[k] for k in ("progress", "cursor", "stage") if data.get(k) is not None
    }
    status = data.get("status")
    if not progress and not status:
        return None
    terminal = status in ("completed", "failed", "cancelled", "succeeded")
    return _fingerprint([status, progress]), bool(progress) or terminal


def _alternating(history, key):
    if not history or history[-1]["key"] == key:
        return []
    pair = (history[-1]["key"], key)
    tail = []
    for row in reversed(history):
        if not row.get("done") or row["key"] != pair[len(tail) % 2]:
            break
        tail.append(row)
    return tail


def _decision(history, key, poll, settings) -> tuple[str, int, bool] | None:
    """Return the detector name, completed call count and whether to stop."""
    matching = [row for row in reversed(history) if row["key"] == key]
    if matching and (code := matching[0].get("terminal")):
        count = sum(1 for _ in takewhile(lambda r: r.get("terminal") == code, matching))
        if count >= settings.terminal_error_limit:
            return "terminal_error", count, True

    if poll is not None:
        polls = [r for r in reversed(history) if r.get("poll") == poll]
        if polls and (progress := polls[0].get("progress")):
            streak = list(takewhile(lambda r: r.get("progress") == progress, polls))
            count = len(streak)
            observed = max(r["observed"] for r in streak) - min(
                r["since"] for r in streak
            )
            if (
                count >= settings.poll_limit
                and polls[0]["reliable"]
                and observed >= settings.poll_stall_seconds
            ):
                return "poll_no_progress", count, True
            if count >= settings.warning_limit:
                return "poll_no_progress", count, False
            return None

    if matching and (result := matching[0].get("result")):
        count = sum(
            1
            for _ in takewhile(
                lambda r: r["key"] == key and r.get("result") == result,
                reversed(history),
            )
        )
        if count >= settings.repeat_limit:
            return "repeat_no_progress", count, True

    tail = _alternating(history, key)
    if len(tail) >= settings.alternation_limit:
        window = tail[: settings.alternation_limit]
        if all(
            group[0].get("result")
            and all(r.get("result") == group[0]["result"] for r in group)
            for group in (window[::2], window[1::2])
        ):
            return "ping_pong", len(window), True
    if len(tail) >= max(2, settings.warning_limit):
        return "ping_pong", len(tail), False

    count = sum(1 for r in matching if r.get("done"))
    if count >= settings.warning_limit:
        return "generic_repeat", count, False
    return None


def _record_result(history, row, tool, args, read_only, agent, target, response):
    row["done"] = True
    failed = response.state == ToolResultState.ERROR
    if (
        isinstance(tool, Read)
        and failed
        and response.metadata.get("terminal_error_code") == "unsupported_binary"
    ):
        row["terminal"] = "unsupported_binary"

    if "poll" in row and not failed:
        if target is None:
            return
        evidence = _poll_progress(agent, tool, target, response)
        if evidence is None:
            return
        progress, reliable = evidence
        observed = time()
        row.update(
            progress=progress, reliable=reliable, observed=observed, since=observed
        )
        # Only earlier dispatched polls can extend this streak, even if their
        # responses arrived out of order. An unfinished poll breaks the chain.
        previous = None
        for earlier in history:
            if earlier is row:
                break
            if earlier.get("poll") == row["poll"]:
                previous = earlier
        if previous and previous.get("progress") == progress:
            row["since"] = min(observed, previous["since"])
        return

    # Write reports the actual before/after diff. An empty diff on a
    # nonempty write proves identical bytes; an empty file may be newly created.
    unchanged_write = (
        isinstance(tool, Write)
        and args.get("content")
        and response.metadata.get("diff") == ""
    )
    if read_only or isinstance(tool, (TaskList, TaskGet)) or unchanged_write:
        blocks = [
            b.model_dump(mode="json", exclude={"id", "created_at", "finished_at"})
            for b in response.content
        ]
        metadata = response.model_dump(mode="json", include={"metadata"})["metadata"]
        row["result"] = _fingerprint([response.state, blocks, metadata])


def _repeated_image_reads(agent, reply, tool, limit):
    if reply is None or not (count := reply.metadata.get(REPEATED_READS, 0)):
        return 0
    if not isinstance(tool, Read) or has_new_review_note(reply):
        reply.metadata[REPEATED_READS] = 0
        return 0
    if count < limit:
        return 0
    # A parallel batch may start with a familiar page and finish with new work.
    # Assess the whole proposal before stopping any member of the batch.
    known = {
        entry["path"]
        for block in reply.content
        if isinstance(block, ToolResultBlock)
        and isinstance(entry := block.metadata.get(PRESENTED_IMAGE), dict)
        and isinstance(entry.get("path"), str)
    }
    for call in agent.state.get_unfinished_tool_calls(agent.name):
        if (
            call.name != tool.name
            or _json_loads_with_repair(call.input, tool.input_schema).get("file_path")
            not in known
        ):
            reply.metadata[REPEATED_READS] = 0
            return 0
    return count


class ToolLoopMiddleware(MiddlewareBase):
    def __init__(self, settings: ToolLoopConfig):
        self.settings = settings

    async def on_acting(self, agent, input_kwargs, next_handler):
        call = input_kwargs["tool_call"]
        tool = await agent.toolkit.get_tool(call.name)
        args = _json_loads_with_repair(call.input, tool.input_schema if tool else None)
        key = _fingerprint([call.name, args])
        target_field = self.settings.poll_tools.get(call.name)
        target = args.get(target_field)
        poll = _fingerprint([call.name, target]) if target_field else None
        # Native team commands can send messages or change a roster despite
        # declaring themselves read-only for the permission engine.
        read_only = (
            tool is not None
            and not isinstance(tool, _TeamToolBase)
            and await tool.check_read_only(args)
        )
        # Discarding stderr does not change a probe's effect. Classify only for
        # loop evidence; authorization and execution still see the original command.
        if not read_only and isinstance(tool, Bash):
            command = args.get("command")
            if isinstance(command, str) and (
                match := re.fullmatch(r"(.+?)[ \t]+2>[ \t]*/dev/null[ \t]*", command)
            ):
                read_only = await tool.check_read_only({**args, "command": match[1]})
        ctx = agent.state.middle_context
        state = ctx.get(_STATE_KEY)
        if state is None or state["reply_id"] != agent.state.reply_id:
            state = ctx[_STATE_KEY] = {"reply_id": agent.state.reply_id, "history": []}
        history = state["history"]
        # Admission and insertion contain no await. Concurrent results complete
        # their own row without rearranging dispatch order.
        decision = _decision(history, key, poll, self.settings)
        reply = agent.state.get_reply_message(agent.name)
        repeated = _repeated_image_reads(agent, reply, tool, self.settings.repeat_limit)
        if repeated and not (decision and decision[2]):
            decision = "image_review_no_progress", repeated, True
        row = {"key": key, "call_id": call.id}
        if decision and "stop" not in state:
            detector, count, critical = decision
            event = {"detector": detector, "count": count, "tool": call.name}
            warning_key = [detector, key]
            if critical or not any(r.get("warning") == warning_key for r in history):
                logger.warning(
                    "tool_loop.stop" if critical else "tool_loop.warning",
                    extra={
                        "context": {
                            **event,
                            "session_id": agent.state.session_id,
                            "reply_id": state["reply_id"],
                        }
                    },
                )
                row["warning"] = warning_key
            if critical:
                state["stop"] = {
                    **event,
                    "message": (
                        f"工具 {call.name} {_RULES[detector]}（{count} 次），已停止本轮回复。"
                    ),
                }
        if stop := state.get("stop"):
            yield ToolResponse(
                id=call.id,
                state=ToolResultState.INTERRUPTED,
                content=[TextBlock(text=stop["message"])],
                metadata={"tool_loop": stop},
            )
            return

        if poll:
            row["poll"] = poll
        history.append(row)
        del history[: -self.settings.history_size]
        async for chunk in next_handler(**input_kwargs):
            if isinstance(chunk, ToolResponse) and chunk.state in (
                ToolResultState.SUCCESS,
                ToolResultState.ERROR,
            ):
                if (
                    repeated
                    and isinstance(tool, Read)
                    and not any(
                        isinstance(block, DataBlock)
                        and block.source.media_type.startswith("image/")
                        for block in chunk.content
                    )
                ):
                    reply.metadata[REPEATED_READS] = 0
                _record_result(
                    history, row, tool, args, read_only, agent, target, chunk
                )
            yield chunk

    async def on_reply(self, agent, input_kwargs, next_handler):
        async for event in next_handler(**input_kwargs):
            if isinstance(event, (Msg, ReplyEndEvent)):
                reply_id = event.id if isinstance(event, Msg) else event.reply_id
                state = agent.state.middle_context.get(_STATE_KEY)
                if state and state["reply_id"] == reply_id:
                    if stop := state.get("stop"):
                        update = {
                            "finished_reason": ReplyFinishedReason.ERROR,
                            "error": ErrorInfo(
                                type=ErrorType.INTERNAL, message=stop["message"]
                            ),
                        }
                        if isinstance(event, Msg):
                            update["content"] = [TextBlock(text=stop["message"])]
                        event = event.model_copy(update=update)
                    # An outer team middleware may consume an end event and
                    # continue the same reply. Only its final Msg closes history.
                    if isinstance(event, Msg) and event.finished_reason:
                        del agent.state.middle_context[_STATE_KEY]
            yield event
