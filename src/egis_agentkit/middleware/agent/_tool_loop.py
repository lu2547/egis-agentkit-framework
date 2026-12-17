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
from agentscope.tool import (
    Bash,
    Edit,
    Grep,
    Read,
    TaskGet,
    TaskList,
    ToolResponse,
    Write,
)
from agentscope.types import ErrorInfo, ErrorType, ReplyFinishedReason

from egis_agentkit.client.nacos._settings import ToolLoopConfig
from egis_agentkit.core.agent._image_review import (
    PRESENTED_IMAGE,
    REPEATED_READS,
    has_new_review_note,
)
from egis_agentkit.core.agent._tool_progress import TOOL_LOOP_STATE as _STATE_KEY
from egis_agentkit.core.agent._work_rules import append_system_section

logger = logging.getLogger(__name__)
_RULES = {
    "empty_read": "连续读取同一来源但没有内容",
    "unchanged_write": "重复写入但文件内容没有变化",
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


# Only normalize numeric print ranges. Keep the whole upstream command or
# literal file name, including any search expression, in the source identity.
_SED_WINDOW = re.compile(
    r"sed\s+-n\s+(?:-e\s+)?"
    r"""(?P<quote>['"]?)\d+(?:,\d+)?p(?P=quote)"""
    r"""(?:\s+(?P<file>[\w./-]+|'[^'\n]+'|"[^"$\\\x60\n]+"))?"""
)


async def _read_source(tool, args, key, read_only):
    if isinstance(tool, Bash):
        command = args.get("command")
        if not isinstance(command, str):
            return None
        producer, pipe, tail = command.rpartition("|")
        if match := _SED_WINDOW.fullmatch(tail.strip()):
            path = match["file"]
            if path and not pipe:
                return _fingerprint(["sed", path])
            if (
                producer
                and not path
                and await tool.check_read_only({**args, "command": producer.strip()})
            ):
                return _fingerprint(["pipe", producer.strip()])
        return key if read_only else None
    if read_only and isinstance(tool, (Read, Grep)):
        source = {
            k: v for k, v in args.items() if k not in ("offset", "limit", "head_limit")
        }
        return _fingerprint([tool.name, source])
    return None


def _read_streak(history, source):
    """Count completed text reads in dispatch order, stopping at any progress."""
    if not source or not history or "empty" not in history[-1]:
        return 0
    last = history[-1]
    count = 0
    for row in reversed(history):
        if row.get("source") != source or row.get("empty") != last["empty"]:
            break
        if not last["empty"] and row["result"] != last["result"]:
            break
        count += 1
    return count


def _shell_streak(history, *, require_scan):
    if not history or "shell_result" not in history[-1]:
        return 0
    last = history[-1]
    return sum(
        1
        for _ in takewhile(
            lambda row: (
                row["key"] == last["key"]
                and row.get("shell_result") == last["shell_result"]
                and row.get("project_changed") is not True
                and (not require_scan or row.get("project_changed") is False)
            ),
            reversed(history),
        )
    )


def _unchanged_writes(history, key):
    if not history or history[-1]["key"] != key:
        return 0
    if history[-1].get("project_writer"):
        return _shell_streak(history, require_scan=True)
    return sum(
        1
        for _ in takewhile(
            lambda row: (
                row["key"] == key
                and row.get("unchanged_write")
                and not row.get("project_changed")
            ),
            reversed(history),
        )
    )


def _progress_hint(history, settings):
    last = history[-1]
    if "shell_result" in last:
        count = _shell_streak(history, require_scan=False)
        if count >= settings.same_result_warning_limit:
            return (
                f"同一命令连续 {count} 次返回相同结果，请先核实实际进展，避免重复执行。"
            )
        return None
    count = _read_streak(history, last.get("source"))
    threshold = (
        settings.empty_read_warning_limit
        if last.get("empty")
        else settings.same_result_warning_limit
    )
    if count >= threshold:
        result = "空读" if last["empty"] else "读到相同内容"
        return (
            f"同一来源已连续 {count} 次{result}。请停止重复读取或移动行号，"
            "根据已有内容继续任务，或改用其他来源核实。"
        )
    return None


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


def _decision(
    history, key, poll, settings, source=None
) -> tuple[str, int, bool] | None:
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

    if count := _read_streak(history, source):
        if history[-1]["empty"] and count >= settings.empty_read_limit:
            return "empty_read", count, True
        if count >= settings.repeat_limit:
            return "repeat_no_progress", count, True

    if (count := _unchanged_writes(history, key)) >= settings.unchanged_write_limit:
        return "unchanged_write", count, True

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
        not failed
        and (isinstance(tool, Edit) or isinstance(tool, Write) and args.get("content"))
        and response.metadata.get("diff") == ""
    )
    if unchanged_write:
        row["unchanged_write"] = True
    shell = isinstance(tool, Bash) and not read_only and not failed
    if read_only or shell or isinstance(tool, (TaskList, TaskGet)) or unchanged_write:
        blocks = [
            b.model_dump(mode="json", exclude={"id", "created_at", "finished_at"})
            for b in response.content
        ]
        metadata = response.model_dump(mode="json", include={"metadata"})["metadata"]
        row["shell_result" if shell else "result"] = _fingerprint(
            [response.state, blocks, metadata]
        )
        if (
            not failed
            and "source" in row
            and all(isinstance(b, TextBlock) for b in response.content)
        ):
            text = "".join(b.text for b in response.content).strip()
            row["empty"] = not text or (
                isinstance(tool, Grep)
                and text == f"No matches found for pattern: {args.get('pattern')}"
            )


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

    async def on_model_call(self, agent, input_kwargs, next_handler):
        # Keep hints out of the stored tool output and its fingerprint.
        state = agent.state.middle_context.get(_STATE_KEY)
        if (
            state
            and state["reply_id"] == agent.state.reply_id
            and state["history"]
            and not state.get("blocked_read")
            and not state.get("stop")
            and (hint := _progress_hint(state["history"], self.settings))
        ):
            input_kwargs = {
                **input_kwargs,
                "messages": append_system_section(input_kwargs["messages"], hint),
            }
        return await next_handler(**input_kwargs)

    async def on_acting(self, agent, input_kwargs, next_handler):
        call = input_kwargs["tool_call"]
        tool = await agent.toolkit.get_tool(call.name)
        args = _json_loads_with_repair(call.input, tool.input_schema if tool else None)
        # Bash's description is presentation text. Never strip application
        # arguments of the same name from other tools.
        key_args = args
        if isinstance(tool, Bash):
            key_args = {k: v for k, v in args.items() if k != "description"}
        key = _fingerprint([call.name, key_args])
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
                args = {**args, "command": match[1]}
                read_only = await tool.check_read_only(args)
        source = None if poll else await _read_source(tool, args, key, read_only)
        ctx = agent.state.middle_context
        state = ctx.get(_STATE_KEY)
        if state is None or state["reply_id"] != agent.state.reply_id:
            state = ctx[_STATE_KEY] = {"reply_id": agent.state.reply_id, "history": []}
        history = state["history"]
        # Admission and insertion contain no await. Concurrent results complete
        # their own row without rearranging dispatch order.
        decision = _decision(history, key, poll, self.settings, source)
        reply = agent.state.get_reply_message(agent.name)
        repeated = _repeated_image_reads(agent, reply, tool, self.settings.repeat_limit)
        if repeated and not (decision and decision[2]):
            decision = "image_review_no_progress", repeated, True
        row = {"key": key, "call_id": call.id}
        if source:
            row["source"] = source
        # Same output alone cannot prove a shell command has no side effects.
        # Carry evidence of a prior project write through a consecutive run.
        if (
            history
            and history[-1]["key"] == key
            and "shell_result" in history[-1]
            and (
                history[-1].get("project_changed") or history[-1].get("project_writer")
            )
        ):
            row["project_writer"] = True
        blocked_read = state.pop("blocked_read", None)
        if decision and "stop" not in state:
            detector, count, critical = decision
            event = {"detector": detector, "count": count, "tool": call.name}
            block_read = detector == "empty_read" and blocked_read != source
            warning_key = [detector, key]
            if critical or not any(r.get("warning") == warning_key for r in history):
                log_event = "tool_loop.stop" if critical else "tool_loop.warning"
                logger.warning(
                    "tool_loop.block" if block_read else log_event,
                    extra={
                        "context": {
                            **event,
                            "session_id": agent.state.session_id,
                            "reply_id": state["reply_id"],
                        }
                    },
                )
                row["warning"] = warning_key
            if block_read:
                # Suppress this path but give the model a chance to finish the
                # task. Repeating the blocked request trips the reply breaker.
                state["blocked_read"] = source
                yield ToolResponse(
                    id=call.id,
                    state=ToolResultState.ERROR,
                    content=[
                        TextBlock(
                            text=(
                                f"同一来源连续 {count} 次空读，已拦截本次读取。请换方法或使用已有结果，"
                                "立即重复该读取将结束本轮回复。"
                            )
                        )
                    ],
                    metadata={"tool_loop": event},
                )
                return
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
                    history,
                    row,
                    tool,
                    args,
                    read_only or bool(source),
                    agent,
                    target,
                    chunk,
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
