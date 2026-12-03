"""Observe native events without changing, restarting or consuming a business handler."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import aclosing, contextmanager, nullcontext

from agentscope.event import (
    ExternalExecutionResultEvent,
    HintBlockEvent,
    ReplyEndEvent,
    ReplyStartEvent,
    RequireExternalExecutionEvent,
    RequireUserConfirmEvent,
    ToolResultEndEvent,
)
from agentscope.message import HintBlock, Msg, TextBlock, ToolCallBlock, ToolResultBlock
from agentscope.middleware import MiddlewareBase
from agentscope.middleware._tracing import _trace as native
from agentscope.model import ChatModelBase
from agentscope.tool import ToolResponse
from agentscope.types import ErrorInfo
from opentelemetry import context, trace
from opentelemetry.trace import StatusCode

from egis_agentkit.client._tracing import observe


def _redact(value):
    if isinstance(value, list):
        return [_redact(item) for item in value]
    if isinstance(value, Msg) and any(
        isinstance(block, HintBlock) for block in value.content
    ):
        return value.model_copy(
            update={
                "content": [
                    TextBlock(text="[hint redacted]")
                    if isinstance(block, HintBlock)
                    else block
                    for block in value.content
                ]
            }
        )
    return value


def _start(agent, name, attributes):
    def start():
        return native._get_tracer().start_span(
            name,
            attributes={
                **native._get_common_attributes(agent.state.session_id),
                **attributes(),
            },
        )

    return observe(start, fallback=trace.INVALID_SPAN)


def _finish(span, outcome, error_type=None):
    if outcome is not None:
        observe(span.set_attribute, "egis.outcome", outcome)
    if error_type:
        observe(span.set_attribute, "error.type", error_type)
        observe(span.set_status, StatusCode.ERROR, error_type)
    elif outcome not in {"interrupted", "denied"}:
        observe(span.set_status, StatusCode.OK)
    observe(span.end)


@contextmanager
def _current(span):
    token = observe(lambda: context.attach(trace.set_span_in_context(span)))
    try:
        yield
    finally:
        if token is not None:
            observe(context.detach, token)


def _record_exception(span, exc):
    info = getattr(exc, "info", None)
    category = str(info.type) if isinstance(info, ErrorInfo) else type(exc).__name__
    finish_reason = getattr(exc, "finish_reason", None)
    if finish_reason in {"length", "repetition", "incomplete_stream"}:
        observe(
            span.set_attribute,
            "gen_ai.response.finish_reasons",
            json.dumps([finish_reason]),
        )
    return category


async def _stream(stream, span, record, summarize=None):
    """Attach only while advancing the handler, including if its consumer closes early."""
    outcome, error_type = None, None
    try:
        async with aclosing(stream) if hasattr(stream, "aclose") else nullcontext():
            while True:
                try:
                    with _current(span):
                        item = await anext(stream)
                except StopAsyncIteration:
                    break
                result = observe(record, item)
                if result:
                    new_outcome, new_error = result
                    if new_outcome != outcome or new_error != "ReplyError":
                        outcome, error_type = new_outcome, new_error
                yield item
            if summarize:
                summary = observe(summarize)
                if summary:
                    outcome, error_type = summary
    except (asyncio.CancelledError, GeneratorExit):
        outcome = "interrupted"
        raise
    except Exception as exc:
        outcome, error_type = (
            "error",
            observe(_record_exception, span, exc, fallback=type(exc).__name__),
        )
        raise
    finally:
        _finish(span, outcome, error_type)


class TracingMiddleware(MiddlewareBase):
    """Use AgentScope's GenAI attributes and its typed result/termination events."""

    async def on_reply(self, agent, input_kwargs, next_handler):
        def attrs():
            return native._get_agent_request_attributes(
                agent,
                {
                    **input_kwargs,
                    "inputs": _redact(input_kwargs.get("inputs")),
                },
            )

        span = _start(agent, f"invoke_agent {agent.name}", attrs)
        hint_ids = set()
        pending = {}

        def record(item):
            if isinstance(item, ReplyStartEvent):
                span.set_attribute(
                    native.SpanAttributes.AGENTSCOPE_REPLY_ID, item.reply_id
                )
            elif isinstance(
                item, (RequireUserConfirmEvent, RequireExternalExecutionEvent)
            ):
                key = (
                    native.SpanAttributes.AGENTSCOPE_HITL_PENDING_TOOLS
                    if isinstance(item, RequireUserConfirmEvent)
                    else native.SpanAttributes.AGENTSCOPE_EXTERNAL_EXECUTION_PENDING_TOOLS
                )
                pending.setdefault(key, []).extend(
                    tool.name for tool in item.tool_calls
                )
                span.set_attribute(key, json.dumps(pending[key], ensure_ascii=False))
            elif isinstance(item, HintBlockEvent):
                hint_ids.add(item.block_id)
                span.add_event(
                    "agentscope.hint",
                    {
                        "egis.hint.format": "text"
                        if isinstance(item.hint, str)
                        else "multimodal"
                    },
                )
                span.set_attribute("egis.hint.count", len(hint_ids))
            elif isinstance(item, Msg):
                hint_ids.update(b.id for b in item.content if isinstance(b, HintBlock))
                if hint_ids:
                    span.set_attribute("egis.hint.count", len(hint_ids))
                span.set_attributes(
                    native._get_agent_response_attributes(_redact(item))
                )
            if isinstance(item, (ReplyEndEvent, Msg)) and item.finished_reason:
                reason = str(item.finished_reason)
                error = str(item.error.type) if item.error else "ReplyError"
                return reason, error if reason == "error" else None
            return None

        external = input_kwargs.get("inputs")
        if isinstance(external, ExternalExecutionResultEvent):
            with _current(span):
                for result in external.execution_results:

                    def external_span():
                        tool = _start(
                            agent,
                            f"execute_tool {result.name}",
                            lambda: {
                                "gen_ai.operation.name": "execute_tool",
                                "gen_ai.tool.name": result.name,
                                "gen_ai.tool.call.id": result.id,
                                native.SpanAttributes.AGENTSCOPE_IS_EXTERNAL_EXECUTION: True,
                                **native._get_tool_response_attributes(result.output),
                            },
                        )
                        state = str(getattr(result, "state", "success"))
                        _finish(tool, state, "ToolError" if state == "error" else None)

                    observe(external_span)
        async with aclosing(
            _stream(next_handler(**input_kwargs), span, record)
        ) as events:
            async for event in events:
                yield event

    async def on_acting(self, agent, input_kwargs, next_handler):
        call = input_kwargs.get("tool_call")
        if not isinstance(call, ToolCallBlock):
            async for item in next_handler(**input_kwargs):
                yield item
            return
        span = _start(
            agent,
            f"execute_tool {call.name}",
            lambda: native._get_tool_request_attributes(agent.toolkit, call),
        )

        def record(item):
            if isinstance(item, (ToolResultEndEvent, ToolResultBlock, ToolResponse)):
                state = str(item.state)
                span.set_attributes(native._get_tool_response_attributes(item))
                return state, "ToolError" if state == "error" else None
            return None

        async with aclosing(
            _stream(next_handler(**input_kwargs), span, record)
        ) as events:
            async for event in events:
                yield event

    async def on_model_call(self, agent, input_kwargs, next_handler):
        model = input_kwargs.get("current_model")
        if not isinstance(model, ChatModelBase):
            return await next_handler(**input_kwargs)

        def attrs():
            kwargs = {**getattr(model, "generate_kwargs", {}), **input_kwargs}
            kwargs["messages"] = _redact(kwargs.get("messages"))
            return native._get_llm_request_attributes(model, kwargs)

        span = _start(agent, f"chat {model.model}", attrs)
        try:
            with _current(span):
                result = await next_handler(**input_kwargs)
        except asyncio.CancelledError:
            _finish(span, "interrupted")
            raise
        except Exception as exc:
            _finish(
                span,
                "error",
                observe(_record_exception, span, exc, fallback=type(exc).__name__),
            )
            raise

        def record(response):
            span.set_attributes(native._get_llm_response_attributes(response))
            reason = getattr(response, "finished_reason", None)
            return (str(reason), None) if reason else None

        if isinstance(result, AsyncIterator):
            last = None

            def remember(chunk):
                nonlocal last
                last = chunk

            return _stream(
                result,
                span,
                remember,
                lambda: record(last) if last is not None else None,
            )
        outcome = observe(record, result)
        _finish(span, outcome[0] if outcome else None)
        return result
