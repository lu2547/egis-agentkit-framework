import asyncio
import json

import httpx
import pytest
from agentscope.credential import OpenAICredential
from agentscope.event import ReplyEndEvent, TextBlockDeltaEvent
from agentscope.message import TextBlock, UserMsg
from agentscope.model import OpenAIChatModel

from egis_agentkit.core.agent._runtime import AgentKitAgent


class EventStream(httpx.AsyncByteStream):
    def __init__(self, events):
        self.events = events
        self.closed = False

    async def __aiter__(self):
        for event in self.events:
            if isinstance(event, Exception):
                raise event
            payload = "[DONE]" if event is None else json.dumps(event)
            yield f"data: {payload}\n\n".encode()

    async def aclose(self):
        self.closed = True


def delta(text=None, reason=None, **data):
    if text is not None:
        data["content"] = text
    return {
        "id": "fixture",
        "created": 0,
        "object": "chat.completion.chunk",
        "model": "offline",
        "choices": [{"index": 0, "delta": data, "finish_reason": reason}],
    }


def sse(*events):
    return httpx.Response(
        200, headers={"content-type": "text/event-stream"}, stream=EventStream(events)
    )


def plain(reason):
    return httpx.Response(
        200,
        json={
            "id": "fixture",
            "created": 0,
            "object": "chat.completion",
            "model": "offline",
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "正文"},
                    "finish_reason": reason,
                }
            ],
        },
    )


@pytest.fixture
async def gateway():
    clients = []

    def make(handler, *, stream=True):
        http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        clients.append(http)
        model = OpenAIChatModel(
            credential=OpenAICredential(
                api_key="fixture", base_url="https://offline.invalid/v1"
            ),
            model="offline",
            stream=stream,
            retry_delay=0,
            client_kwargs={"http_client": http},
        )
        return AgentKitAgent(name="tester", system_prompt="test", model=model)

    yield make
    await asyncio.gather(*(client.aclose() for client in clients))


async def reply(agent):
    return [
        evt
        async for evt in agent.reply_stream(
            UserMsg(name="u", content=[TextBlock(text="test")])
        )
    ]


@pytest.mark.parametrize("stream", [True, False])
async def test_length_preserves_text_and_ends_as_error(gateway, stream):
    agent = gateway(
        lambda _: sse(delta("正文", "length"), None) if stream else plain("length"),
        stream=stream,
    )
    events = await reply(agent)
    (end,) = [e for e in events if isinstance(e, ReplyEndEvent)]
    assert end.finished_reason == "error"
    assert end.error.type == "upstream" and "长度上限" in end.error.message
    assert (
        "".join(e.delta for e in events if isinstance(e, TextBlockDeltaEvent)) == "正文"
    )
    assert agent.state.get_reply_message(agent.name).get_text_content() == "正文"


@pytest.mark.parametrize("ending", [(), (httpx.ReadError("fixture"),)])
async def test_partial_stream_is_preserved_without_replay(gateway, ending):
    calls = []

    def handle(request):
        calls.append(request)
        return sse(delta("部分"), *ending)

    events = await reply(gateway(handle))
    assert len(calls) == 1
    assert [e.delta for e in events if isinstance(e, TextBlockDeltaEvent)] == ["部分"]
    (end,) = [e for e in events if isinstance(e, ReplyEndEvent)]
    assert end.error.type == "connection"


@pytest.mark.parametrize("first", [(), (httpx.ReadError("fixture"),)])
async def test_disconnect_before_output_retries_once(gateway, first):
    calls = []

    def handle(request):
        calls.append(request)
        return sse(*first) if len(calls) == 1 else sse(delta("成功", "stop"), None)

    events = await reply(gateway(handle))
    assert len(calls) == 2
    assert [e.delta for e in events if isinstance(e, TextBlockDeltaEvent)] == ["成功"]
    assert [e.finished_reason for e in events if isinstance(e, ReplyEndEvent)] == [
        "completed"
    ]


async def test_forbidden_logs_safe_request_id_without_replaying(gateway, caplog):
    calls = []

    def handle(request):
        calls.append(request)
        return httpx.Response(
            403,
            headers={"x-request-id": "safe-req-83"},
            json={
                "error": {"code": "denied", "message": "private-provider-prompt-123"}
            },
        )

    events = await reply(gateway(handle))
    assert len(calls) == 1
    assert [e.error.type for e in events if isinstance(e, ReplyEndEvent)] == [
        "permission"
    ]
    assert "private-provider-prompt-123" not in caplog.text
    assert any(
        getattr(r, "context", {}).get("provider_request_id") == "safe-req-83"
        for r in caplog.records
    )


@pytest.mark.parametrize("formatted", [False, True])
async def test_repeating_long_prose_stops_without_blocking_fenced_examples(
    gateway, formatted
):
    sentence = "这是正在生成的同一段分析，文本已经完整输出过多次且每次都完全相同，可以保留给读者查看。"
    chunks = [delta(sentence + "\n") for _ in range(24)]
    if formatted:
        chunks = [delta("```text\n"), *chunks, delta("```\n")]
    events = await reply(gateway(lambda _: sse(*chunks, delta(reason="stop"), None)))
    (end,) = [e for e in events if isinstance(e, ReplyEndEvent)]
    if formatted:
        assert end.finished_reason == "completed"
    else:
        assert end.finished_reason == "error" and "重复" in end.error.message
        assert len([e for e in events if isinstance(e, TextBlockDeltaEvent)]) < 24


async def test_fallback_is_used_only_if_primary_failed_before_output(gateway):
    primary_calls = []

    def broken(req):
        primary_calls.append(req)
        return sse(httpx.ReadError("fixture"))

    main = gateway(broken)
    secondary_calls = []

    def backup(req):
        secondary_calls.append(req)
        return sse(delta("备用", "stop"), None)

    main.model_config.fallback_model = gateway(backup).model
    events = await reply(main)
    assert len(primary_calls) == 2
    assert len(secondary_calls) == 1
    assert [e.delta for e in events if isinstance(e, TextBlockDeltaEvent)] == ["备用"]


async def test_incomplete_tool_is_never_scheduled(gateway):
    calls = []

    def handle(request):
        calls.append(request)
        tool = {
            "index": 0,
            "id": "partial-tool",
            "type": "function",
            "function": {"name": "Read", "arguments": '{"file_path":"'},
        }
        return sse(delta(reason="length", tool_calls=[tool]), None)

    agent = gateway(handle)
    events = await reply(agent)
    assert len(calls) == 1
    assert [e.error.type for e in events if isinstance(e, ReplyEndEvent)] == [
        "upstream"
    ]
    assert not agent.state.get_unfinished_tool_calls(agent.name)


async def test_rate_limit_budget_does_not_stack_native_retries(gateway):
    calls = []

    def handle(request):
        calls.append(request)
        return httpx.Response(
            429, json={"error": {"message": "fixture", "code": "rate_limit"}}
        )

    events = await reply(gateway(handle))
    assert len(calls) == 2
    assert [e.error.type for e in events if isinstance(e, ReplyEndEvent)] == [
        "rate_limit"
    ]


async def test_capture_length_when_network_drops_after_terminal_frame(gateway):
    agent = gateway(
        lambda _: sse(delta("正文", "length"), httpx.ReadError("late transport error"))
    )
    events = await reply(agent)
    assert [e.error.type for e in events if isinstance(e, ReplyEndEvent)] == [
        "upstream"
    ]


async def test_release_shared_gateway_permit_when_stream_closed(gateway):
    from egis_agentkit.client.nacos._settings import ModelGatewayConfig

    requests = []

    def handle(req):
        requests.append(req)
        return sse(delta("A"), delta(reason="stop"), None)

    first, second = (gateway(handle).model for _ in range(2))
    first.policy = second.policy = ModelGatewayConfig(max_concurrent_calls=1)
    messages = [UserMsg(name="u", content=[TextBlock(text="test")])]
    stream = await first(messages=messages)
    assert (await anext(stream)).content

    async def run_next():
        source = await second(messages=messages)
        return [chunk async for chunk in source]

    pending = asyncio.create_task(run_next())
    await asyncio.sleep(0)
    assert len(requests) == 1 and not pending.done()
    await stream.aclose()
    assert (await asyncio.wait_for(pending, 2))[-1].is_last
    assert len(requests) == 2


async def test_unconfigured_business_code_is_not_retried_on_403(gateway):
    calls = []

    def handle(request):
        calls.append(request)
        return httpx.Response(
            403, json={"error": {"message": "fixture", "code": "1100014"}}
        )

    events = await reply(gateway(handle))
    assert len(calls) == 1
    assert [e.error.type for e in events if isinstance(e, ReplyEndEvent)] == [
        "permission"
    ]


async def test_configured_gateway_code_maps_to_shared_rate_limit_budget(gateway):
    from egis_agentkit.client.nacos._settings import ModelGatewayConfig

    calls = []

    def handle(request):
        calls.append(request)
        return sse({"error": {"message": "fixture", "code": "1100014"}})

    agent = gateway(handle)
    agent.model.policy = ModelGatewayConfig(rate_limit_codes=["1100014"])
    events = await reply(agent)
    assert len(calls) == 2
    assert [e.error.type for e in events if isinstance(e, ReplyEndEvent)] == [
        "rate_limit"
    ]


async def test_shared_cooldown_applies_to_new_call_after_429(gateway):
    calls = []

    def handle(request):
        calls.append(asyncio.get_running_loop().time())
        if len(calls) == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "0.05"},
                json={"error": {"message": "fixture"}},
            )
        return sse(delta("好", "stop"), None)

    a, b = gateway(handle), gateway(handle)
    a.model.policy = a.model.policy.model_copy(update={"max_retries": 0})
    await reply(a)
    await reply(b)
    assert len(calls) == 2 and calls[1] - calls[0] >= 0.045


async def test_early_close_before_consumer_reads_does_not_hold_slot(gateway):
    seen = []

    def handle(req):
        response = sse(delta("好"), delta(reason="stop"), None)
        seen.append(response.stream)
        return response

    model = gateway(handle).model
    source = await model(messages=[UserMsg(name="u", content=[TextBlock(text="test")])])
    await source.aclose()
    assert seen[0].closed


async def test_truncated_tools_and_text_have_terminal_projection(gateway):
    from agentscope.event import TextBlockEndEvent, ToolResultEndEvent

    tool = {
        "index": 0,
        "id": "partial-tool",
        "type": "function",
        "function": {"name": "Read", "arguments": '{"file_path":"'},
    }
    events = await reply(
        gateway(
            lambda _: sse(
                delta("当前"), delta(reason="length", tool_calls=[tool]), None
            )
        )
    )
    assert [e.state for e in events if isinstance(e, ToolResultEndEvent)] == [
        "interrupted"
    ]
    assert len([e for e in events if isinstance(e, TextBlockEndEvent)]) == 1


async def test_one_oversized_repeating_delta_still_preserves_text(gateway):
    text = (
        "这是正在生成的同一段分析，文本已经完整输出过多次且每次都完全相同，可以保留给读者查看。"
        * 24
    )
    events = await reply(
        gateway(lambda _: sse(delta(text), delta(reason="stop"), None))
    )
    saved = "".join(e.delta for e in events if isinstance(e, TextBlockDeltaEvent))
    assert saved and text.startswith(saved) and len(saved) < len(text)
    assert [e.error.type for e in events if isinstance(e, ReplyEndEvent)] == [
        "upstream"
    ]


async def test_configurable_repetition_threshold_detects_split_english_periods(gateway):
    from egis_agentkit.client.nacos._settings import ModelGatewayConfig

    sentence = "The quarterly operating report contains identical language throughout the section."
    chunks = [delta(s) for _ in range(5) for s in (sentence[:-1], ". ")]
    agent = gateway(lambda _: sse(*chunks, delta(reason="stop"), None))
    agent.model.policy = ModelGatewayConfig.model_validate(
        {"repeatSentenceLimit": 3, "maxRetryAfterSeconds": 1}
    )
    events = await reply(agent)
    assert (
        "重复" in [e.error.message for e in events if isinstance(e, ReplyEndEvent)][0]
    )


@pytest.mark.parametrize("sentence,halt", [("已处理。", True), ("- 已处理。", False)])
async def test_short_chinese_sentences_protect_prose_and_preserve_lists(
    gateway, sentence, halt
):
    chunks = [delta(sentence + "\n") for _ in range(24)]
    events = await reply(gateway(lambda _: sse(*chunks, delta(reason="stop"), None)))
    (end,) = [e for e in events if isinstance(e, ReplyEndEvent)]
    if halt:
        assert end.finished_reason == "error" and "重复" in end.error.message
    else:
        assert end.finished_reason == "completed"


async def test_hot_capacity_update_uses_same_origin_pool(gateway):
    from egis_agentkit.client.nacos._settings import ModelGatewayConfig

    calls = []

    def handle(req):
        calls.append(req)
        return sse(delta("A"), delta(reason="stop"), None)

    first, next_model, old = [gateway(handle).model for _ in range(3)]
    for model in (first, old):
        model.policy = ModelGatewayConfig(max_concurrent_calls=1)
        model.policy_revision = 1
    next_model.policy = ModelGatewayConfig(max_concurrent_calls=2)
    next_model.policy_revision = 2
    messages = [UserMsg(name="u", content=[TextBlock(text="test")])]
    first_stream = await first(messages=messages)
    try:
        second = await asyncio.wait_for(next_model(messages=messages), 0.2)
        try:
            third = asyncio.create_task(old(messages=messages))
            await asyncio.sleep(0)
            assert len(calls) == 2 and not third.done()
        finally:
            await second.aclose()
        third_stream = await asyncio.wait_for(third, 0.2)
        await third_stream.aclose()
    finally:
        await first_stream.aclose()


async def test_non_stream_truncation_with_text_never_falls_through_to_backup(gateway):
    backup_calls = []

    def backup(req):
        backup_calls.append(req)
        return sse(delta("备用", "stop"), None)

    main = gateway(lambda req: plain("length"), stream=False)
    main.model_config.fallback_model = gateway(backup).model
    events = await reply(main)
    (end,) = [e for e in events if isinstance(e, ReplyEndEvent)]
    assert end.finished_reason == "error"
    assert end.error.type == "upstream" and not backup_calls


async def test_completion_usage_is_retained_in_truncated_stream_history(gateway):
    from agentscope.event import ModelCallEndEvent

    usage = {
        "id": "fixture",
        "object": "chat.completion.chunk",
        "created": 0,
        "model": "offline",
        "choices": [],
        "usage": {"prompt_tokens": 40, "completion_tokens": 12, "total_tokens": 52},
    }
    agent = gateway(lambda req: sse(delta("正文"), delta(reason="length"), usage, None))
    events = await reply(agent)
    (reported,) = [e for e in events if isinstance(e, ModelCallEndEvent)]
    assert (reported.input_tokens, reported.output_tokens) == (40, 12)
    assert reported.finished_reason == "interrupted"
    assert reported.model_dump(mode="json")["provider_finish_reason"] == "length"
