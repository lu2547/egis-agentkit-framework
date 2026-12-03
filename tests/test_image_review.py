import json

import pytest
from agentscope.agent import ContextConfig
from agentscope.message import (
    AssistantMsg,
    Base64Source,
    DataBlock,
    TextBlock,
    ToolCallBlock,
    ToolResultBlock,
)

from egis_agentkit.core.agent._runtime import AgentKitAgent


def add_pages(reply, paths, *, revision="YQ=="):
    calls = []
    results = []
    for path in paths:
        call_id = f"c{len(reply.content) + len(calls)}"
        calls.append(
            ToolCallBlock(
                id=call_id, name="Read", input=json.dumps({"file_path": path})
            )
        )
        results.append(
            ToolResultBlock(
                id=call_id,
                name="Read",
                state="success",
                output=[
                    DataBlock(
                        name=path.rsplit("/", 1)[-1],
                        source=Base64Source(media_type="image/png", data=revision),
                    )
                ],
            )
        )
    reply.content.extend(calls + results)
    return results


def delivered(results):
    return [r for r in results if any(isinstance(b, DataBlock) for b in r.output)]


async def test_large_read_batch_advances_through_unseen_pages_and_keeps_review_notes():
    config = ContextConfig(max_image_num=2)
    agent = AgentKitAgent(
        name="reader", model=None, system_prompt="", context_config=config
    )
    reply = AssistantMsg(name="reader", id=agent.state.reply_id, content=[])
    agent.state.context.append(reply)
    paths = ["/deck-A/p1.png", "/deck-B/p1.png", "/deck-B/p2.png"]
    first = add_pages(reply, paths)
    await agent._limit_context_images(config)
    assert delivered(first) == first[:2]
    assert "尚未" in first[2].output[0].text and paths[2] in first[2].output[0].text
    reply.content.append(TextBlock(text="前两页已检查，第二页图例遮挡。"))
    second = add_pages(reply, paths)
    await agent._limit_context_images(config)
    assert delivered(second) == second[2:]
    assert any(isinstance(b, TextBlock) and "图例遮挡" in b.text for b in reply.content)
    assert "已" in second[0].output[0].text

    # An intentional single-page comparison and a changed same-name page remain readable.
    single = add_pages(reply, [paths[0]])
    await agent._limit_context_images(config)
    assert delivered(single) == single
    changed = add_pages(reply, paths, revision="Yg==")
    await agent._limit_context_images(config)
    assert delivered(changed) == changed[:2]


@pytest.mark.parametrize("mixed_batch", [False, True])
async def test_same_oversized_batch_can_finish_all_pages_through_native_reply(
    tmp_path, mixed_batch
):
    from agentscope.model import ChatResponse
    from agentscope.permission import PermissionMode
    from agentscope.tool import LocalBackend, Read, Toolkit
    from test_tool_loop import ScriptedModel, run

    from egis_agentkit.client.nacos._settings import AgentConfig
    from egis_agentkit.middleware.agent._tool_loop import ToolLoopMiddleware

    paths = [tmp_path / f"slide-{index}.png" for index in range(8)]
    for path in paths:
        path.write_bytes(path.name.encode())

    class ReviewModel(ScriptedModel):
        async def __call__(self, messages, tools=None, tool_choice=None):
            self.rounds += 1
            if self.rounds > (6 if mixed_batch else 4):
                return ChatResponse(is_last=True, content=[TextBlock(text="完成")])
            return ChatResponse(
                is_last=True,
                content=[
                    ToolCallBlock(
                        id=f"{self.rounds}-{i}",
                        name="Read",
                        input=json.dumps({"file_path": str(path)}),
                    )
                    for i, path in enumerate(paths if self.rounds == 6 else paths[:7])
                ],
            )

    agent = AgentKitAgent(
        name="reviewer",
        model=ReviewModel([]),
        system_prompt="test",
        toolkit=Toolkit(tools=[Read(backend=LocalBackend())]),
        context_config=ContextConfig(max_image_num=2),
        middlewares=[
            ToolLoopMiddleware(
                AgentConfig.model_validate({"toolLoop": {"repeatLimit": 3}}).tool_loop
            )
        ],
    )
    agent.state.permission_context.mode = PermissionMode.BYPASS
    assert (await run(agent))[-1].finished_reason == "completed"
    from egis_agentkit.core.agent._image_review import PRESENTED_IMAGE

    versions = {
        block.metadata[PRESENTED_IMAGE]["digest"]
        for message in agent.state.context
        for block in message.content
        if isinstance(block, ToolResultBlock) and PRESENTED_IMAGE in block.metadata
    }
    assert len(versions) == (8 if mixed_batch else 7)


async def test_nacos_can_lower_review_batch_without_raising_model_limit(tmp_path):
    from types import SimpleNamespace

    from test_app_http import app_snapshot

    from egis_agentkit.core.session._context import session_execution_context

    scope = SimpleNamespace(
        configuration=app_snapshot(tmp_path, agent={"imageReviewBatchSize": 1})
    )
    token = session_execution_context.set(scope)
    try:
        agent = AgentKitAgent(name="reader", model=None, system_prompt="")
    finally:
        session_execution_context.reset(token)
    reply = AssistantMsg(name="reader", id=agent.state.reply_id, content=[])
    agent.state.context.append(reply)
    pages = add_pages(reply, ["/slides/1.png", "/slides/2.png"])
    await agent._limit_context_images(agent.context_config)
    assert delivered(pages) == pages[:1]
