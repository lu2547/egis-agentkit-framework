"""用户在对话中确认的专家应当私有、可试用，并能安全重试。"""

import asyncio
import json
import re
from urllib.parse import parse_qs, urlsplit

import pytest
from pydantic import ValidationError
from test_domain import identities

from egis_agentkit.core.agent._expert_assistant import EXPERT_ASSISTANT_ID
from egis_agentkit.errors import AgentKitError, Conflict
from egis_agentkit.service.agent._agent_manager import AgentManager
from egis_agentkit.service.agent._expert_creation import ExpertDraft, save_expert_draft
from egis_agentkit.service.resource._catalog import ResourceService

DRAFT = {
    "display_name": "周报助手",
    "description": "为项目经理整理周进展。",
    "system_prompt": "按项目汇总本周完成事项、风险与下一步。",
    "starter_prompt": "请整理 A & B（周报）",
    "bindings": [],
}


async def test_confirmed_draft_is_saved_once_and_opens_exact_private_expert(
    storage, tmp_path
):
    _, _, alice, bob = await identities(storage)
    resources = ResourceService(storage, tmp_path)
    draft = ExpertDraft.model_validate(DRAFT)
    first, retry = await asyncio.gather(
        save_expert_draft(resources, alice, "session", "confirmation", draft),
        save_expert_draft(resources, alice, "session", "confirmation", draft),
    )
    assert first["id"] == retry["id"]
    changed = draft.model_copy(update={"display_name": "另一个名字"})
    with pytest.raises(Conflict):
        await save_expert_draft(resources, alice, "session", "confirmation", changed)
    manager = AgentManager(storage)
    (mine,) = (await manager.page_definitions(alice, catalog=True, mine=True))["items"]
    assert mine["id"] == first["id"]
    saved = await manager.get_definition(alice, mine["id"], "private", version="1")
    assert saved["owner_id"] == alice.user_id and saved["agent_type"] == "expert"
    assert saved["payload"]["system_prompt"] == DRAFT["system_prompt"]
    assert saved["payload"]["starter_prompts"] == [DRAFT["starter_prompt"]]
    assert (await manager.page_definitions(bob, catalog=True, mine=True))["items"] == []


@pytest.mark.parametrize(
    "binding",
    [
        {
            "resource_type": "skill",
            "resource_id": "not-granted",
            "resource_version": "1.0",
            "resource_view_type": "private",
        },
        {
            "resource_type": "tool",
            "resource_id": "CreatePersonalExpert",
            "resource_version": "1.0.0",
        },
    ],
)
async def test_invalid_binding_leaves_no_partial_expert_or_trial_link(
    storage, tmp_path, binding
):
    _, _, alice, _ = await identities(storage)
    resources = ResourceService(storage, tmp_path)
    with pytest.raises((ValidationError, AgentKitError)):
        draft = ExpertDraft.model_validate({**DRAFT, "bindings": [binding]})
        await save_expert_draft(resources, alice, "session", "confirmation", draft)
    assert (
        await AgentManager(storage).page_definitions(alice, catalog=True, mine=True)
    )["items"] == []


async def test_chat_tools_search_then_create_and_start_trial(
    storage, tmp_path, monkeypatch
):
    from agentscope.app._service import _chat
    from agentscope.formatter import OpenAIChatFormatter
    from agentscope.message import TextBlock, ToolCallBlock, UserMsg
    from agentscope.model import ChatModelBase, ChatResponse
    from egis_agentkit_app.bootstrap import build_app
    from runtime_helpers import stub_sandbox_provider
    from test_app_http import Config, app_snapshot

    from egis_agentkit.client.nacos import NacosBootstrap, NacosClient

    stub_sandbox_provider(monkeypatch)
    monkeypatch.setenv(
        "TEST_DOWNLOAD", "download-secret-with-more-than-thirty-two-bytes"
    )
    monkeypatch.setenv("TEST_MODEL_KEY", "test-only")
    _, _, alice, _ = await identities(storage)
    script = iter(
        [
            ToolCallBlock(
                id="search-skills",
                name="SearchExpertResources",
                input='{"kind":"skill"}',
            ),
            ToolCallBlock(
                id="search-mcp", name="SearchExpertResources", input='{"kind":"mcp"}'
            ),
            ToolCallBlock(id="early-save", name="CreatePersonalExpert", input="{}"),
            ToolCallBlock(
                id="prepare", name="PrepareExpertDraft", input=json.dumps(DRAFT)
            ),
            "show-preview",
            ToolCallBlock(id="save-expert", name="CreatePersonalExpert", input="{}"),
            TextBlock(text="已保存。"),
            TextBlock(text="请提供本周进展。"),
        ]
    )

    class ChatModel(ChatModelBase):
        formatter = OpenAIChatFormatter()

        async def __call__(self, messages, tools=None, tool_choice=None):
            block = next(script)
            if block == "show-preview":
                marker = re.search(r"草案编号 [0-9a-f]+", str(messages))
                assert marker, (
                    "PrepareExpertDraft must return a reference visible to the model"
                )
                block = TextBlock(text=f"周报助手，按项目列出本周进展。{marker[0]}")
            return ChatResponse(is_last=True, content=[block])

    async def get_model(*_):
        return ChatModel(None, "test", ChatModel.Parameters(), stream=False)

    monkeypatch.setattr(_chat, "get_model", get_model)
    async with NacosClient(NacosBootstrap(server_url="http://unused.test")) as nacos:
        app = await build_app(
            Config(app_snapshot(tmp_path)),
            nacos,
            engine=storage.engine,
            manage_logging=False,
        )
        async with app.router.lifespan_context(app):
            services = app.state.egis_services
            session = await services.sessions.add_session(
                alice, EXPERT_ASSISTANT_ID, "system", name="设计专家"
            )

            async def say(session, prompt):
                await app.state.chat_service.run(
                    alice.user_id,
                    session["session_id"],
                    session["agent_id"],
                    UserMsg(name="user", content=prompt),
                )
                return (
                    await storage.list_messages(alice.user_id, session["session_id"])
                )[0]

            await say(session, "帮我设计周报助手")
            assert (
                await services.agents.page_definitions(alice, catalog=True, mine=True)
            )["items"] == []
            messages = await say(session, "创建")
            results = [
                block for m in messages for block in m.get_content_blocks("tool_result")
            ]
            assert [r.state for r in results] == [
                "success",
                "success",
                "error",
                "success",
                "success",
            ]
            trial = results[-1].metadata["expert_trial"]
            url = urlsplit(
                results[-1]
                .output[0]
                .text.split("[试用这个专家](", 1)[1]
                .removesuffix(")")
            )
            assert url.path == f"/experts/try/{trial['definition_id']}"
            assert parse_qs(url.query) == {
                "version": ["1"],
                "prompt": [DRAFT["starter_prompt"]],
            }
            saved_session = await services.sessions.add_session(
                alice,
                trial["definition_id"],
                "private",
                resource_version=trial["resource_version"],
                name="试用专家",
            )
            messages = await say(saved_session, trial["prompt"])
            assert messages[-1].get_text_content() == "请提供本周进展。"
