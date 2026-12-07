from types import SimpleNamespace

import pytest
from agentscope.message import SystemMsg, UserMsg
from agentscope.state import AgentState
from agentscope.tool import ToolChoice, Toolkit
from runtime_helpers import model_request

from egis_agentkit.client.nacos._settings import KnowledgeBaseToolConfig
from egis_agentkit.middleware import ToolAccessMiddleware
from egis_agentkit.tool._internet_search_tool import InternetSearch
from egis_agentkit.tool._knowledgebase_tool import KnowledgeBaseSearch


@pytest.fixture
def search_agent():
    search = KnowledgeBaseSearch(KnowledgeBaseToolConfig())
    return SimpleNamespace(toolkit=Toolkit(tools=[search]), state=AgentState())


@pytest.mark.parametrize("offered,allowed", [(True, True), (True, False), (False, True)])
async def test_rules_follow_final_model_tools_without_mutating_session(
    search_agent, offered, allowed
):
    async def authorize(_agent, tools):
        return tools if allowed else []

    async def capture(**kwargs):
        return kwargs

    access = ToolAccessMiddleware(
        None,
        validate_access=None,
        may_send_team_message=lambda: False,
        authorize_tools=authorize,
    )
    messages = [SystemMsg("system", "专家原有职责"), UserMsg("user", "请查资料")]
    tool_schemas = await search_agent.toolkit.get_tool_schemas([]) if offered else []
    for _ in range(2):
        request = await access.on_model_call(
            search_agent, {"messages": messages, "tools": tool_schemas}, capture
        )
        prompt = request["messages"][0].get_text_content()
        names = {schema["function"]["name"] for schema in request["tools"]}
        assert prompt.count("<rule>") == 1
        assert "专家原有职责" in prompt
        assert "本轮明确要求优先于已保存的个人偏好" in prompt
        assert ("主动调用知识搜索工具 KnowledgeBaseSearch" in prompt) == (offered and allowed)
        assert ("KnowledgeBaseSearch" in names) == (offered and allowed)
        assert request["messages"][1] is messages[1]
    assert messages[0].get_text_content() == "专家原有职责"


@pytest.mark.parametrize(
    "choice,can_search",
    [
        (ToolChoice(mode="none"), False),
        (ToolChoice(mode="required", tools=["Read"]), False),
        (ToolChoice(mode="KnowledgeBaseSearch"), True),
        (ToolChoice(mode="Read"), False),
        ({"mode": "auto", "tools": ["KnowledgeBaseSearch"]}, True),
    ],
)
async def test_rules_respect_sdk_tool_choice(search_agent, choice, can_search):
    access = ToolAccessMiddleware(
        None, validate_access=None, may_send_team_message=lambda: False
    )
    schemas = await search_agent.toolkit.get_tool_schemas([])
    request = await model_request(search_agent, [access], schemas, tool_choice=choice)
    prompt = request["messages"][0].get_text_content()
    assert ("主动调用知识搜索工具" in prompt) == can_search
    assert prompt.count("<rule>") == 1


@pytest.mark.parametrize("unified_search", [True, False])
async def test_unimplemented_internet_tool_does_not_compete_with_search(unified_search):
    tools = [InternetSearch()]
    if unified_search:
        tools.append(KnowledgeBaseSearch(KnowledgeBaseToolConfig()))
    agent = SimpleNamespace(toolkit=Toolkit(tools=tools), state=AgentState())
    access = ToolAccessMiddleware(
        None, validate_access=None, may_send_team_message=lambda: False
    )
    schemas = await agent.toolkit.get_tool_schemas([])
    request = await model_request(agent, [access], schemas)
    names = {schema["function"]["name"] for schema in request["tools"]}
    assert "InternetSearch" not in names
    assert ("KnowledgeBaseSearch" in names) == unified_search
