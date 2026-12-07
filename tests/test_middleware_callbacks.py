from types import SimpleNamespace

import pytest
from agentscope.app._tool import TeamSay
from agentscope.app.middleware import TeamMemberLoopMiddleware
from agentscope.event import HintBlockEvent, ReplyEndEvent
from agentscope.permission import PermissionBehavior
from agentscope.skill import Skill
from agentscope.state import AgentState
from agentscope.tool import Read, ToolChoice, Toolkit
from runtime_helpers import model_request
from test_tool_loop import ScriptedModel, run

from egis_agentkit.bootstrap._middlewares import (
    build_team_prompt_middleware,
    build_tool_access_middleware,
)
from egis_agentkit.core.agent._invite_tool import ExpertInvite
from egis_agentkit.core.agent._runtime import AgentKitAgent
from egis_agentkit.errors import Forbidden
from egis_agentkit.middleware import (
    SkillBindingMiddleware,
    TeamPromptMiddleware,
    ToolAccessMiddleware,
)
from egis_agentkit.service.resource._skill_loader import LiveSkillLoader
from egis_agentkit.storage.model import User


@pytest.mark.asyncio
async def test_tool_access_checks_current_collaborator_grants(tmp_path):
    root = {"id": "personal"}
    collaborator = {"id": "borrowed"}
    user = User(user_id="alice", username="Alice")
    scope = SimpleNamespace(
        workdir=tmp_path / ".work",
        artifacts_dir=tmp_path / "artifacts",
        session_record=SimpleNamespace(team_id=None),
        root_definition=root,
        binding={
            "is_team": False,
            "collaboration": {"members": [{"native_agent_id": "borrowed"}]},
        },
        collaborator_definitions={"borrowed": collaborator},
    )

    class Permissions:
        async def require_execution(self, subject, snapshot, *, allow_pinned=False):
            assert subject is user
            if snapshot is collaborator:
                raise Forbidden("collaborator revoked")
            assert snapshot is root

    middleware = build_tool_access_middleware(user, scope, Permissions())

    async def native(**kwargs):
        pytest.fail("Revoked access must stop before native permission")

    result = await middleware.on_check_permission(
        None, {"tool": Read(model_input_types=[]), "tool_input": {}}, native
    )
    assert result.behavior == PermissionBehavior.DENY
    assert result.message == "collaborator revoked"


@pytest.mark.asyncio
async def test_team_prompt_reads_updated_roster():
    member = {
        "status": "pending",
        "native_agent_id": "123456789",
    }
    scope = SimpleNamespace(
        binding={"is_team": False, "collaboration": {"members": [member]}},
        collaborator_definitions={
            "123456789": {
                "agent_name": "writer",
                "agent_display_name": "写作专家",
                "payload": {"description": "编写年度报告"},
            }
        },
    )
    middleware = build_team_prompt_middleware(scope)

    request = await model_request(None, [middleware], [])
    assert request["messages"][0].get_text_content() == "system"
    member["status"] = "joined"
    request = await model_request(None, [middleware], [{"function": {"name": "TeamSay"}}])
    prompt = request["messages"][0].get_text_content()
    entry = next(line for line in prompt.splitlines() if "writer@12345678" in line)
    assert "写作专家" in entry and "编写年度报告" in entry
    assert "TeamSay" in prompt


@pytest.mark.asyncio
async def test_fixed_team_prompt_assigns_verified_experts_only_from_the_leader():
    leader = {
        "agent_type": "orchestrator",
        "agent_name": "coordinator",
        "agent_display_name": "主理人",
        "payload": {"description": "协调团队"},
    }
    writer = {
        "agent_type": "expert",
        "agent_name": "writer",
        "agent_display_name": "写作专家",
        "payload": {"description": "编写年度报告"},
    }
    scope = SimpleNamespace(
        binding={"is_team": True},
        definition=leader,
        member_definitions={"leader-id": leader, "writer-id": writer},
    )

    request = await model_request(
        None, [build_team_prompt_middleware(scope)], [{"function": {"name": "TeamSay"}}]
    )
    prompt = request["messages"][0].get_text_content()
    entry = next(line for line in prompt.splitlines() if "writer" in line)
    assert "写作专家" in entry and "编写年度报告" in entry
    assert "writer@" not in entry and "协调团队" not in prompt
    assert "TeamSay" in prompt and "汇总" in prompt

    writer["payload"]["description"] = "报告\n 写作  " + "长" * 2000
    request = await model_request(None, [build_team_prompt_middleware(scope)], [])
    prompt = request["messages"][0].get_text_content()
    entry = next(line for line in prompt.splitlines() if "writer" in line)
    assert "报告 写作" in entry and entry.endswith("…") and len(entry) < 200
    assert len(writer["payload"]["description"]) > 2000

    scope.definition = writer
    request = await model_request(
        None, [build_team_prompt_middleware(scope)], [{"function": {"name": "TeamSay"}}]
    )
    prompt = request["messages"][0].get_text_content()
    assert "汇报" in prompt and "组长" in prompt and "TeamSay" in prompt
    assert "不得创建或邀请" in prompt and "编写年度报告" not in prompt


@pytest.mark.parametrize(
    "say,invite", [(True, True), (True, False), (False, True), (False, False)]
)
async def test_team_guidance_uses_final_authorized_tools(say, invite):
    candidate = {
        "id": "candidate",
        "definition_type": "agent",
        "agent_display_name": "候选",
        "resource_view_type": "private",
        "resource_version": "1",
        "payload": {"description": "候选能力"},
    }
    toolkit = Toolkit(tools=[
        TeamSay(None, None, None, "alice", "leader", "agent"),
        ExpertInvite([candidate], None),
    ])
    agent = SimpleNamespace(state=AgentState(), toolkit=toolkit)
    allowed = {"TeamSay": say, "AgentInvite": invite}

    async def authorize(_agent, tools):
        return [tool for tool in tools if allowed.get(tool.name)]

    access = ToolAccessMiddleware(
        None, validate_access=None, may_send_team_message=lambda: True, authorize_tools=authorize,
    )
    team = TeamPromptMiddleware(invited_members=lambda: ["- `writer@abcdef12`（写作）"])
    request = await model_request(agent, [access, team], await agent.toolkit.get_tool_schemas())
    prompt = request["messages"][0].get_text_content()
    assert ("TeamSay" in prompt) == say
    assert ("AgentInvite" in prompt) == invite
    assert prompt.count("你是组长") == prompt.count("writer@abcdef12") == 1
    assert "候选能力" not in prompt
    for schema in request["tools"]:
        if schema["function"]["name"] == "TeamSay":
            assert "AgentCreate" not in schema["function"]["description"]
            assert "TeamCreate" not in schema["function"]["description"]


@pytest.mark.parametrize(
    "choice,say,invite",
    [
        (ToolChoice(mode="none"), False, False),
        (ToolChoice(mode="AgentInvite"), False, True),
        (ToolChoice(mode="auto", tools=["TeamSay"]), True, False),
    ],
)
async def test_team_guidance_respects_native_tool_choice(choice, say, invite):
    tools = [{"function": {"name": name}} for name in ("TeamSay", "AgentInvite")]
    team = TeamPromptMiddleware(invited_members=lambda: ["- `writer@abcdef12`（写作）"])
    request = await model_request(None, [team], tools, tool_choice=choice)
    prompt = request["messages"][0].get_text_content()
    assert ("TeamSay" in prompt) == say
    assert ("AgentInvite" in prompt) == invite
    assert "你是组长" in prompt


async def test_invitation_schema_drops_only_the_already_joined_candidate():
    candidates = [
        {
            "id": name,
            "definition_type": "agent",
            "agent_display_name": name,
            "resource_view_type": "private",
            "resource_version": "1",
            "payload": {"description": description},
        }
        for name, description in (("writer", "编写报告"), ("reviewer", "校对材料"))
    ]
    joined = set()
    tool = ExpertInvite(candidates, None, joined_targets=lambda: joined)
    agent = SimpleNamespace(state=AgentState(), toolkit=Toolkit(tools=[tool]))
    access = ToolAccessMiddleware(
        None, validate_access=None, may_send_team_message=lambda: True,
    )
    original = await agent.toolkit.get_tool_schemas()
    joined.add("writer:private")
    request = await model_request(agent, [access], original)
    (visible,) = request["tools"]
    function = visible["function"]
    assert function["parameters"]["properties"]["target"]["enum"] == ["reviewer:private"]
    assert "校对材料" in function["description"] and "编写报告" not in function["description"]
    assert "writer:private" in original[0]["function"]["parameters"]["properties"]["target"]["enum"]


async def test_worker_without_authorized_report_finishes_once_before_model_call():
    model = ScriptedModel([])
    toolkit = Toolkit(tools=[TeamSay(None, None, None, "alice", "worker", "agent")])

    async def deny(_agent, tools):
        return []

    agent = AgentKitAgent(
        name="writer", system_prompt="编写材料", model=model, toolkit=toolkit,
        middlewares=[
            TeamMemberLoopMiddleware("leader"),
            ToolAccessMiddleware(
                None, validate_access=None, may_send_team_message=lambda: True, authorize_tools=deny,
            ),
            TeamPromptMiddleware(fixed_member=True),
        ],
    )
    events = await run(agent)
    (end,) = [event for event in events if isinstance(event, ReplyEndEvent)]
    assert model.rounds == 0 and end.finished_reason == "error"
    assert end.error.type == "permission" and "TeamSay" in end.error.message
    assert not [event for event in events if isinstance(event, HintBlockEvent) and "TeamSay" in str(event)]


@pytest.mark.asyncio
async def test_native_skill_instructions_only_list_current_skills_and_their_metadata():
    toolkit = Toolkit()
    agent = SimpleNamespace(toolkit=toolkit, state=AgentState())
    skill = Skill("report-skill", "Compile an annual report.", "/skills/report", "", 0)
    middleware = SkillBindingMiddleware(None)

    viewer_schema = {"function": {"name": toolkit.builtin_skill_viewer.tool.name}}

    async def native(**kwargs):
        # Exercise the model request after AgentScope has built the native prompt.
        native_prompt = await toolkit.get_skill_instructions() or ""
        request = await model_request(agent, [middleware], [viewer_schema], native_prompt)
        yield request["messages"][0].get_text_content()

    (empty_prompt,) = [item async for item in middleware.on_reply(agent, {}, native)]
    assert "<agent-skills>" not in empty_prompt
    toolkit.tool_groups[0].skills_or_loaders = [skill]
    (prompt,) = [item async for item in middleware.on_reply(agent, {}, native)]
    assert prompt.count("report-skill") == prompt.count("Compile an annual report.") == 1
    assert "/skills/report" in prompt
    assert "点名" in prompt and "匹配" in prompt
    assert "Skill" in prompt and "读取" in prompt


@pytest.mark.asyncio
async def test_skill_binding_uses_the_injected_state_callback():
    scope = SimpleNamespace(binding={})
    loader = LiveSkillLoader(User(user_id="alice", username="Alice"), scope, object())
    middleware = SkillBindingMiddleware(loader, bind_state=loader.bind_state)
    state = AgentState()
    toolkit = Toolkit()
    agent = SimpleNamespace(state=state, toolkit=toolkit)

    async def native(**kwargs):
        pins = state.middle_context["egis_agentkit"]["activated_skills"]
        assert scope.binding["activated_skills"] is pins
        assert toolkit.tool_groups[0].skills_or_loaders == [loader]
        yield "native result"

    assert [item async for item in middleware.on_reply(agent, {}, native)] == [
        "native result"
    ]
