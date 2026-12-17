"""实现 MiddlewareBase，在工具展示及运行前检查本轮授权。"""

from __future__ import annotations

from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Awaitable, Callable, Mapping, Protocol

from agentscope.app._tool import TeamSay
from agentscope.event import HintBlockEvent
from agentscope.message import UserMsg
from agentscope.middleware import MiddlewareBase
from agentscope.permission import PermissionBehavior, PermissionDecision

from egis_agentkit.core.agent._invite_tool import ExpertInvite
from egis_agentkit.core.agent._work_rules import with_work_rules
from egis_agentkit.errors import AgentKitError, Forbidden
from egis_agentkit.tool._internet_search_tool import InternetSearch
from egis_agentkit.tool._team_say import TEAM_SAY_DESCRIPTION

if TYPE_CHECKING:
    from agentscope.agent import Agent
    from agentscope.skill import Skill
    from agentscope.state import AgentState

_NATIVE_SCHEDULE_GROUP = "schedule_tools"

DYNAMIC_TOOLS = [
    "TeamCreate",
    "AgentCreate",
    "AgentInvite",
    "TeamDelete",
    "ScheduleCreate",
    "ScheduleDelete",
]


class ToolPaths(Protocol):
    """工具策略所需的工作与交付目录，由调用方提供。"""

    @property
    def workdir(self) -> Path | PurePosixPath: ...

    @property
    def artifacts_dir(self) -> Path | PurePosixPath: ...


class SkillAccess(Protocol):
    @property
    def loaded(self) -> Mapping[str, Skill]: ...

    async def bind_state(self, state: AgentState) -> None: ...

    async def refresh_access(self) -> None: ...

    async def activate(self, name: str) -> None: ...


class ToolAccessMiddleware(MiddlewareBase):
    """Enforce enterprise eligibility, then defer to native tool permissions."""

    def __init__(
        self,
        scope: ToolPaths,
        *,
        validate_access: Callable[[], Awaitable[None]],
        may_send_team_message: Callable[[], bool],
        prepare_collaboration: Callable[[Agent, object], Awaitable[ExpertInvite | None]]
        | None = None,
        skills: SkillAccess | None = None,
        authorize_tool: Callable[..., Awaitable[None]] | None = None,
        authorize_tools: Callable[..., Awaitable[list]] | None = None,
        resolve_sandbox_path: Callable[[str], Awaitable[PurePosixPath]] | None = None,
    ):
        self.scope = scope
        self.validate_access = validate_access
        self.may_send_team_message = may_send_team_message
        self.prepare_collaboration = prepare_collaboration
        self.skills = skills
        self.authorize_tool = authorize_tool
        self.authorize_tools = authorize_tools
        self.resolve_sandbox_path = resolve_sandbox_path

    async def on_reply(self, agent, input_kwargs, next_handler):
        groups = agent.toolkit.tool_groups
        if any(group.name == _NATIVE_SCHEDULE_GROUP for group in groups):
            # ResetTools keeps the original list, so remove the old group in place.
            groups[:] = [
                group for group in groups if group.name != _NATIVE_SCHEDULE_GROUP
            ]
            active = agent.state.tool_context.activated_groups
            active[:] = [name for name in active if name != _NATIVE_SCHEDULE_GROUP]

        invite = None
        assigned = False
        if self.prepare_collaboration is not None:
            binding = agent.state.middle_context.get("egis_agentkit", {})
            assigned = bool(binding.get("collaboration", {}).get("assignee"))
            inputs = input_kwargs.get("inputs")
            if assigned and inputs:
                await self._require_team_say(agent)
            invite = await self.prepare_collaboration(agent, inputs)
        disabled = list(DYNAMIC_TOOLS)
        if invite is None and not self.may_send_team_message():
            disabled.append("TeamSay")
        candidates = [
            tool for group in groups for tool in group.tools if tool.name not in disabled
        ]
        allowed = await self._authorized_ids(
            agent, [invite, *candidates] if invite is not None else candidates
        )
        if invite is not None and id(invite) not in allowed:
            invite = None
            if not self.may_send_team_message():
                disabled.append("TeamSay")
        disabled.extend(tool.name for tool in candidates if id(tool) not in allowed)
        await agent.toolkit.remove_tool(disabled)
        if invite is not None:
            await agent.toolkit.add_tool(invite)
        async for event in next_handler(**input_kwargs):
            # 原生运行中追加的用户要求只经过 Steering，不会再触发 on_reply。
            if (
                isinstance(event, HintBlockEvent)
                and event.source == "chat_input_steering"
                and assigned
            ):
                await self._require_team_say(agent)
                await self.prepare_collaboration(
                    agent, UserMsg(id=event.block_id, name="user", content=event.hint)
                )
            yield event

    async def _require_team_say(self, agent):
        # 指定专家的投递发生在模型工具筛选前，必须先检查当前登记和授权。
        tool = await agent.toolkit.get_tool("TeamSay")
        if type(tool) is not TeamSay or id(tool) not in await self._authorized_ids(
            agent, [tool]
        ):
            raise Forbidden("当前会话无法使用 TeamSay 向指定专家发送任务")

    async def on_model_call(self, agent, input_kwargs, next_handler):
        request = dict(input_kwargs)
        tools = request.get("tools")
        if tools:
            tools = await self._authorized_schemas(agent, tools)
            request["tools"] = tools
        messages = request.get("messages")
        if messages and messages[0].role == "system":
            request["messages"] = with_work_rules(
                messages, tools or [], request.get("tool_choice")
            )
        return await next_handler(**request)

    async def _authorized_schemas(self, agent, schemas):
        # Native toolkit adds certain tools while preparing model input, after
        # on_reply. Check those and active MCP tools against the same policy.
        selected = await agent.toolkit._get_available_tools(
            agent.state.tool_context.activated_groups
        )
        candidates = []
        for schema in schemas:
            registered = selected.get(schema.get("function", {}).get("name"))
            if registered is None or self._team_restricted(registered.tool):
                continue
            # The optional legacy entry returns only “待实现”; offer real search providers.
            if type(registered.tool) is InternetSearch:
                continue
            if type(registered.tool) is ExpertInvite:
                schema = registered.tool.model_schema(schema)
                if schema is None:
                    continue
            elif type(registered.tool) is TeamSay:
                # Native leader instructions refer to unavailable team-creation tools.
                schema = {
                    **schema,
                    "function": {**schema["function"], "description": TEAM_SAY_DESCRIPTION},
                }
            candidates.append((schema, registered.tool))
        allowed = await self._authorized_ids(agent, [tool for _, tool in candidates])
        return [schema for schema, tool in candidates if id(tool) in allowed]

    async def _authorized_ids(self, agent, tools):
        if self.authorize_tools is not None:
            return {id(tool) for tool in await self.authorize_tools(agent, tools)}
        allowed = set()
        for tool in tools:
            try:
                if self.authorize_tool is not None:
                    await self.authorize_tool(agent, tool)
            except AgentKitError:
                continue
            allowed.add(id(tool))
        return allowed

    def _team_restricted(self, tool):
        name = tool.name
        return (
            (name in DYNAMIC_TOOLS and type(tool) is not ExpertInvite)
            or name == "TeamSay"
            and not self.may_send_team_message()
        )

    async def _check_file_path(self, name, data):
        search = name in ("Glob", "Grep")
        read_only = search or name == "Read"
        if self.resolve_sandbox_path is None:
            value = data.get("file_path") or data.get("path")
        else:
            value = data.get("path" if search else "file_path")
        if search and not value:
            value = "."
        if not value:
            return

        roots = [self.scope.workdir, self.scope.artifacts_dir]
        if read_only:
            # Uploads belong to the project, not the session.
            roots.append(getattr(self.scope, "project_dir", self.scope.workdir.parent))
        skills = self.skills.loaded.values() if read_only and self.skills else ()
        if self.resolve_sandbox_path is None:
            candidate = Path(value).resolve()
            allowed = [root.resolve() for root in roots]
            allowed.extend(
                Path(skill.dir)
                for skill in skills
                if Path(skill.dir).resolve() == Path(skill.dir)
            )
        else:
            candidate = await self.resolve_sandbox_path(value)
            allowed = [PurePosixPath(root) for root in roots]
            allowed.extend(PurePosixPath(skill.dir) for skill in skills)
        if not any(candidate.is_relative_to(root) for root in allowed):
            raise Forbidden(
                "文件不在当前任务或已激活技能的范围内，请先通过 Skill 工具激活所需技能"
            )

    async def on_check_permission(self, agent, input_kwargs, next_handler):
        tool = input_kwargs["tool"]
        try:
            await self.validate_access()
            if self._team_restricted(tool):
                raise Forbidden("当前角色不能动态创建或调整专家团")
            if self.skills is not None:
                await self.skills.bind_state(agent.state)
                await self.skills.refresh_access()
            data = input_kwargs["tool_input"]
            if self.authorize_tool is not None:
                await self.authorize_tool(agent, tool, data)
            if tool.name in ("Read", "Write", "Edit", "Glob", "Grep"):
                await self._check_file_path(tool.name, data)
            # Native ASK/DENY must not activate a skill. A confirmed retry also
            # traverses this middleware and activates only after native ALLOW.
            decision = await next_handler(**input_kwargs)
            if (
                tool.name == "Skill"
                and self.skills is not None
                and decision.behavior == PermissionBehavior.ALLOW
            ):
                await self.skills.activate(input_kwargs["tool_input"]["skill"])
            return decision
        except AgentKitError as exc:
            return PermissionDecision(PermissionBehavior.DENY, str(exc))
