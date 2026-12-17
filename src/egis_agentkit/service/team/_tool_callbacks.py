"""为工具权限检查提供实时授权、协作资格和专家邀请回调。

核心能力
- tool_access_callbacks 组织权限校验和原生专家邀请，不创建中间件。
- team_prompt_arguments 从已校验的固定成员及临时成员构建提示词参数。
"""

from agentscope.app._tool._agent_invite import _display_name

from egis_agentkit.core.agent._invite_tool import ExpertInvite
from egis_agentkit.service._user import UserService
from egis_agentkit.service.team._candidates import ExpertCandidates
from egis_agentkit.service.team._collaboration import (
    assigned_collaborator,
    collaboration_allowed,
    collaborators,
    team_say_allowed,
)
from egis_agentkit.service.team._invitation import apply_invitations, invite_candidate
from egis_agentkit.service.team._skill_invitation import stage_skill_invitation


def tool_access_callbacks(user, scope, permissions, *, files=None):
    """生成每次工具调用使用的实时授权及专家协作回调。"""

    async def validate_access():
        await permissions.require_execution(
            user, scope.root_definition, allow_pinned=True
        )
        for definition in scope.collaborator_definitions.values():
            await permissions.require_execution(user, definition, allow_pinned=True)

    async def prepare_collaboration(agent, inputs):
        binding = agent.state.middle_context.get("egis_agentkit", {})
        assigned = assigned_collaborator(binding)
        if files is not None and not assigned:
            await stage_skill_invitation(
                user, scope, agent.state, inputs, permissions, files
            )
        native_create = None
        if binding.get("collaboration"):
            native_create = await agent.toolkit.get_tool("TeamCreate")
            if native_create is None and assigned and assigned["status"] == "joined":
                # 本轮开始后 TeamCreate 已卸载，继续使用同一团队的原生消息总线。
                native_create = await agent.toolkit.get_tool("TeamSay")
            await apply_invitations(
                user, scope, agent.state, native_create, inputs, permissions
            )
        if assigned or not collaboration_allowed(
            scope.session_record, scope.root_definition
        ):
            return None
        catalog = ExpertCandidates(permissions)

        def joined_targets():
            return {
                f"{member['definition_id']}:{member['resource_view_type']}"
                for member in collaborators(scope.binding)
                if member["status"] == "joined"
            }

        joined = joined_targets()
        candidates = [
            expert
            for expert in await catalog.resolve(user)
            if f"{expert['id']}:{expert['resource_view_type']}" not in joined
        ]
        if not candidates:
            return None
        if native_create is None:
            native_create = await agent.toolkit.get_tool("TeamCreate")
        if native_create is None:
            return None

        async def invite(reference, prompt):
            current_user = await UserService(permissions.storage).get(user.user_id)
            definition = await catalog.require(
                current_user,
                reference["definition_id"],
                reference["resource_view_type"],
                version=reference["resource_version"],
            )
            return await invite_candidate(
                current_user,
                scope,
                agent.state,
                native_create,
                definition,
                prompt,
                permissions,
            )

        return ExpertInvite(candidates, invite, joined_targets=joined_targets)

    def may_send_team_message():
        return team_say_allowed(scope.session_record, scope.binding)

    return validate_access, may_send_team_message, prepare_collaboration


def _roster_entry(definition, handle):
    display_name = definition["agent_display_name"]
    name = f"`{handle}`"
    if display_name != handle:
        name += f"（{display_name}）"
    description = " ".join((definition["payload"].get("description") or "").split())
    if len(description) > 160:
        description = description[:159] + "…"
    return f"- {name}：{description}" if description else f"- {name}"


def team_prompt_arguments(scope):
    """从当前已授权的定义读取成员简介，并保留原生 TeamSay 收件人名称。"""

    def assignee():
        member = assigned_collaborator(scope.binding)
        if member and member["status"] == "joined":
            definition = scope.collaborator_definitions[member["native_agent_id"]]
            return (
                member["display_name"],
                definition["agent_name"],
                member["worker_session_id"],
            )
        return None

    def invited_members():
        entries = []
        for member in collaborators(scope.binding):
            if member["status"] == "joined":
                native_id = member["native_agent_id"]
                definition = scope.collaborator_definitions[native_id]
                handle = _display_name(definition["agent_name"], native_id)
                entries.append(_roster_entry(definition, handle))
        return entries or None

    fixed_team = scope.binding.get("is_team")
    fixed_member = bool(fixed_team and scope.definition["agent_type"] != "orchestrator")
    fixed_members = None
    if fixed_team and not fixed_member:
        fixed_members = [
            _roster_entry(definition, definition["agent_name"])
            for definition in scope.member_definitions.values()
            if definition["agent_type"] != "orchestrator"
        ]
    return {
        "fixed_members": fixed_members,
        "fixed_member": fixed_member,
        "invited_member": bool(scope.binding.get("collaboration_parent_session_id")),
        "invited_members": invited_members,
        "assignee": assignee,
    }
