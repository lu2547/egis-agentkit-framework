"""实现 MiddlewareBase，把当前团队角色和成员信息写入系统提示。"""

from collections.abc import Callable, Sequence

from agentscope.app.middleware import TeamMemberLoopMiddleware
from agentscope.middleware import MiddlewareBase
from agentscope.types import ErrorType

from egis_agentkit.client._model_gateway import ModelReplyFailure
from egis_agentkit.core.agent._work_rules import append_system_section, callable_tool_names


class TeamPromptMiddleware(MiddlewareBase):
    """Describe a verified roster without changing native membership."""

    def __init__(
        self,
        *,
        fixed_members: Sequence[str] | None = None,
        invited_member: bool = False,
        fixed_member: bool = False,
        invited_members: Callable[[], Sequence[str] | None] | None = None,
    ):
        self.fixed_members = fixed_members
        self.is_member = invited_member or fixed_member
        self.invited_members = invited_members

    def _instructions(self, tools):
        if self.is_member:
            role = "你是团队的专家成员。完成分配的任务，不得创建或邀请其他成员。"
            if "TeamSay" in tools:
                role += "用 TeamSay 向组长汇报结果。"
            return role

        members = self.fixed_members
        fixed = members is not None
        if not fixed:
            members = self.invited_members() if self.invited_members else None
            if not members:
                return ""
        role = "你是组长，负责汇总成员成果并答复用户。"
        if fixed:
            role += "这是固定专家团，不得创建或邀请新成员。"
        elif "AgentInvite" in tools:
            role += "可通过 AgentInvite 邀请已勾选的候选专家。"
        if "TeamSay" in tools:
            role += "按成员专长用 TeamSay 交办新任务或补充要求，to 填反引号内的完整名称。已交办的任务等待成员汇报。"
        return "\n".join([role, "已入团成员", *members])

    async def on_model_call(self, agent, input_kwargs, next_handler):
        schemas = input_kwargs.get("tools") or []
        if self.is_member and "TeamSay" not in callable_tool_names(schemas):
            # A worker whose last action already delivered its report may finish.
            for middleware in getattr(agent, "_reply_middlewares", ()):
                if (
                    isinstance(middleware, TeamMemberLoopMiddleware)
                    and not middleware._last_tool_call_reports_to_leader(agent)
                ):
                    raise ModelReplyFailure(
                        ErrorType.PERMISSION, "专家成员缺少本轮可用的 TeamSay，无法向组长汇报。"
                    )
        messages = input_kwargs.get("messages")
        if messages:
            callable_names = callable_tool_names(schemas, input_kwargs.get("tool_choice"))
            input_kwargs = {
                **input_kwargs,
                "messages": append_system_section(messages, self._instructions(callable_names)),
            }
        return await next_handler(**input_kwargs)
