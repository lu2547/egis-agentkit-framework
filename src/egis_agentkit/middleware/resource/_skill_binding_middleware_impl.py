"""实现 MiddlewareBase，把会话的 Skill Loader 接入原生工具。"""

from collections.abc import Awaitable, Callable

from agentscope.middleware import MiddlewareBase
from agentscope.skill import SkillLoaderBase
from agentscope.state import AgentState

from egis_agentkit.core.agent._work_rules import append_system_section, callable_tool_names


class SkillBindingMiddleware(MiddlewareBase):
    """Bind the same loader used by access checks to the native Skill viewer."""

    def __init__(
        self,
        skills: SkillLoaderBase | None,
        *,
        bind_state: Callable[[AgentState], Awaitable[None]] | None = None,
    ):
        self.skills = skills
        self.bind_state = bind_state

    async def on_reply(self, agent, input_kwargs, next_handler):
        if self.bind_state is not None:
            await self.bind_state(agent.state)
        # The native prompt is composed before tool authorization.
        agent.toolkit.skill_instruction_template = ""
        agent.toolkit.builtin_skill_viewer.tool.description = "按名称读取技能的完整说明。"
        if self.skills is not None:
            agent.toolkit.tool_groups[0].skills_or_loaders = [self.skills]
        async for event in next_handler(**input_kwargs):
            yield event

    async def on_model_call(self, agent, input_kwargs, next_handler):
        viewer = agent.toolkit.builtin_skill_viewer.tool.name
        if viewer not in callable_tool_names(
            input_kwargs.get("tools"), input_kwargs.get("tool_choice")
        ):
            return await next_handler(**input_kwargs)
        skills = await agent.toolkit._get_available_skills(
            agent.state.tool_context.activated_groups
        )
        entries = [
            f"- {skill.name}：{skill.description}" + (f"（目录：{skill.dir}）" if skill.dir else "")
            for skill in skills.values()
        ]
        if not entries:
            return await next_handler(**input_kwargs)
        section = "\n".join([
            "<agent-skills>",
            f"用户点名技能或任务与技能描述匹配时，先用 {viewer} 读取完整说明，再按说明执行。",
            *entries,
            "</agent-skills>",
        ])
        return await next_handler(**{
            **input_kwargs,
            "messages": append_system_section(input_kwargs["messages"], section),
        })
