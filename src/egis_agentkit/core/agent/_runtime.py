"""AgentKit runtime defaults for time and team reporting."""

from agentscope.agent import Agent, InjectionConfig
from agentscope.app._tool import TeamSay
from agentscope.app.middleware import TeamMemberLoopMiddleware

from egis_agentkit.tool._team_say import WorkerTeamSay

DEFAULT_TIMEZONE = "Asia/Shanghai"


class AgentKitAgent(Agent):
    """Bind the runtime clock and the worker's reporting destination at assembly."""

    def __init__(
        self, *args, injection_config: InjectionConfig | None = None, **kwargs
    ):
        if injection_config is None:
            # Adding the offset also refreshes timestamps from older UTC contexts.
            injection_config = InjectionConfig(
                timezone=DEFAULT_TIMEZONE,
                time_format="%Y-%m-%dT%H:%M:%S%z",
            )
        super().__init__(*args, injection_config=injection_config, **kwargs)
        # The SDK installs this middleware only on workers, with the resolved leader.
        for middleware in self._reply_middlewares:
            if isinstance(middleware, TeamMemberLoopMiddleware):
                for group in self.toolkit.tool_groups:
                    for index, tool in enumerate(group.tools):
                        if type(tool) is TeamSay:
                            group.tools[index] = WorkerTeamSay(
                                tool, middleware._leader_name
                            )
                break
