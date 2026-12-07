"""Role-specific defaults for the team messaging tool."""

from copy import deepcopy

from agentscope.app._tool import TeamSay


TEAM_SAY_DESCRIPTION = "向团队成员发送协作消息。"


class WorkerTeamSay(TeamSay):
    description = TEAM_SAY_DESCRIPTION
    input_schema = deepcopy(TeamSay.input_schema)
    input_schema["properties"]["to"]["description"] = (
        "收件人的团队成员名称。省略或传 null 时仅发送给组长。"
    )

    def __init__(self, native: TeamSay, leader_name: str):
        self._native = native
        self._leader_name = leader_name

    async def __call__(self, content: str, to: str | None = None):
        return await self._native(
            content=content, to=self._leader_name if to is None else to
        )
