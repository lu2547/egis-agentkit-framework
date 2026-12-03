"""Role-specific defaults for the team messaging tool."""

from copy import deepcopy

from agentscope.app._tool import TeamSay


class WorkerTeamSay(TeamSay):
    description = (
        "完成任务时调用此工具向组长汇报。省略 to 或传 null 即发送给组长。"
        "需要和另一位成员协作时，在 to 中指定该成员的名称。"
    )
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
