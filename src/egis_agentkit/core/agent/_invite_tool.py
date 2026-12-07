"""个人助理使用的受管专家邀请工具。"""

import json
from copy import deepcopy

from agentscope.message import TextBlock, ToolResultState
from agentscope.permission import PermissionBehavior, PermissionDecision
from agentscope.tool import ToolBase, ToolChunk

from egis_agentkit.errors import Forbidden, InvalidRequest
from egis_agentkit.storage.model._definition import build_definition_reference


class ExpertInvite(ToolBase):
    name = "AgentInvite"
    description = (
        "用户点名专家，或有需要专家独立完成的子任务时，按下列能力描述选择收件人并交办任务。"
    )
    is_concurrency_safe = False
    is_read_only = False

    def __init__(self, candidates, invite, *, joined_targets=None):
        super().__init__()
        self._options = []
        self._joined_targets = joined_targets
        self._candidates = {}
        for expert in candidates:
            reference = build_definition_reference(expert)
            target = f"{reference['definition_id']}:{reference['resource_view_type']}"
            self._candidates[target] = reference
            self._options.append(
                {
                    "target": target,
                    "name": expert["agent_display_name"],
                    "description": expert["payload"].get("description", ""),
                }
            )
        self.description = self._description_for(self._options)
        self.input_schema = {
            "type": "object",
            "properties": {
                "target": {"type": "string", "enum": list(self._candidates)},
                "prompt": {"type": "string", "minLength": 1},
            },
            "required": ["target", "prompt"],
            "additionalProperties": False,
        }
        self._invite = invite

    @classmethod
    def _description_for(cls, options):
        return f"{cls.description}\n{json.dumps(options, ensure_ascii=False)}"

    def model_schema(self, schema):
        """只展示尚未入团的候选，保留原调用契约以便重试已提交的邀请。"""
        if self._joined_targets is None:
            return schema
        joined = self._joined_targets()
        remaining = [option for option in self._options if option["target"] not in joined]
        if not remaining:
            return None
        if len(remaining) == len(self._options):
            return schema
        visible = deepcopy(schema)
        function = visible["function"]
        function["description"] = self._description_for(remaining)
        function["parameters"]["properties"]["target"]["enum"] = [
            option["target"] for option in remaining
        ]
        return visible

    async def check_permissions(self, tool_input, context):
        return PermissionDecision(
            behavior=PermissionBehavior.ALLOW,
            message="已通过候选专家授权检查",
        )

    async def call(self, *, target: str, prompt: str) -> ToolChunk:
        if target not in self._candidates:
            raise Forbidden("该专家不在本次自动邀请候选中")
        if not prompt.strip():
            raise InvalidRequest("请填写交给专家的任务")
        message = await self._invite(self._candidates[target], prompt)
        return ToolChunk(
            content=[TextBlock(text=message)],
            state=ToolResultState.SUCCESS,
        )
