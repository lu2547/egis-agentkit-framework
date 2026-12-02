"""将聊天草稿保存为带有固定资源绑定的私有专家。"""

import json
from typing import Annotated, Literal
from uuid import NAMESPACE_URL, uuid5

from pydantic import Field, StringConstraints, field_validator

from egis_agentkit.errors import Conflict
from egis_agentkit.service.agent._agent_manager import AgentManager
from egis_agentkit.storage.model import AgentDefinition
from egis_agentkit.storage.model._base import Model
from egis_agentkit.storage.model._resource import ResourceRef


class ExpertBinding(ResourceRef):
    resource_type: Literal["skill", "mcp"]


class ExpertDraft(Model):
    display_name: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)
    ]
    description: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)
    ]
    system_prompt: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=64000)
    ]
    starter_prompt: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)
    ]
    bindings: list[ExpertBinding] = Field(max_length=100)

    @field_validator("bindings")
    @classmethod
    def unique_resources(cls, value):
        if len({(ref.resource_type, ref.resource_id) for ref in value}) != len(value):
            raise ValueError("每个 Skill 或 MCP 只能选择一次")
        return value


async def pending_expert_connectors(resources, user, bindings):
    pending = []
    for binding in bindings:
        if binding.resource_type == "mcp":
            card = await resources.detail(user, "mcp", binding.resource_id)
            if not card["is_authorized"]:
                pending.append(card["display_name"])
    return pending


async def save_expert_draft(resources, user, session_id, confirmation_id, draft):
    # Workers can replay a reply after saving its definition but before sending
    # the tool result. The user's next turn can intentionally create another.
    request = json.dumps([user.user_id, session_id, confirmation_id])
    identifier = uuid5(NAMESPACE_URL, f"egis-agentkit:chat-expert:{request}").hex
    definition = AgentDefinition(
        id=identifier,
        agent_name=f"expert-{identifier}",
        agent_display_name=draft.display_name,
        owner_id=user.user_id,
        payload={
            "description": draft.description,
            "system_prompt": draft.system_prompt,
            "starter_prompts": [draft.starter_prompt],
            "bindings": [ref.model_dump() for ref in draft.bindings],
        },
    )
    async with resources.storage.definition_write() as write:
        saved = await write.agents.get_locked_definition(identifier)
        if saved is None:
            manager = AgentManager(
                write, resources.policies, config_provider=resources.config
            )
            return await manager.add_definition(user, definition)
        if (
            saved["deleted_at"]
            or saved["owner_type"] != "user"
            or saved["owner_id"] != user.user_id
            or saved["agent_type"] != "expert"
        ):
            raise Conflict("这次创建对应的专家已无法使用")
        if (
            saved["agent_display_name"] != draft.display_name
            or saved["payload"] != definition.payload
        ):
            raise Conflict("这次创建已保存其他配置，请在「我的专家」中核对或编辑")
        return saved
