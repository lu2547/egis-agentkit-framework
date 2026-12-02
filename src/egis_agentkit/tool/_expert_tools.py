"""在专家助手会话中按当前用户权限查找和绑定能力。"""

import json
from urllib.parse import urlencode

from agentscope.message import TextBlock, ToolResultState
from agentscope.permission import PermissionBehavior, PermissionDecision
from agentscope.tool import ToolBase, ToolChunk
from pydantic import ValidationError

from egis_agentkit.core.agent._expert_assistant import EXPERT_ASSISTANT_ID
from egis_agentkit.errors import AgentKitError, Forbidden
from egis_agentkit.service._user import UserService
from egis_agentkit.service.agent._expert_creation import (
    ExpertDraft,
    pending_expert_connectors,
    save_expert_draft,
)
from egis_agentkit.service.resource._expert_resources import search_expert_resources
from egis_agentkit.tool._expert_confirmation import confirmed_draft, stage_draft


def _error_result(exc):
    if isinstance(exc, ValidationError):
        message = "专家草稿需调整：" + "；".join(
            f"{'.'.join(map(str, e['loc']))} {e['msg']}" for e in exc.errors()
        )
    else:
        message = str(exc)
    return ToolChunk(content=[TextBlock(text=message)], state=ToolResultState.ERROR)


class _ExpertTool(ToolBase):
    def __init__(self, scope, resources):
        super().__init__()
        self.scope = scope
        self.resources = resources

    async def current_user(self):
        definition = self.scope.definition
        if (
            definition["id"] != EXPERT_ASSISTANT_ID
            or definition["owner_type"] != "system"
        ):
            raise Forbidden("此工具仅供默认专家助手使用")
        return await UserService(self.resources.storage, self.resources.policies).get(
            self.scope.user_id
        )

    async def check_permissions(self, tool_input, context):
        return PermissionDecision(
            behavior=PermissionBehavior.ALLOW,
            message="仅操作当前用户有权使用的专家资源",
        )


class SearchExpertResources(_ExpertTool):
    name = "SearchExpertResources"
    description = "从当前用户可绑定的目录查询 Skill 或 MCP。每项 binding 可原样交给 PrepareExpertDraft。"
    is_read_only = True
    is_concurrency_safe = True
    input_schema = {
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": ["skill", "mcp"]},
            "query": {"type": "string", "description": "任务关键词，留空浏览目录"},
            "cursor": {"type": "string", "description": "上一页的 next_cursor"},
        },
        "required": ["kind"],
        "additionalProperties": False,
    }

    async def call(self, *, kind, query="", cursor=None):
        user = await self.current_user()
        page = await search_expert_resources(
            self.resources, user, kind=kind, query=query, cursor=cursor
        )
        return ToolChunk(
            content=[TextBlock(text=json.dumps(page, ensure_ascii=False))],
            state=ToolResultState.SUCCESS,
        )


class PrepareExpertDraft(_ExpertTool):
    name = "PrepareExpertDraft"
    description = (
        "准备或修改专家草案。把返回的草案展示给用户，保留名称和草案编号，等待用户下一条消息确认。"
        "受邀协作时用 TeamSay 请组长在主对话中展示草案、名称和编号。此工具不创建专家。"
    )
    is_read_only = False
    is_concurrency_safe = False
    is_state_injected = True
    input_schema = ExpertDraft.model_json_schema()

    async def call(self, *, _agent_state, **fields):
        try:
            await self.current_user()
            draft = ExpertDraft.model_validate(fields)
            preview = stage_draft(self.scope, _agent_state, draft)
        except (AgentKitError, ValidationError) as exc:
            return _error_result(exc)
        return ToolChunk(
            content=[TextBlock(text=preview)], state=ToolResultState.SUCCESS
        )


class CreatePersonalExpert(_ExpertTool):
    name = "CreatePersonalExpert"
    description = (
        "用户看过草案并在主对话中回复创建后，无需参数即可将该草案保存至「我的专家」。"
        "如传入草案参数，必须与已展示的完整草案一致。将成功结果中的试用链接原样告诉用户。"
    )
    is_read_only = False
    is_concurrency_safe = False
    is_state_injected = True
    input_schema = ExpertDraft.model_json_schema()
    input_schema.pop("required")

    async def call(self, *, _agent_state, **fields):
        try:
            user = await self.current_user()
            draft, root, draft_id = await confirmed_draft(
                self.resources.storage, self.scope, _agent_state, fields
            )
            pending = await pending_expert_connectors(
                self.resources, user, draft.bindings
            )
            saved = await save_expert_draft(
                self.resources,
                user,
                root,
                draft_id,
                draft,
            )
        except (AgentKitError, ValidationError) as exc:
            return _error_result(exc)
        trial = {
            "definition_id": saved["id"],
            "resource_version": saved["resource_version"],
            "prompt": saved["payload"]["starter_prompts"][0],
        }
        query = urlencode(
            {"version": trial["resource_version"], "prompt": trial["prompt"]}
        )
        link = f"/experts/try/{saved['id']}?{query}"
        notice = ""
        if pending:
            trial["pending_connectors"] = pending
            notice = f"\n\n请先在「连接器」中完成{'、'.join(pending)}的授权，再使用相关功能。"
        return ToolChunk(
            content=[
                TextBlock(
                    text=f"已创建个人专家「{saved['agent_display_name']}」。{notice}\n\n[试用这个专家]({link})"
                )
            ],
            metadata={"expert_trial": trial},
            state=ToolResultState.SUCCESS,
        )
