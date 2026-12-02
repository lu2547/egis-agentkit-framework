"""用主对话中可见的草案和后续用户消息确认创建。"""

import re
from uuid import uuid4

from egis_agentkit.errors import InvalidRequest
from egis_agentkit.service.agent._expert_creation import ExpertDraft

_STATE_KEY = "expert_assistant_draft"


def _root_session(scope):
    if scope.session_record.origin.type == "user":
        return scope.session_id
    # SessionPreparationService 在装配受邀成员时已核对父会话、用户、项目和团队。
    parent = scope.binding.get("collaboration_parent_session_id")
    if scope.session_record.origin.type == "team" and parent:
        return parent
    raise InvalidRequest("请在专家助手对话中，或从个人助理邀请专家助手来设计草案")


def stage_draft(scope, state, draft):
    candidate = {
        "owner": scope.user_id,
        "session": scope.session_id,
        "root": _root_session(scope),
        "fields": draft.model_dump(mode="json"),
    }
    pending = state.middle_context.get(_STATE_KEY)
    if pending is None or any(
        pending.get(key) != value for key, value in candidate.items()
    ):
        pending = {**candidate, "nonce": uuid4().hex}
        state.middle_context[_STATE_KEY] = pending
    resources = [
        f"技能 {ref.resource_id}（{ref.resource_view_type}，{ref.resource_version}）"
        if ref.resource_type == "skill"
        else f"MCP {ref.resource_id}"
        for ref in draft.bindings
    ]
    return (
        f"**{draft.display_name}**\n\n{draft.description}\n\n"
        f"**工作步骤**\n\n{draft.system_prompt}\n\n"
        f"**所用资源**　{'、'.join(resources) or '无需技能或连接器'}\n\n"
        f"**试用示例**　{draft.starter_prompt}\n\n"
        f"草案编号 {pending['nonce'][:12]}\n\n"
        "如需调整，请直接告诉我。按这份草案创建个人专家，请回复「创建」。"
    )


def _requests_creation(text, name):
    # 匹配整条用户指令，避免把引用、否定、条件或疑问中的“创建”当成授权。
    action = r"(?:创建|保存)(?:一下)?"
    target = r"(?:这个|该|这位|这份)?(?:个人专家|专家|助手|草案|草稿)"
    scheme = r"按(?:照)?(?:这个|这份|该|当前|刚才的|上面的)(?:方案|草案|草稿|配置)"
    zh = (
        r"(?:(?:好[的啊]?|可以|同意|没问题|确认)[，,。\s]*)?"
        rf"(?:(?:请|麻烦|帮我|给我|现在|直接|就|确认|{scheme})\s*)*"
        rf"{action}\s*(?:{target}|[「『《“]?{re.escape(name)}[」』》”]?)?(?:吧|就行)?"
    )
    en = r"(?:yes[, ]+)?(?:please )?(?:create|save)(?: (?:this|the|my) (?:personal )?expert)?"
    return bool(
        re.fullmatch(f"(?:{zh}|{en})", text.strip().rstrip("。.!！").strip(), re.I)
    )


async def confirmed_draft(storage, scope, state, fields):
    pending = state.middle_context.get(_STATE_KEY)
    root = _root_session(scope)
    if not pending or (pending["owner"], pending["session"], pending["root"]) != (
        scope.user_id,
        scope.session_id,
        root,
    ):
        raise InvalidRequest(
            "请先调用 PrepareExpertDraft，向用户展示草案，再等用户回复「创建」"
        )
    draft = ExpertDraft.model_validate(pending["fields"])
    if fields and ExpertDraft.model_validate(fields) != draft:
        raise InvalidRequest("创建参数与已展示的草案不同，请先展示修改后的草案")

    # 成员自己的收件箱由模型传话，不能代表用户。主对话的原始历史保留角色、
    # 显示文本和顺序，包括已送达但尚未产生最终回复的用户输入。
    messages = await storage.message_history().read(scope.user_id, root)
    last_user = next(
        (i for i in reversed(range(len(messages))) if messages[i].role == "user"), None
    )
    if last_user is None or not _requests_creation(
        messages[last_user].get_text_content(), draft.display_name
    ):
        raise InvalidRequest("请等用户在主对话中回复「创建」后，再保存这份草案")
    marker = f"草案编号 {pending['nonce'][:12]}"
    for message in reversed(messages[:last_user]):
        if message.role == "user":
            break
        if message.role == "assistant":
            text = message.get_text_content().strip()
            if not text:
                continue
            if marker in text and draft.display_name in text:
                return draft, root, pending["nonce"]
            break
    raise InvalidRequest(
        "最近的答复未展示这份草案。请重新展示草案、名称和编号，再等用户回复「创建」"
    )
