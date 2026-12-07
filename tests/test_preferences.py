from importlib.resources import files
from types import SimpleNamespace

import pytest
from test_domain import identities

from egis_agentkit.client.nacos._settings import PersonalDocumentsConfig
from egis_agentkit.core.session._context import build_agent_record
from egis_agentkit.service.agent._personal_manager import PersonalManager
from egis_agentkit.service.session._preparation import SessionPreparationService
from egis_agentkit.service.session._session import SessionService


def bundled(name):
    return (
        files("egis_agentkit.core.agent")
        .joinpath("templates", name + ".md")
        .read_text(encoding="utf-8")
    )


@pytest.mark.asyncio
async def test_new_assistant_reads_three_bundled_default_documents(storage, tmp_path):
    service = PersonalManager(storage, workspace_root=tmp_path)
    documents = await service.get_preferences(SimpleNamespace(user_id="alice"))
    assert set(documents) == {"agent_md", "soul_md", "user_md"}
    assert documents["agent_md"] == bundled("agent")
    assert documents["soul_md"] == bundled("soul")
    assert documents["user_md"] == bundled("user")
    assert not (tmp_path / "user/alice/preferences").exists()


@pytest.mark.asyncio
async def test_saved_preferences_and_intentionally_empty_document_are_preserved(
    storage, tmp_path
):
    service = PersonalManager(storage, workspace_root=tmp_path)
    alice = SimpleNamespace(user_id="alice")
    saved = {"agent_md": "# 自定义规范", "soul_md": "", "user_md": "# 我的背景"}
    assert await service.save_preferences(alice, saved) == saved
    assert await service.get_preferences(alice) == saved
    revised = {**saved, "agent_md": "# 更新规范"}
    assert await service.save_preferences(alice, revised) == revised
    assert await service.get_preferences(alice) == revised
    assert (tmp_path / "user/alice/preferences/agent.md").read_text() == "# 更新规范"
    bob = await service.get_preferences(SimpleNamespace(user_id="bob"))
    assert bob["soul_md"] == bundled("soul")
    assert bob["user_md"] != saved["user_md"]


@pytest.mark.asyncio
async def test_only_missing_preference_files_use_defaults(storage, tmp_path):
    service = PersonalManager(storage, workspace_root=tmp_path)
    root = tmp_path / "user/alice/preferences"
    root.mkdir(parents=True)
    (root / "user.md").write_text("# 已维护的背景", encoding="utf-8")
    documents = await service.get_preferences(SimpleNamespace(user_id="alice"))
    assert documents["user_md"] == "# 已维护的背景"
    assert documents["agent_md"] == bundled("agent")
    assert documents["soul_md"] == bundled("soul")


async def test_setting_role_style_and_background_only_affects_filled_sections(
    storage, tmp_path
):
    _, _, alice, _ = await identities(storage)
    manager = PersonalManager(storage, workspace_root=tmp_path)
    definition = await manager.get_or_add_definition(alice)
    tasks = SessionService(storage, tmp_path, personal=manager)
    task = await tasks.add_session(alice, definition["id"], "private")
    record = await storage.get_agent(alice.user_id, task["agent_id"])
    assert record.data.system_prompt == "你是用户的工作助理。"
    coordinator = SessionPreparationService(storage, tmp_path, personal=manager)
    defaults = await manager.get_preferences(alice)
    edited = {
        "agent_md": defaults["agent_md"] + "\n担任我的合规顾问。",
        "soul_md": defaults["soul_md"],
        "user_md": "---\nsummary: 设置元数据\n---\n\n",
    }
    await manager.save_preferences(alice, edited)
    async with coordinator.bind(task["session_id"]) as scope:
        prompt = build_agent_record(record, scope).data.system_prompt
        assert prompt == "你是用户的工作助理。\n\n## 用户指定的助理角色\n担任我的合规顾问。"
    assert await manager.get_preferences(alice) == edited

    edited = {
        "agent_md": "\n  \n",
        "soul_md": "---\nsummary: 风格元数据\n---\n请用短句。",
        "user_md": "# 海外业务\n\n我负责亚太市场。\n\n---\n\n使用中文。",
    }
    await manager.save_preferences(alice, edited)
    async with coordinator.bind(task["session_id"]) as scope:
        prompt = build_agent_record(record, scope).data.system_prompt
        assert prompt == (
            "你是用户的工作助理。\n\n## 助理风格\n请用短句。\n\n"
            "## 用户背景与偏好\n# 海外业务\n\n我负责亚太市场。\n\n---\n\n使用中文。"
        )


@pytest.mark.parametrize("generation", ["1.0.0", "1.0.5"])
async def test_legacy_editor_documents_only_contribute_the_users_edits(
    storage, tmp_path, generation
):
    _, _, alice, _ = await identities(storage)
    manager = PersonalManager(storage, workspace_root=tmp_path)
    definition = await manager.get_or_add_definition(alice)
    documents = {
        f"{name}_md": bundled(f"legacy/{generation}/{name}")
        for name in ("agent", "soul", "user")
    }
    documents["user_md"] = documents["user_md"].replace(
        "## 基本信息", "## 基本信息\n- 我负责保险运营。"
    )
    await manager.save_preferences(alice, documents)
    tasks = SessionService(storage, tmp_path, personal=manager)
    task = await tasks.add_session(alice, definition["id"], "private")
    record = await storage.get_agent(alice.user_id, task["agent_id"])
    assert record.data.system_prompt == (
        "你是用户的工作助理。\n\n## 用户背景与偏好\n- 我负责保险运营。"
    )
    assert await manager.get_preferences(alice) == documents


async def test_configured_editor_template_is_optional_after_saving(
    storage, tmp_path
):
    _, _, alice, _ = await identities(storage)
    template = tmp_path / "custom-agent.md"
    template.write_text("# 我的助理\n\n填写岗位。", encoding="utf-8")
    settings = PersonalDocumentsConfig(templates={"agent": str(template)})
    agent_config = SimpleNamespace(personal=SimpleNamespace(documents=settings))
    provider = SimpleNamespace(snapshot=SimpleNamespace(agent=agent_config))
    manager = PersonalManager(storage, workspace_root=tmp_path, config=provider)
    definition = await manager.get_or_add_definition(alice)
    documents = await manager.get_preferences(alice)
    assert documents["agent_md"] == "# 我的助理\n\n填写岗位。"
    tasks = SessionService(storage, tmp_path, personal=manager)
    for addition, expected in [
        ("", "你是用户的工作助理。"),
        ("\n\n你是项目经理。", "你是用户的工作助理。\n\n## 用户指定的助理角色\n你是项目经理。"),
    ]:
        saved = {**documents, "agent_md": documents["agent_md"] + addition}
        await manager.save_preferences(alice, saved)
        task = await tasks.add_session(alice, definition["id"], "private")
        record = await storage.get_agent(alice.user_id, task["agent_id"])
        assert record.data.system_prompt == expected
        assert await manager.get_preferences(alice) == saved


async def test_edited_legacy_document_keeps_markdown_in_added_content(tmp_path):
    manager = PersonalManager(None, workspace_root=tmp_path)
    alice = SimpleNamespace(user_id="alice")
    addition = "# 报告格式\n\n第一部分\n\n---\n\n第二部分"
    text = bundled("legacy/1.0.5/user") + "\n" + addition
    docs = {"agent_md": "", "soul_md": "", "user_md": text}
    await manager.save_preferences(alice, docs)
    assert await manager.get_runtime_preferences(alice) == {"user_md": addition}


async def test_markdown_dividers_around_user_prose_are_preserved(tmp_path):
    manager = PersonalManager(None, workspace_root=tmp_path)
    alice = SimpleNamespace(user_id="alice")
    text = "---\n保留工作区格式说明。\n---\n\n只在北京出差。"
    docs = {"agent_md": "", "soul_md": "", "user_md": text}
    await manager.save_preferences(alice, docs)
    assert await manager.get_runtime_preferences(alice) == {"user_md": text}


async def test_saved_preferences_survive_a_missing_configured_editor_template(tmp_path):
    settings = PersonalDocumentsConfig(templates={"agent": "retired-template.md"})
    agent_config = SimpleNamespace(personal=SimpleNamespace(documents=settings))
    provider = SimpleNamespace(snapshot=SimpleNamespace(agent=agent_config))
    manager = PersonalManager(None, workspace_root=tmp_path, config=provider)
    alice = SimpleNamespace(user_id="alice")
    docs = {"agent_md": "担任我的业务顾问。", "soul_md": "", "user_md": ""}
    await manager.save_preferences(alice, docs)
    assert await manager.get_runtime_preferences(alice) == {"agent_md": "担任我的业务顾问。"}


async def test_metadata_and_editor_comments_alone_are_empty_settings(tmp_path):
    manager = PersonalManager(None, workspace_root=tmp_path)
    alice = SimpleNamespace(user_id="alice")
    docs = {
        "agent_md": "---\nsummary: 助理角色\n---\n<!-- 请填写角色。 -->\n",
        "soul_md": "<!-- 注释一 -->\n\n<!-- 注释二 -->",
        "user_md": "```html\n<!-- 示例 -->\n```",
    }
    await manager.save_preferences(alice, docs)
    assert await manager.get_runtime_preferences(alice) == {"user_md": docs["user_md"]}


@pytest.mark.parametrize("new_title", ["# 我的工作档案", "# 我的背景与偏好"])
async def test_renamed_legacy_form_with_a_filled_field_keeps_only_edits(
    tmp_path, new_title
):
    manager = PersonalManager(None, workspace_root=tmp_path)
    alice = SimpleNamespace(user_id="alice")
    legacy = bundled("legacy/1.0.0/user")
    filled = legacy.replace("# USER.md - 关于你的用户", new_title).replace(
        "- **名字：** [待填写]", "- **名字：** 陈敏"
    )
    docs = {"agent_md": "", "soul_md": "", "user_md": filled}
    await manager.save_preferences(alice, docs)
    runtime = await manager.get_runtime_preferences(alice)
    assert runtime["user_md"].splitlines() == [new_title, "- **名字：** 陈敏"]
    assert await manager.get_preferences(alice) == docs


@pytest.mark.parametrize(
    "text",
    [
        "# USER.md - 关于你的用户\n\n我负责海外业务，月底做经营分析。",
        "# 月度报告格式\n\n用下面的标题介绍读者。\n\n# 我的背景与偏好",
    ],
)
async def test_one_coincidental_template_line_preserves_a_custom_document(tmp_path, text):
    manager = PersonalManager(None, workspace_root=tmp_path)
    alice = SimpleNamespace(user_id="alice")
    docs = {"agent_md": "", "soul_md": "", "user_md": text}
    await manager.save_preferences(alice, docs)
    assert await manager.get_runtime_preferences(alice) == {"user_md": text}
