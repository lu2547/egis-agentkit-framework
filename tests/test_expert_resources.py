import json
from types import SimpleNamespace

import pytest
from cryptography.fernet import Fernet
from test_domain import expert, identities

from egis_agentkit.client.nacos._settings import SkillConfig
from egis_agentkit.errors import InvalidRequest
from egis_agentkit.service.access._share import ShareService
from egis_agentkit.service.agent._agent_manager import AgentManager
from egis_agentkit.service.resource._catalog import ResourceService
from egis_agentkit.service.resource._expert_resources import search_expert_resources
from egis_agentkit.service.resource._skill_loader import LiveSkillLoader
from egis_agentkit.service.session._preparation import SessionPreparationService
from egis_agentkit.service.session._session import SessionService
from egis_agentkit.storage.model import ShareTarget


async def test_search_skills_pages_bindable_private_and_shared_versions(
    storage, tmp_path
):
    _, admin, alice, bob = await identities(storage)
    resources = ResourceService(storage, tmp_path)
    sharing = ShareService(storage, publish_skill=resources.publish_shared_skill)
    for identifier, owner in (
        ("a-disabled", alice),
        ("b-hidden", bob),
        ("c-own", alice),
        ("d-shared", bob),
    ):
        await resources.save_skill(
            owner,
            {
                "resource_id": identifier,
                "display_name": identifier,
                "description": "周报草稿",
                "markdown": "# 汇总进度",
            },
        )
    await resources.set_asset_enabled(alice, "skill", "a-disabled", "1.0.0", False)
    review = await sharing.submit(
        bob,
        "skill",
        "d-shared",
        target=ShareTarget(principal_type="user", principal_id=alice.user_id),
    )
    await sharing.decide(admin, review["review_id"], True, "")
    await resources.save_skill(
        bob,
        {
            "resource_id": "d-shared",
            "resource_version": "2.0.0",
            "base_version": "1.0.0",
            "markdown": "# 尚未共享的下一版",
        },
    )
    resources.config = SimpleNamespace(
        snapshot=SimpleNamespace(skill=SkillConfig(catalog={"defaultPageSize": 1}))
    )

    first = await search_expert_resources(resources, alice, kind="skill", query="周报")
    assert first["items"] == [
        {
            "display_name": "c-own",
            "description": "周报草稿",
            "binding": {
                "resource_type": "skill",
                "resource_id": "c-own",
                "resource_version": "1.0.0",
                "resource_view_type": "private",
            },
        }
    ]
    assert first["next_cursor"]
    with pytest.raises(InvalidRequest):
        await search_expert_resources(
            resources, bob, kind="skill", query="周报", cursor=first["next_cursor"]
        )
    assert await search_expert_resources(
        resources, alice, kind="skill", query="周报", cursor=first["next_cursor"]
    ) == {
        "items": [
            {
                "display_name": "d-shared",
                "description": "周报草稿",
                "binding": {
                    "resource_type": "skill",
                    "resource_id": "d-shared",
                    "resource_version": "1.0.0",
                    "resource_view_type": "shared",
                },
            }
        ],
        "next_cursor": None,
    }
    assert await search_expert_resources(
        resources, alice, kind="skill", query="未知"
    ) == {
        "items": [],
        "next_cursor": None,
    }


async def test_search_connectors_distinguishes_account_auth_from_bind_permission(
    storage, tmp_path
):
    users, admin, alice, bob = await identities(storage)
    resources = ResourceService(storage, tmp_path, credential_key=Fernet.generate_key())
    for identifier, method in (
        ("account", "api_key"),
        ("disabled", "none"),
        ("open", "none"),
        ("pending", "oauth"),
    ):
        await resources.save_mcp(
            admin,
            {
                "resource_id": identifier,
                "description": "读取项目状态",
                "config": {
                    "transport": "streamable_http",
                    "url": "https://internal.example/mcp",
                    "auth_type": method,
                },
            },
        )
    await resources.set_asset_enabled(admin, "mcp", "disabled", None, False, admin=True)
    await resources.mcp_auth_action(alice, "account", "set_api_key", key="test-api-key")
    page = await search_expert_resources(resources, alice, kind="mcp")
    assert page["next_cursor"] is None
    items = page["items"]
    assert [(i["display_name"], i["auth_type"], i["is_authorized"]) for i in items] == [
        ("account", "api_key", True),
        ("open", "none", True),
        ("pending", "oauth", False),
    ]
    for item in items:
        assert set(item) == {
            "display_name",
            "description",
            "binding",
            "auth_type",
            "is_authorized",
        }
        assert item["binding"] == {
            "resource_type": "mcp",
            "resource_id": item["display_name"],
            "resource_view_type": "system",
        }
    encoded = json.dumps(page)
    assert "test-api-key" not in encoded
    assert "internal.example" not in encoded
    bob_page = await search_expert_resources(
        resources, bob, kind="mcp", query="account"
    )
    assert [item["is_authorized"] for item in bob_page["items"]] == [False]
    await users.update_user(admin, bob.model_copy(update={"group_ids": []}))
    assert await search_expert_resources(resources, bob, kind="mcp") == {
        "items": [],
        "next_cursor": None,
    }


async def test_search_rejects_non_bindable_catalog_kind(storage, tmp_path):
    _, _, alice, _ = await identities(storage)
    with pytest.raises(InvalidRequest):
        await search_expert_resources(
            ResourceService(storage, tmp_path), alice, kind="tool"
        )


async def test_catalog_bindings_load_in_private_expert_trial(storage, tmp_path):
    _, admin, alice, bob = await identities(storage)
    resources = ResourceService(storage, tmp_path, credential_key=Fernet.generate_key())
    await resources.save_skill(
        bob,
        {
            "resource_id": "weekly-report",
            "markdown": "# 整理项目周报",
            "description": "汇总项目进展",
        },
    )
    shares = ShareService(storage, publish_skill=resources.publish_shared_skill)
    review = await shares.submit(
        bob,
        "skill",
        "weekly-report",
        target=ShareTarget(principal_type="user", principal_id=alice.user_id),
    )
    await shares.decide(admin, review["review_id"], True, "")
    endpoint = "https://project.example/mcp"
    await resources.save_mcp(
        admin,
        {
            "resource_id": "project",
            "config": {
                "transport": "streamable_http",
                "url": endpoint,
                "auth_type": "api_key",
            },
        },
    )
    bindings = []
    for kind in ("skill", "mcp"):
        page = await search_expert_resources(resources, alice, kind=kind)
        (item,) = page["items"]
        bindings.append(item["binding"])

    definition = expert(owner=alice.user_id)
    definition.payload["bindings"] = bindings
    saved = await AgentManager(storage).add_definition(alice, definition)
    session = await SessionService(storage, tmp_path).add_session(
        alice, saved["id"], "private", resource_version=saved["resource_version"]
    )
    async with SessionPreparationService(storage, tmp_path).bind(
        session["session_id"]
    ) as scope:
        refs = scope.definition["payload"]["bindings"]
        assert refs == bindings
        loader = LiveSkillLoader(alice, scope, resources)
        await loader.bind_state(scope.session_record.state)
        (skill,) = await loader.list_skills()
        await loader.activate(skill.name)
        (activated,) = await loader.list_skills()
        assert "# 整理项目周报" in activated.markdown
        assert (
            await resources.mcps_for_refs(alice, refs, scope, skip_unavailable=True)
            == []
        )
        await resources.mcp_auth_action(
            alice, "project", "set_api_key", key="trial-key"
        )
        (connector,) = await resources.mcps_for_refs(alice, refs, scope)
        assert connector.mcp_config.url == endpoint
