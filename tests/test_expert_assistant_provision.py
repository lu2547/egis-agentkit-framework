"""默认系统助手在重启后仍对新登录的普通公司成员可用。"""

import httpx
from egis_agentkit_app.bootstrap import build_app
from identity_helpers import configure_test_issuer, signed_token
from test_app_http import Config, app_snapshot

from egis_agentkit.client.nacos import NacosBootstrap, NacosClient


async def test_startup_provisions_usable_expert_and_skills_assistants(
    storage, tmp_path, monkeypatch
):
    configure_test_issuer(monkeypatch)
    monkeypatch.setenv(
        "TEST_DOWNLOAD", "download-secret-with-more-than-thirty-two-bytes"
    )
    monkeypatch.setenv("TEST_MODEL_KEY", "unused-test-only")
    expected = {
        "Skills 助手": {"CreateSkill", "InstallSkillPackage"},
        "专家助手": {
            "SearchExpertResources",
            "PrepareExpertDraft",
            "CreatePersonalExpert",
        },
    }
    observed_ids = {}
    for _ in range(2):
        bootstrap = NacosBootstrap(server_url="http://unused.test")
        async with NacosClient(bootstrap) as nacos:
            app = await build_app(
                Config(app_snapshot(tmp_path)),
                nacos,
                engine=storage.engine,
                manage_logging=False,
            )
            async with (
                app.router.lifespan_context(app),
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://test",
                    headers={
                        "Authorization": "Bearer " + signed_token("ordinary-user")
                    },
                ) as client,
            ):
                services = app.state.egis_services
                page = await client.get("/manager/agents", params={"catalog": True})
                assert page.status_code == 200, page.text
                user = await services.users.get("ordinary-user")
                assert user.role_type == "user"
                assert user.group_ids == [services.users.company_group().group_id]
                assistants = [
                    row
                    for row in page.json()["items"]
                    if row["agent_display_name"] in expected
                ]
                names = [row["agent_display_name"] for row in assistants]
                assert sorted(names) == sorted(expected)
                for row in assistants:
                    name, identifier = row["agent_display_name"], row["id"]
                    assert observed_ids.setdefault(name, identifier) == identifier
                    detail = await client.get(
                        f"/manager/agents/{identifier}", params={"view": "system"}
                    )
                    assert detail.status_code == 200, detail.text
                    item = detail.json()
                    assert item["is_usable"] and not item["is_editable"]
                    assert item["version"] == 1
                    assert {
                        ref["resource_id"]: (
                            ref["resource_type"],
                            ref["resource_version"],
                            ref["resource_view_type"],
                        )
                        for ref in item["payload"]["bindings"]
                    } == {tool: ("tool", "1.0.0", "system") for tool in expected[name]}
                    session = await services.sessions.add_session(
                        user, identifier, "system"
                    )
                    coordinator = app.state.egis_bus.coordinator
                    async with coordinator.bind(session["session_id"]) as scope:
                        registry = services.resources.tool_registry
                        tools = await registry.resolve(user, scope)
                        authorized = await registry.authorize_many(user, scope, tools)
                        assert {tool.name for tool in authorized} == expected[name]
