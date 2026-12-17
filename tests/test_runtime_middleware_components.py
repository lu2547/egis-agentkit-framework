import asyncio
import inspect
import json
import subprocess
import sys
from contextlib import asynccontextmanager
from dataclasses import replace
from functools import partial
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

import pytest
from agentscope.permission import (
    PermissionBehavior,
    PermissionContext,
    PermissionDecision,
    PermissionEngine,
    PermissionRule,
)
from agentscope.skill import Skill
from agentscope.state import AgentState
from agentscope.tool import ExecResult, Read, Toolkit
from agentscope.workspace import WorkspaceBase
from runtime_helpers import (
    file_middleware,
    model_request,
    project_prompt,
    session_middlewares,
    tools_callback,
)

import egis_agentkit.middleware as components
from egis_agentkit.bootstrap._middlewares import (
    build_team_prompt_middleware,
    build_tool_access_middleware,
)
from egis_agentkit.core.session._context import (
    SessionExecutionContext,
    session_execution_context,
)
from egis_agentkit.core.workspace._egis_sandbox_backend import EgisSandboxBackend
from egis_agentkit.errors import Forbidden
from egis_agentkit.middleware import SessionCallbackMiddleware


def test_core_middleware_import_leaves_enterprise_wiring_unloaded():
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from egis_agentkit.middleware import (
    SessionCallbackMiddleware,
    SkillBindingMiddleware,
    TeamPromptMiddleware,
    ToolAccessMiddleware,
    UserPreferenceMiddleware,
)

forbidden = (
    "egis_agentkit.service",
    "egis_agentkit.core.session._context",
    "egis_agentkit_app",
)
loaded = sorted(
    name for name in sys.modules
    if any(name == root or name.startswith(root + ".") for root in forbidden)
    or (name.startswith("egis_agentkit.storage.") and not name.startswith("egis_agentkit.storage.model"))
)
assert not loaded, loaded
""",
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def component(name):
    result = getattr(components, name, None)
    assert result is not None, f"Missing runtime component: {name}"
    return result


def scope_at(tmp_path, *, kind="private", team=False):
    project = tmp_path / "user" / "alice" / "projects" / "project-one"
    return SessionExecutionContext(
        user_id="alice",
        agent_id="agent-one",
        session_id="session-two",
        definition={
            "agent_type": kind,
            "payload": {
                "bindings": [
                    {
                        "resource_type": "skill",
                        "resource_id": "report",
                        "resource_version": "1.0.0",
                        "resource_view_type": "system",
                    }
                ],
            },
        },
        root_definition={},
        member_definitions={
            name: {
                "agent_type": "expert",
                "agent_name": name,
                "agent_display_name": name,
                "payload": {},
            }
            for name in ("writer", "reviewer")
        },
        binding={"is_team": team},
        session_record=object(),
        workdir=project / ".work",
        artifacts_dir=project / "artifacts",
        project_id="project-one",
    )


class Resources:
    from egis_agentkit.service.resource._catalog import ResourceService

    authorize_session_tool = ResourceService.authorize_session_tool

    def __init__(self, tmp_path, trace):
        self.trace = trace
        self.workspace_root = tmp_path
        self.storage = self
        self.saved = []
        self.descriptor = Skill("report", "Report skill", "", "", 0)
        self.materialized = Skill(
            "report",
            "Report skill",
            str(tmp_path / "skills" / "report"),
            "Full report instructions",
            0,
        )
        self.installed = []
        self.scopes = []

    async def prepare_workspace(self, user, scope, workspace):
        """替代业务资源装载，独立测试使用真实 ResourceService 验证其实现。"""
        assert user.user_id == scope.user_id

    @property
    def personal(self):
        return self

    async def selected_for_personal(self, user, resource_type, *, enabled_only):
        assert resource_type == "skill"
        assert enabled_only
        return {
            ref["resource_id"]: ref
            for ref in self.installed
            if ref["is_installed"] and ref["is_enabled"]
        }

    async def skill_descriptors(self, user, refs, *, authorization_scope):
        self.trace.append("descriptors")
        self.scopes.append(authorization_scope)
        return [self.descriptor for ref in refs]

    async def materialize_skill(
        self, user, resource_id, version, *, authorization_scope
    ):
        assert (resource_id, version) == ("report", "1.0.0")
        self.scopes.append(authorization_scope)
        self.trace.append("activate")
        return self.materialized

    async def skill_pin(self, user, ref, skill):
        return {
            **ref,
            "source_checksum_sha256": "a" * 64,
            "skill_name": skill.name,
        }

    async def update_session_state(self, user_id, agent_id, session_id, state):
        self.saved.append((user_id, agent_id, session_id, state))


class Permissions:
    def __init__(self, trace):
        self.trace = trace
        self.revoked = False

    async def require_execution(self, user, snapshot, *, allow_pinned=False):
        self.trace.append("validate")
        if self.revoked:
            raise Forbidden("revoked snapshot")


def skill_loader(user, scope, resources):
    # Fail with a useful assertion before importing a not-yet-created package.
    component("SkillBindingMiddleware")
    from egis_agentkit.service.resource._skill_loader import LiveSkillLoader

    return LiveSkillLoader(user, scope, resources)


async def allow(**kwargs):
    return PermissionDecision(PermissionBehavior.ALLOW, "native")


def call_input(name, **data):
    return {"tool": SimpleNamespace(name=name), "tool_input": data}


async def reply_chain(middlewares, agent, terminal, **kwargs):
    handler = terminal
    for middleware in reversed(middlewares):
        if middleware.is_implemented("on_reply"):

            async def wrap(mw, downstream, **inputs):
                async for event in mw.on_reply(agent, inputs, downstream):
                    yield event

            handler = partial(wrap, middleware, handler)
    return [event async for event in handler(**kwargs)]


@pytest.mark.asyncio
async def test_skill_binding_and_access_share_native_viewer_state(
    tmp_path, monkeypatch
):
    scope = scope_at(tmp_path)
    trace = []
    resources = Resources(tmp_path, trace)
    user = SimpleNamespace(user_id="alice")
    permissions = Permissions(trace)
    loader = skill_loader(user, scope, resources)
    access = build_tool_access_middleware(user, scope, permissions, loader)
    binding = component("SkillBindingMiddleware")(loader, bind_state=loader.bind_state)
    middlewares = [access, binding]
    toolkit = Toolkit()
    agent = SimpleNamespace(toolkit=toolkit, state=AgentState())
    native_remove = toolkit.remove_tool
    removed = []

    async def remove(names):
        removed.append(names)
        await native_remove(names)

    monkeypatch.setattr(toolkit, "remove_tool", remove)
    events = [object(), object()]

    async def terminal(**kwargs):
        assert kwargs == {"inputs": "hello"}
        assert toolkit.tool_groups[0].skills_or_loaders == [loader]
        for event in events:
            yield event

    assert await reply_chain(middlewares, agent, terminal, inputs="hello") == events
    assert len(removed) == 1 and "TeamSay" in removed[0]
    assert (await toolkit.tool_groups[0].list_skills())[0] is resources.descriptor
    from agentscope.message import SystemMsg

    assert not await toolkit.get_skill_instructions()
    initial = [SystemMsg("system", "原有提示")]

    async def capture(**kwargs):
        return kwargs["messages"][0].get_text_content()

    schemas = await toolkit.get_tool_schemas([])
    viewer = next(s["function"] for s in schemas if s["function"]["name"] == "Skill")
    assert viewer["description"] == "按名称读取技能的完整说明。"
    for tools, choice, visible in (
        ([], None, False),
        (schemas, None, True),
        (schemas, {"mode": "none"}, False),
    ):
        prompt = await binding.on_model_call(
            agent, {"messages": initial, "tools": tools, "tool_choice": choice}, capture
        )
        assert prompt.count("Report skill") == int(visible)
        assert ("先用 Skill" in prompt) == visible
        assert initial[0].get_text_content() == "原有提示"
    trace.clear()
    decision = await access.on_check_permission(
        agent, call_input("Skill", skill="report"), allow
    )
    assert decision.behavior == PermissionBehavior.ALLOW
    assert trace == ["validate", "descriptors", "descriptors", "activate"]
    user_id, agent_id, session_id, saved = resources.saved[0]
    assert (user_id, agent_id, session_id) == ("alice", "agent-one", "session-two")
    assert (
        saved.middle_context["egis_agentkit"]["activated_skills"]["report"][
            "skill_name"
        ]
        == "report"
    )
    assert (await toolkit.tool_groups[0].list_skills())[0] is resources.materialized
    viewed = await toolkit.builtin_skill_viewer.tool.call("report", agent.state)
    assert viewed.content[0].text == "Full report instructions"
    assert all(bound is scope for bound in resources.scopes)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name",
    [
        "TeamCreate",
        "AgentCreate",
        "AgentInvite",
        "TeamDelete",
        "ScheduleCreate",
        "ScheduleDelete",
        "TeamSay",
    ],
)
async def test_snapshot_validation_precedes_dynamic_tool_denial(tmp_path, name):
    trace = []
    permissions = Permissions(trace)
    access = build_tool_access_middleware(object(), scope_at(tmp_path), permissions)

    async def native(**kwargs):
        pytest.fail("A forbidden tool must not reach native execution")

    permissions.revoked = True
    result = await access.on_check_permission(None, call_input(name), native)
    assert (
        result.behavior == PermissionBehavior.DENY
        and result.message == "revoked snapshot"
    )
    permissions.revoked = False
    result = await access.on_check_permission(None, call_input(name), native)
    assert result.behavior == PermissionBehavior.DENY
    assert "动态" in result.message and trace == ["validate", "validate"]


@pytest.mark.asyncio
async def test_skill_activation_requires_native_allow_and_current_snapshot(tmp_path):
    trace = []
    scope = scope_at(tmp_path)
    resources = Resources(tmp_path, trace)
    loader = skill_loader(object(), scope, resources)
    permissions = Permissions(trace)
    access = build_tool_access_middleware(object(), scope, permissions, loader)
    agent = SimpleNamespace(state=AgentState())
    native_decision = PermissionDecision(PermissionBehavior.ASK, "native confirmation")

    async def native(**kwargs):
        trace.append("native")
        return native_decision

    for behavior in (PermissionBehavior.ASK, PermissionBehavior.DENY):
        native_decision = PermissionDecision(behavior, "native decision")
        assert (
            await access.on_check_permission(
                agent, call_input("Skill", skill="report"), native
            )
            is native_decision
        )
        assert trace == ["validate", "native"]
        assert not resources.saved
        trace.clear()

    native_decision = PermissionDecision(PermissionBehavior.ALLOW, "native approval")
    result = await access.on_check_permission(
        agent, call_input("Skill", skill="unknown"), native
    )
    assert result.behavior == PermissionBehavior.DENY
    assert trace == ["validate", "native", "descriptors", "descriptors"]
    trace.clear()

    assert (
        await access.on_check_permission(
            agent, call_input("Skill", skill="report"), native
        )
        is native_decision
    )
    assert trace == ["validate", "native", "descriptors", "descriptors", "activate"]
    trace.clear()
    permissions.revoked = True
    result = await access.on_check_permission(
        agent, call_input("Skill", skill="report"), native
    )
    assert result.behavior == PermissionBehavior.DENY and trace == ["validate"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "behavior",
    [PermissionBehavior.ALLOW, PermissionBehavior.ASK, PermissionBehavior.DENY],
)
async def test_project_read_keeps_native_permission_decision(tmp_path, behavior):
    scope = scope_at(tmp_path)
    access = build_tool_access_middleware(object(), scope, Permissions([]))
    rule = PermissionRule(
        tool_name="Read", rule_content=None, behavior=behavior, source="userSettings"
    )
    context = PermissionContext(**{f"{behavior.value}_rules": {"Read": [rule]}})
    engine = PermissionEngine(context)
    data = {
        "tool": Read(model_input_types=[]),
        "tool_input": {"file_path": str(scope.workdir.parent / "input.pdf")},
    }
    native_decisions = []

    async def native(**kwargs):
        result = await engine.check_permission(kwargs["tool"], kwargs["tool_input"])
        native_decisions.append(result)
        return result

    result = await access.on_check_permission(None, data, native)
    assert result.behavior == behavior and result is native_decisions[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["Read", "Glob", "Grep", "Write", "Edit"])
@pytest.mark.parametrize(
    "area", ["work", "artifacts", "uploads", "skill", "foreign", "archive", "escape"]
)
async def test_path_guard_limits_project_writes_and_activated_skill_reads(
    tmp_path, tool, area
):
    scope = scope_at(tmp_path)
    scope.workdir.mkdir(parents=True)
    resources = Resources(tmp_path, [])
    loader = skill_loader(object(), scope, resources)
    agent = SimpleNamespace(state=AgentState())
    await loader.bind_state(agent.state)
    await loader.activate("report")
    foreign = tmp_path / "foreign" / "private.txt"
    (scope.workdir / "escape").symlink_to(
        tmp_path / "foreign", target_is_directory=True
    )
    paths = {
        "work": scope.workdir / "draft.txt",
        "artifacts": scope.artifacts_dir / "final.txt",
        "uploads": scope.workdir.parent / "input.pdf",
        "skill": tmp_path / "skills" / "report" / "reference.txt",
        "foreign": foreign,
        "archive": tmp_path / "user" / "alice" / "uploads" / "input.pdf",
        "escape": scope.workdir / "escape" / "private.txt",
    }
    access = build_tool_access_middleware(object(), scope, Permissions([]), loader)
    data = {"path" if tool in ("Glob", "Grep") else "file_path": str(paths[area])}
    result = await access.on_check_permission(agent, call_input(tool, **data), allow)
    permitted = area in ("work", "artifacts") or (
        area in ("uploads", "skill") and tool in ("Read", "Glob", "Grep")
    )
    assert result.behavior == (
        PermissionBehavior.ALLOW if permitted else PermissionBehavior.DENY
    )


@pytest.mark.asyncio
async def test_unactivated_skills_and_parent_traversal_are_not_readable(tmp_path):
    scope = scope_at(tmp_path)
    loader = skill_loader(object(), scope, Resources(tmp_path, []))
    access = build_tool_access_middleware(object(), scope, Permissions([]), loader)
    agent = SimpleNamespace(state=AgentState())
    for path in (
        tmp_path / "skills" / "report" / "SKILL.md",
        scope.workdir / ".." / ".." / "other-project" / "file.txt",
    ):
        result = await access.on_check_permission(
            agent, call_input("Read", file_path=str(path)), allow
        )
        assert result.behavior == PermissionBehavior.DENY


@pytest.mark.asyncio
async def test_http_tool_guard_uses_paths_and_symlinks_in_the_sandbox(tmp_path):
    scope = scope_at(tmp_path)
    scope.workdir.mkdir(parents=True)
    outside = tmp_path / "foreign"
    outside.mkdir()
    (scope.workdir / "escape").symlink_to(outside, target_is_directory=True)

    class SandboxClient:
        async def exec_command(self, command, *, cwd, timeout):
            assert command[:3] == ["realpath", "-m", "--"]
            resolved = (Path(cwd) / command[3]).resolve()
            return ExecResult(0, f"{resolved}\n".encode(), b"")

    backend = EgisSandboxBackend(SandboxClient(), str(scope.workdir))
    scope = replace(
        scope,
        workdir=PurePosixPath(scope.workdir),
        artifacts_dir=PurePosixPath(scope.artifacts_dir),
    )
    access = build_tool_access_middleware(
        object(), scope, Permissions([]), resolve_sandbox_path=backend.resolve_path
    )
    for data, expected in (
        (call_input("Read", file_path=str(scope.workdir / "note.txt")), True),
        (call_input("Glob"), True),
        (call_input("Grep", path="escape"), False),
        (call_input("Grep", path=str(outside), file_path=str(scope.workdir)), False),
    ):
        result = await access.on_check_permission(None, data, allow)
        assert (result.behavior == PermissionBehavior.ALLOW) == expected


@pytest.mark.asyncio
async def test_personal_loader_refreshes_installed_enabled_skills(tmp_path):
    scope = scope_at(tmp_path, kind="personal")
    resources = Resources(tmp_path, [])
    loader = skill_loader(SimpleNamespace(user_id="alice"), scope, resources)
    await loader.bind_state(AgentState())
    assert await loader.list_skills() == []
    resources.installed = [
        dict(
            scope.definition["payload"]["bindings"][0],
            owner_type="system",
            owner_id="system",
            is_installed=True,
            is_enabled=False,
        )
    ]
    assert await loader.list_skills() == []
    resources.installed[0]["is_enabled"] = True
    await loader.activate("report")
    assert (await loader.list_skills())[0] is resources.materialized
    resources.installed[0]["is_installed"] = False
    assert await loader.list_skills() == []
    with pytest.raises(Forbidden):
        await loader.activate("report")


def uploaded_paths(prompt):
    for line in prompt.splitlines():
        if line.startswith("上传文件："):
            return json.loads(line.removeprefix("上传文件："))
    return []


@pytest.mark.asyncio
async def test_workspace_prompt_lists_project_inputs_without_following_links(tmp_path):
    scope = scope_at(tmp_path)
    root = scope.workdir.parent
    for directory in (
        scope.workdir,
        scope.artifacts_dir,
        root / ".hidden",
        root / "nested" / "artifacts",
    ):
        directory.mkdir(parents=True)
        (directory / "file.txt").write_text("content")
    upload = root / "input<workspace>.pdf"
    upload.write_text("pdf")
    (root / "linked-file").symlink_to(upload)
    (root / "linked-directory").symlink_to(tmp_path, target_is_directory=True)
    workspace = project_prompt(scope, tmp_path)
    prompt = await workspace.on_system_prompt(None, "system")
    assert uploaded_paths(prompt) == [
        str(upload),
        str(root / "nested" / "artifacts" / "file.txt"),
    ]
    assert str(scope.workdir) in prompt and str(scope.artifacts_dir) in prompt
    assert prompt.startswith("system\n<workspace>\n") and prompt.endswith("\n</workspace>")
    assert prompt.count("<workspace>") == 1
    assert "CreateScheduledTask" not in prompt and "Read" not in prompt
    assert "session-two" not in prompt
    assert "TeamSay" not in prompt and "用户个人偏好" not in prompt


@pytest.mark.asyncio
async def test_workspace_prompt_has_bounded_file_and_directory_scan(tmp_path):
    scope = scope_at(tmp_path)
    root = scope.workdir.parent
    root.mkdir(parents=True)
    for index in range(55):
        (root / f"input-{index:02d}.txt").touch()
    workspace = project_prompt(scope, tmp_path)
    assert len(uploaded_paths(await workspace.on_system_prompt(None, ""))) == 50
    for path in root.iterdir():
        path.unlink()
    for index in range(205):
        (root / f"dir-{index:03d}").mkdir()
    (root / "dir-204" / "too-late.txt").touch()
    assert uploaded_paths(await workspace.on_system_prompt(None, "")) == []
    outside = tmp_path / "outside"
    root.rename(outside)
    (outside / "hidden-input.txt").touch()
    root.symlink_to(outside, target_is_directory=True)
    assert uploaded_paths(await workspace.on_system_prompt(None, "")) == []


@pytest.mark.asyncio
async def test_team_and_preference_prompts_are_independent(tmp_path):
    team = build_team_prompt_middleware
    preference = component("UserPreferenceMiddleware")
    single = await model_request(None, [team(scope_at(tmp_path))], [], "base")
    assert single["messages"][0].get_text_content() == "base"
    request = await model_request(
        None, [team(scope_at(tmp_path, kind="orchestrator", team=True))],
        [{"function": {"name": "TeamSay"}}], "base",
    )
    prompt = request["messages"][0].get_text_content()
    assert "writer" in prompt and "reviewer" in prompt and "TeamSay" in prompt
    assert await preference("").on_system_prompt(None, prompt) == prompt
    prompt = await preference("Answer briefly").on_system_prompt(None, prompt)
    assert prompt.count("Answer briefly") == 1 and "不能扩大工具权限" in prompt
    access = build_tool_access_middleware(
        object(), scope_at(tmp_path, team=True), Permissions([])
    )
    assert (
        await access.on_check_permission(None, call_input("TeamSay"), allow)
    ).behavior == PermissionBehavior.ALLOW


class Users:
    async def get(self, user_id):
        return SimpleNamespace(user_id=user_id)


class Preferences:
    def __init__(self):
        self.reads = []

    async def get_preferences(self, user):
        self.reads.append(user.user_id)
        return {"user_md": "Keep answers brief"}


class Changes:
    def __init__(self):
        self.observations = []
        self.deliveries = []

    async def observe_safe(self, user_id, project_id, *, discover=False):
        self.observations.append((user_id, project_id, discover))

    @asynccontextmanager
    async def track_changes(self, user_id, project_id, session_id, reply_id, *, check_progress=False):
        self.deliveries.append((user_id, project_id, session_id, reply_id))
        yield


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["personal", "private"])
async def test_factories_use_injected_services_and_the_exact_bound_scope(
    tmp_path, monkeypatch, kind
):
    users, changes = Users(), Changes()
    seen = []
    workspace = WorkspaceBase()
    bound_tool = Read(model_input_types=[])

    async def resolve(user, scope):
        seen.append(scope)
        return [bound_tool]

    scope = scope_at(tmp_path, kind=kind)
    resources = Resources(tmp_path, [])
    resources.tool_registry = SimpleNamespace(resolve=resolve)

    tools = tools_callback(resources, users)
    middleware = session_middlewares(
        None,
        users=users,
        file_changes=changes,
        resources=resources,
    )
    assert list(inspect.signature(tools).parameters)[:3] == [
        "user_id",
        "agent_id",
        "session_id",
    ]
    assert [
        name
        for name, item in inspect.signature(middleware).parameters.items()
        if item.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    ] == [
        "user_id",
        "agent_id",
        "session_id",
        "workspace",
    ]
    token = session_execution_context.set(scope)
    try:
        assert await tools("alice", "agent-one", "session-two") == [bound_tool]
        result = await middleware("alice", "agent-one", "session-two", workspace)
    finally:
        session_execution_context.reset(token)
    assert seen == [scope]
    assert isinstance(result[0], SessionCallbackMiddleware)
    assert result[0].reply.func.__self__.observe_safe == changes.observe_safe
    access = next(
        mw for mw in result if isinstance(mw, component("ToolAccessMiddleware"))
    )
    binding = next(
        mw for mw in result if isinstance(mw, component("SkillBindingMiddleware"))
    )
    assert (
        access.skills is binding.skills
        and access.scope is scope
        and access.skills.scope is scope
    )
    prompt = "system"
    for mw in result:
        if mw.is_implemented("on_system_prompt"):
            prompt = await mw.on_system_prompt(None, prompt)
    assert "Keep answers brief" not in prompt

    async def terminal(**kwargs):
        yield "event"

    agent = SimpleNamespace(toolkit=Toolkit(), state=AgentState())
    assert await reply_chain(result, agent, terminal) == ["event"]
    assert changes.observations == [
        ("alice", "project-one", False),
        ("alice", "project-one", False),
    ]


@pytest.mark.asyncio
async def test_both_factories_reject_missing_or_mismatched_execution_scope(tmp_path):
    users = Users()
    tools = tools_callback(None, users)
    middleware = session_middlewares(None, users=users, file_changes=Changes())
    for scope in (None, scope_at(tmp_path)):
        token = session_execution_context.set(scope)
        try:
            for ids in (
                ("other", "agent-one", "session-two"),
                ("alice", "other", "session-two"),
                ("alice", "agent-one", "other"),
            ):
                with pytest.raises(Forbidden):
                    await tools(*ids)
                with pytest.raises(Forbidden):
                    await middleware(*ids, None)
        finally:
            session_execution_context.reset(token)


@pytest.mark.asyncio
async def test_factories_do_not_reresolve_or_mix_scopes_across_sessions(tmp_path):
    component("ToolAccessMiddleware")
    seen = []

    async def resolve(user, scope):
        await asyncio.sleep(0)
        seen.append(scope)
        return []

    resources = Resources(tmp_path, [])
    resources.tool_registry = SimpleNamespace(resolve=resolve)
    users = Users()
    tools = tools_callback(resources, users)
    middleware = session_middlewares(
        None,
        users=users,
        file_changes=Changes(),
        resources=resources,
    )
    one = scope_at(tmp_path)
    two = replace(one, session_id="session-three")

    async def build(scope):
        token = session_execution_context.set(scope)
        try:
            ids = (scope.user_id, scope.agent_id, scope.session_id)
            assert await tools(*ids) == []
            result = await middleware(*ids, WorkspaceBase())
            assert result[0].reply.args == (scope,)
        finally:
            session_execution_context.reset(token)

    await asyncio.gather(build(one), build(two))
    assert len(seen) == 2 and one in seen and two in seen


@pytest.mark.asyncio
async def test_file_change_observation_retains_project_identity_on_failure(tmp_path):
    changes = Changes()
    middleware = file_middleware(changes, scope_at(tmp_path))

    async def failing(**kwargs):
        yield "first"
        raise RuntimeError("tool failure")

    with pytest.raises(RuntimeError, match="tool failure"):
        await reply_chain([middleware], None, failing)
    assert changes.observations == [
        ("alice", "project-one", False),
        ("alice", "project-one", False),
    ]
    changes.observations.clear()
    with pytest.raises(RuntimeError, match="tool failure"):
        async for _ in middleware.on_acting(
            SimpleNamespace(state=SimpleNamespace(reply_id="reply-one")),
            {"tool_call": SimpleNamespace(name="Bash")},
            failing,
        ):
            pass
    assert changes.deliveries == [("alice", "project-one", "session-two", "reply-one")]
    assert changes.observations == [("alice", "project-one", False)]


@pytest.mark.asyncio
async def test_read_and_team_tools_never_hold_project_delivery_lock(tmp_path):
    changes = Changes()
    middleware = file_middleware(changes, scope_at(tmp_path))

    async def handler(**kwargs):
        yield "native result"

    for name in ("Read", "Grep", "Glob", "TeamSay"):
        assert [
            item
            async for item in middleware.on_acting(
                None, {"tool_call": SimpleNamespace(name=name)}, handler
            )
        ] == ["native result"]
    assert changes.deliveries == []
    assert changes.observations == []
