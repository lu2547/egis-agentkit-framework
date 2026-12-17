"""Exercise the guard through native dispatch and the reply termination protocol."""

import json

import pytest
from agentscope.agent import Agent
from agentscope.event import ReplyEndEvent, ToolResultEndEvent
from agentscope.formatter import OpenAIChatFormatter
from agentscope.message import TextBlock, ToolCallBlock, UserMsg
from agentscope.model import ChatModelBase, ChatResponse
from agentscope.permission import PermissionBehavior, PermissionDecision
from agentscope.tool import FunctionTool, Toolkit
from pydantic import ValidationError

from egis_agentkit.client.nacos._settings import AgentConfig


class ScriptedModel(ChatModelBase):
    formatter = OpenAIChatFormatter()

    def __init__(self, calls, tool_name="lookup"):
        super().__init__(None, "test", self.Parameters(), stream=False)
        self.calls = iter(calls)
        self.tool_name = tool_name
        self.rounds = 0

    async def __call__(self, messages, tools=None, tool_choice=None):
        self.rounds += 1
        args = next(self.calls, None)
        block = (
            TextBlock(text="完成")
            if args is None
            else ToolCallBlock(
                id=f"call-{self.rounds}", name=self.tool_name, input=args
            )
        )
        return ChatResponse(is_last=True, content=[block])


def runtime(calls, *, settings=None, read_only=True, results=None):
    from egis_agentkit.middleware.agent._tool_loop import ToolLoopMiddleware

    seen = []
    responses = iter(results or [])

    async def lookup(key: str, limit: int = 1):
        """Look up a value."""
        seen.append(key)
        return next(responses, key)

    config = AgentConfig.model_validate({"toolLoop": settings or {}})
    model = ScriptedModel(calls)
    agent = Agent(
        name="loop-test",
        system_prompt="test",
        model=model,
        toolkit=Toolkit(
            tools=[
                FunctionTool(
                    lookup,
                    is_read_only=read_only,
                    permission=PermissionDecision(
                        behavior=PermissionBehavior.ALLOW, message="test tool"
                    ),
                )
            ]
        ),
        middlewares=[ToolLoopMiddleware(config.tool_loop)],
    )
    return agent, model, seen


async def run(agent):
    return [
        event
        async for event in agent.reply_stream(UserMsg(name="user", content="运行"))
    ]


A = '{"key":"a","limit":1}'
A_REORDERED = '{"limit":1,"key":"a"}'
B = '{"key":"b","limit":1}'


async def test_stops_before_eleventh_call_and_next_reply_can_run():
    agent, model, seen = runtime([A, A_REORDERED] * 6)
    events = await run(agent)
    assert len(seen) == 10
    assert model.rounds == 11
    stopped = [e for e in events if isinstance(e, ToolResultEndEvent)][-1]
    assert stopped.state == "interrupted"
    assert stopped.metadata["tool_loop"]["detector"] == "repeat_no_progress"
    (end,) = [e for e in events if isinstance(e, ReplyEndEvent)]
    assert end.finished_reason == "error" and "10" in end.error.message
    assert not agent.state.get_unfinished_tool_calls(agent.name)
    assert (await run(agent))[-1].finished_reason == "completed"
    assert len(seen) == 11


async def test_interruptions_changes_and_mutating_success_are_not_exact_loops():
    for calls, results, read_only in [
        ([A] * 9 + [B] + [A] * 9, [], True),
        ([A] * 19, ["old"] * 9 + ["new"] * 10, True),
        ([A] * 12, [], False),
    ]:
        agent, _, seen = runtime(calls, results=results, read_only=read_only)
        assert (await run(agent))[-1].finished_reason == "completed"
        assert len(seen) == len(calls)


async def test_twenty_alternating_calls_with_stable_results_stop_the_next():
    agent, model, seen = runtime([A, B] * 11)
    events = await run(agent)
    assert len(seen) == 20 and model.rounds == 21
    result = [e for e in events if isinstance(e, ToolResultEndEvent)][-1]
    assert result.metadata["tool_loop"]["detector"] == "ping_pong"
    progressing, _, seen = runtime([A, B] * 11, results=list(map(str, range(22))))
    assert (await run(progressing))[-1].finished_reason == "completed"
    assert len(seen) == 22


def test_nacos_thresholds_are_positive_and_guard_cannot_be_disabled():
    for invalid in (
        {"enabled": False},
        {"repeatLimit": 0},
        {"repeatLimit": 31, "historySize": 30},
        {"emptyReadLimit": 31},
        {"emptyReadWarningLimit": 0},
        {"sameResultWarningLimit": 31},
        {"unchangedWriteLimit": 0},
    ):
        with pytest.raises(ValidationError):
            AgentConfig.model_validate({"toolLoop": invalid})


async def test_registered_poll_requires_elapsed_time_and_a_progress_signal(monkeypatch):
    from egis_agentkit.middleware.agent import _tool_loop

    settings = {
        "repeatLimit": 2,
        "pollLimit": 3,
        "pollStallSeconds": 5,
        "pollTools": {"lookup": "key"},
    }
    for payload, expected in [
        ({"status": "running"}, 12),
        ({"status": "running", "progress": 30}, 6),
    ]:
        agent, _, seen = runtime(
            [A] * 12, settings=settings, results=[json.dumps(payload)] * 12
        )
        monkeypatch.setattr(_tool_loop, "time", lambda: len(seen))
        events = await run(agent)
        assert len(seen) == expected
        assert events[-1].finished_reason == ("error" if expected < 12 else "completed")


async def test_native_chat_persists_stop_and_reads_updated_threshold(
    storage, tmp_path, monkeypatch
):
    from agentscope.app._service import _chat
    from egis_agentkit_app.bootstrap import build_app
    from runtime_helpers import stub_sandbox_provider
    from test_app_http import Config, app_snapshot
    from test_domain import identities

    from egis_agentkit.client.nacos import NacosBootstrap, NacosClient

    stub_sandbox_provider(monkeypatch)
    monkeypatch.setenv("TEST_MODEL_KEY", "test-only")
    monkeypatch.setenv(
        "TEST_DOWNLOAD", "download-secret-with-more-than-thirty-two-bytes"
    )

    class ListModel(ScriptedModel):
        async def __call__(self, messages, tools=None, tool_choice=None):
            self.rounds += 1
            block = ToolCallBlock(id=f"list-{self.rounds}", name="TaskList", input="{}")
            if self.rounds > 6:
                block = TextBlock(text="fallback")
            return ChatResponse(is_last=True, content=[block])

    async def get_model(*_):
        return ListModel([])

    monkeypatch.setattr(_chat, "get_model", get_model)
    config = Config(app_snapshot(tmp_path, agent={"toolLoop": {"repeatLimit": 2}}))
    _, _, alice, _ = await identities(storage)
    async with NacosClient(NacosBootstrap(server_url="http://unused.test")) as nacos:
        app = await build_app(
            config, nacos, engine=storage.engine, manage_logging=False
        )
        async with app.router.lifespan_context(app):
            services = app.state.egis_services
            personal = await services.personal.get_or_add_definition(alice)
            session = await services.sessions.add_session(
                alice, personal["id"], "private", name="循环测试"
            )
            sid = session["session_id"]
            for limit in (2, 4):
                config.snapshot = app_snapshot(
                    tmp_path, agent={"toolLoop": {"repeatLimit": limit}}
                )
                await app.state.chat_service.run(
                    alice.user_id,
                    sid,
                    session["agent_id"],
                    UserMsg(name="user", content="检查"),
                )
                messages, _ = await storage.list_messages(alice.user_id, sid)
                stopped = [
                    m
                    for m in messages
                    if m.error and f"（{limit} 次）" in m.error.message
                ]
                assert len(stopped) == 1
                assert stopped[0].finished_reason == "error"
                results = stopped[0].get_content_blocks("tool_result")
                assert [r.state for r in results] == ["success"] * limit + [
                    "interrupted"
                ]


@pytest.mark.parametrize(
    "name,limit,expected_rule",
    [("Read", 3, "terminal_error"), ("Write", 4, "repeat_no_progress")],
)
async def test_native_file_results_supply_evidence(
    tmp_path, name, limit, expected_rule
):
    from agentscope.permission import PermissionMode
    from agentscope.tool import LocalBackend, Read, Write

    from egis_agentkit.middleware.agent._tool_loop import ToolLoopMiddleware
    from egis_agentkit.middleware.workspace._workspace_read_guard_middleware_impl import (
        ReadToolGuardMiddleware,
    )

    backend = LocalBackend()
    if name == "Read":
        path = tmp_path / "data.xlsx"
        path.write_bytes(b"PK")
        args = {"file_path": str(path)}
        tool = Read(backend=backend, middlewares=[ReadToolGuardMiddleware(backend)])
    else:
        args = {"file_path": str(tmp_path / "note.txt"), "content": "hello"}
        tool = Write(backend=backend)
    model = ScriptedModel([json.dumps(args)] * 7, tool_name=name)
    agent = Agent(
        name="files",
        system_prompt="test",
        model=model,
        toolkit=Toolkit(tools=[tool]),
        middlewares=[
            ToolLoopMiddleware(
                AgentConfig.model_validate({"toolLoop": {"repeatLimit": 3}}).tool_loop
            )
        ],
    )
    agent.state.permission_context.mode = PermissionMode.BYPASS
    results = [e for e in await run(agent) if isinstance(e, ToolResultEndEvent)]
    assert len(results) == limit + 1
    assert results[-1].metadata["tool_loop"]["detector"] == expected_rule


async def test_concurrent_results_keep_dispatch_order_and_block_next_batch():
    import asyncio

    from egis_agentkit.middleware.agent._tool_loop import ToolLoopMiddleware

    finished = []
    released = asyncio.Event()

    async def lookup(key: str):
        """Look up a value."""
        if key == "a":
            await released.wait()
        finished.append(key)
        if key == "b":
            released.set()
        return key

    class PairedModel(ScriptedModel):
        async def __call__(self, messages, tools=None, tool_choice=None):
            self.rounds += 1
            if self.rounds > 4:
                return ChatResponse(is_last=True, content=[TextBlock(text="fallback")])
            released.clear()
            return ChatResponse(
                is_last=True,
                content=[
                    ToolCallBlock(
                        id=f"{self.rounds}-{key}",
                        name="lookup",
                        input=json.dumps({"key": key}),
                    )
                    for key in ("a", "b")
                ],
            )

    agent = Agent(
        name="pairs",
        system_prompt="test",
        model=PairedModel([]),
        toolkit=Toolkit(tools=[FunctionTool(lookup, is_read_only=True)]),
        middlewares=[
            ToolLoopMiddleware(
                AgentConfig.model_validate(
                    {"toolLoop": {"alternationLimit": 4}}
                ).tool_loop
            )
        ],
    )
    async with asyncio.timeout(5):
        events = await run(agent)
    assert finished == ["b", "a", "b", "a"]
    assert events[-1].finished_reason == "error"
    assert not agent.state.get_unfinished_tool_calls(agent.name)


@pytest.mark.parametrize(
    ("command", "should_stop"),
    [
        ("ls -l 2>/dev/null", True),
        ("ls -l 2> errors.txt", False),
        ("printf x >> counter.txt 2>/dev/null", False),
    ],
)
async def test_repeated_bash_probe_keeps_native_permission_semantics(
    tmp_path, command, should_stop
):
    from agentscope.permission import PermissionMode
    from agentscope.tool import Bash, LocalBackend

    from egis_agentkit.middleware.agent._tool_loop import ToolLoopMiddleware

    args = {"command": command}
    bash = Bash(cwd=tmp_path, backend=LocalBackend())
    assert not await bash.check_read_only(args)
    agent = Agent(
        name="bash-probe",
        system_prompt="test",
        model=ScriptedModel([json.dumps(args)] * 11, tool_name="Bash"),
        toolkit=Toolkit(tools=[bash]),
        middlewares=[ToolLoopMiddleware(AgentConfig().tool_loop)],
    )
    agent.state.permission_context.mode = PermissionMode.BYPASS
    results = [
        event for event in await run(agent) if isinstance(event, ToolResultEndEvent)
    ]
    assert len(results) == 11
    assert results[-1].metadata.get("tool_loop", {}).get("detector") == (
        "repeat_no_progress" if should_stop else None
    )
    assert not await bash.check_read_only(args)


async def test_rotation_through_unchanged_read_images_breaks_before_next_known_page(
    tmp_path,
):
    from agentscope.permission import PermissionMode
    from agentscope.tool import LocalBackend, Read

    from egis_agentkit.middleware.agent._tool_loop import ToolLoopMiddleware

    args = []
    for name in ("slide1.png", "slide2.png", "slide3.png", "slide4.png"):
        path = tmp_path / name
        path.write_bytes(name.encode())
        args.append(json.dumps({"file_path": str(path)}))
    # A new page at the threshold is useful progress and starts a fresh streak.
    calls = [args[i] for i in (0, 1, 2, 0, 1, 2, 0, 3, 1, 2, 0, 3, 1, 2)]
    from egis_agentkit.core.agent._runtime import AgentKitAgent

    agent = AgentKitAgent(
        name="page-reader",
        system_prompt="test",
        model=ScriptedModel(calls, tool_name="Read"),
        toolkit=Toolkit(tools=[Read(backend=LocalBackend())]),
        middlewares=[
            ToolLoopMiddleware(
                AgentConfig.model_validate({"toolLoop": {"repeatLimit": 4}}).tool_loop
            )
        ],
    )
    agent.state.permission_context.mode = PermissionMode.BYPASS
    results = [e for e in await run(agent) if isinstance(e, ToolResultEndEvent)]
    assert [r.state for r in results] == ["success"] * 12 + ["interrupted"]
    assert results[-1].metadata["tool_loop"]["detector"] == "image_review_no_progress"


async def run_native(tool, calls, *, settings=None, files=None, outer=False):
    from agentscope.permission import PermissionMode

    from egis_agentkit.middleware.agent._tool_loop import ToolLoopMiddleware

    prompts = []

    class RecordingModel(ScriptedModel):
        async def __call__(self, messages, tools=None, tool_choice=None):
            prompts.append(str(messages))
            return await super().__call__(messages, tools, tool_choice)

    config = AgentConfig.model_validate({"toolLoop": settings or {}})
    middlewares = [ToolLoopMiddleware(config.tool_loop)]
    if files:
        middlewares.insert(0 if outer else 1, files)
    agent = Agent(
        name="native",
        system_prompt="test",
        model=RecordingModel([json.dumps(args) for args in calls], tool.name),
        toolkit=Toolkit(tools=[tool]),
        middlewares=middlewares,
    )
    agent.state.permission_context.mode = PermissionMode.BYPASS
    events = await run(agent)
    results = [e for e in events if isinstance(e, ToolResultEndEvent)]
    return results, prompts, events[-1].finished_reason


async def test_empty_windows_warn_then_block_only_the_exhausted_source(tmp_path):
    from agentscope.tool import Bash

    (tmp_path / "input").write_text("match\n" + "line\n" * 100)
    bash = Bash(cwd=tmp_path)
    calls = [
        {
            "command": f"grep -A 60 match input | sed -n '{i},{i + 6}p'",
            "description": f"window {i}",
        }
        for i in range(62, 74, 2)
    ]
    assert not await bash.check_read_only(calls[0])
    results, prompts, end = await run_native(
        bash, [*calls, {"command": "head -n 1 input"}]
    )
    assert "连续 3 次空读" in prompts[3] and "连续 3 次空读" not in prompts[2]
    assert [r.state for r in results] == ["success"] * 5 + ["error", "success"]
    assert results[5].metadata["tool_loop"]["detector"] == "empty_read"
    assert end == "completed"
    assert not await bash.check_read_only(calls[0])


async def test_repeating_a_blocked_read_cannot_spin_on_the_denial(tmp_path):
    from agentscope.tool import Read

    path = tmp_path / "empty"
    path.write_text("")
    results, _, end = await run_native(
        Read(),
        [{"file_path": str(path), "offset": i} for i in range(1, 13)],
        settings={"emptyReadWarningLimit": 1, "emptyReadLimit": 2},
    )
    assert [r.state for r in results] == ["success"] * 2 + ["error", "interrupted"]
    assert end == "error"


@pytest.mark.parametrize("command", ["head -n 1 input", 'sed -n "{i}p" input'])
async def test_same_text_across_windows_and_description_only_repeats(tmp_path, command):
    from agentscope.tool import Bash

    (tmp_path / "input").write_text("line\n" * 30)
    calls = [
        {"command": command.format(i=i), "description": f"read {i}"}
        for i in range(1, 13)
    ]
    results, prompts, end = await run_native(Bash(cwd=tmp_path), calls)
    assert "连续 5 次读到相同内容" in prompts[5]
    assert len(results) == 11 and results[-1].state == "interrupted"
    assert end == "error"


async def test_new_source_changed_output_and_writes_are_not_empty_read_loops(tmp_path):
    from agentscope.tool import Bash

    (tmp_path / "input").write_text("".join(f"{i}\n" for i in range(20)))
    for i in range(12):
        (tmp_path / f"empty{i}").write_text("")
    commands = [
        *(f"sed -n '{i}p' input" for i in range(1, 13)),
        *(f"sed -n '1,2p' empty{i}" for i in range(12)),
        *("sed -n '1p' input >> output" for _ in range(12)),
        *("sed -n '40p' input" for _ in range(4)),
        "sed -n '1p' input",
        *("sed -n '50p' input" for _ in range(4)),
    ]
    results, _, end = await run_native(
        Bash(cwd=tmp_path), [{"command": c} for c in commands]
    )
    assert len(results) == len(commands) and all(r.state == "success" for r in results)
    assert (tmp_path / "output").read_text() == "0\n" * 12
    assert end == "completed"


@pytest.mark.parametrize("outer", [False, True])
async def test_file_progress_distinguishes_repeated_edit_from_real_work(
    storage, tmp_path, outer
):
    from types import SimpleNamespace

    from agentscope.tool import Bash
    from runtime_helpers import file_middleware
    from test_domain import identities
    from test_workspace_service import make_workspace

    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    pid = (await svc.projects.create(alice, "loop"))["id"]
    scope = SimpleNamespace(user_id=alice.user_id, project_id=pid, session_id="test")
    files = file_middleware(svc.changes, scope)
    work = svc.files.area_root(alice.user_id, pid, "work")
    work.mkdir(parents=True, exist_ok=True)
    (work / "item.txt").write_text("old")
    edit = """python3 -c 'from pathlib import Path; p=Path("item.txt"); p.write_text(p.read_text().replace("old","new"))'"""
    commands = ["printf x >> log.txt"] * 12 + [edit] * 12
    results, _, end = await run_native(
        Bash(cwd=work),
        [{"command": c, "description": str(i)} for i, c in enumerate(commands)],
        files=files,
        outer=outer,
    )
    assert (work / "log.txt").read_text() == "x" * 12
    assert (work / "item.txt").read_text() == "new"
    assert [r.state for r in results] == ["success"] * 18 + ["interrupted"]
    assert results[-1].metadata["tool_loop"]["detector"] == "unchanged_write"
    assert end == "error"


async def test_empty_read_ignores_stderr_discard_but_not_side_effects(tmp_path):
    from agentscope.tool import Bash

    (tmp_path / "input").write_text("match\n")
    calls = [
        {"command": f"grep match input | sed -n {i},{i + 1}p 2>/dev/null"}
        for i in range(5, 11)
    ]
    results, _, _ = await run_native(Bash(cwd=tmp_path), calls)
    assert results[-1].metadata["tool_loop"]["detector"] == "empty_read"


async def test_grep_no_matches_counts_empty_pages_but_not_new_patterns(tmp_path):
    from agentscope.tool import Grep

    (tmp_path / "input").write_text("a\n")
    calls = [
        {"path": str(tmp_path), "pattern": q, "offset": i}
        for i, q in enumerate(["first"] * 4 + ["second"] * 6)
    ]
    results, _, _ = await run_native(Grep(), calls)
    assert [r.state for r in results] == ["success"] * 9 + ["error"]
    assert results[-1].metadata["tool_loop"]["detector"] == "empty_read"


async def test_repeated_shell_with_unverified_effect_warns_without_stopping(tmp_path):
    from agentscope.tool import Bash

    results, prompts, end = await run_native(
        Bash(cwd=tmp_path), [{"command": "printf x >> log"}] * 12
    )
    assert len(results) == 12 and end == "completed"
    assert "请先核实实际进展" in prompts[5]
    assert (tmp_path / "log").read_text() == "x" * 12


async def test_write_diff_proves_no_change_with_custom_limit(tmp_path):
    from agentscope.tool import Write

    path = tmp_path / "doc"
    calls = [
        {"file_path": str(path), "content": text} for text in ("a", "b", "b", "b", "b")
    ]
    results, _, end = await run_native(
        Write(), calls, settings={"unchangedWriteLimit": 2}
    )
    assert [r.state for r in results] == ["success"] * 4 + ["interrupted"]
    assert results[-1].metadata["tool_loop"]["detector"] == "unchanged_write"
    assert end == "error"


@pytest.mark.parametrize("missing", ["before_partial", "after_partial", "failed"])
async def test_incomplete_scan_is_not_evidence_of_an_unchanged_write(
    tmp_path, monkeypatch, missing
):
    from contextlib import asynccontextmanager

    from egis_agentkit.service.project._file_manager import ProjectFileManager

    manager = ProjectFileManager(None, tmp_path)

    @asynccontextmanager
    async def locked(_):
        yield None

    async def observe(*args, before=None, **kwargs):
        if missing == "failed" and before is not None:
            raise OSError("scan unavailable")
        partial = "before_partial" if before is None else "after_partial"
        return {}, missing == partial

    monkeypatch.setattr(manager, "locked", locked)
    monkeypatch.setattr(manager, "_observe_locked", observe)
    async with manager.track_changes("user", "project", "session", "reply") as result:
        pass
    assert "changed" not in result


async def test_empty_read_streak_resets_when_the_model_uses_new_information(tmp_path):
    from agentscope.tool import Bash

    (tmp_path / "input").write_text("line\n")
    calls = [
        {"command": f"sed -n '{line}p' input"} for line in [2, 3, 4, 5, 1, 6, 7, 8, 9]
    ]
    results, prompts, end = await run_native(Bash(cwd=tmp_path), calls)
    assert end == "completed" and all(r.state == "success" for r in results)
    assert "次空读" in prompts[4] and "次空读" not in prompts[5]
