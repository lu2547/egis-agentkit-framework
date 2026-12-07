from types import SimpleNamespace

import pytest
from agentscope.permission import PermissionContext, PermissionEngine, PermissionMode
from sandbox_helpers import TestSandboxClient

from egis_agentkit.client.nacos._settings import SandboxWorkspaceConfig
from egis_agentkit.core.workspace._egis_sandbox_workspace import EgisSandboxWorkspace
from egis_agentkit.storage.project._files import ProjectFileStorage


@pytest.mark.asyncio
async def test_scheduled_mounts_and_bash_policy(tmp_path):
    files = ProjectFileStorage(tmp_path)
    ws = EgisSandboxWorkspace(
        user_id="alice",
        agent_id="agent",
        project_id="demo",
        session_id="run",
        files=files,
        client=TestSandboxClient(),
        settings=SandboxWorkspaceConfig(),
        scheduled=True,
    )
    project = files.project_root("alice", "demo")
    files.initialize_project("alice", "demo", scheduled=True)
    mounts = {m.target: m for m in ws.build_mounts()}
    assert mounts[str(project)].read_only
    allowed = {project / ".work/schedules", project / "artifacts/schedules"}
    assert {path for path in allowed if path.is_dir()} == allowed
    assert {
        m.target
        for m in mounts.values()
        if m.target.startswith(str(project)) and not m.read_only
    } == {str(path) for path in allowed}
    ws._backend = ws.client.backend
    bash = next(tool for tool in await ws.get_builtin_tools() if tool.name == "Bash")
    engine = PermissionEngine(PermissionContext(mode=PermissionMode.DONT_ASK))
    for command in (
        'which crontab at systemctl 2>/dev/null; echo "---"; crontab -l 2>&1 | head -20; ls .',
        "python3 -c 'print(17)'",
        "echo hello > result.txt",
    ):
        decision = await engine.check_permission(bash, {"command": command})
        assert decision.behavior.value == "allow"
    assert not await bash.check_read_only({"command": "echo hello > result.txt"})


@pytest.mark.asyncio
async def test_schedule_permissions_keep_read_access_to_whole_project(tmp_path):
    from egis_agentkit.errors import Forbidden
    from egis_agentkit.middleware.resource._tool_access_middleware_impl import (
        ToolAccessMiddleware,
    )

    work, artifacts = tmp_path / ".work/schedules", tmp_path / "artifacts/schedules"
    work.mkdir(parents=True)
    artifacts.mkdir(parents=True)
    scope = SimpleNamespace(workdir=work, artifacts_dir=artifacts, project_dir=tmp_path)
    check = ToolAccessMiddleware(
        scope, validate_access=None, may_send_team_message=None
    )
    for tool in ("Read", "Glob", "Grep"):
        await check._check_file_path(tool, {"path": str(tmp_path / "agenda.txt")})
    for path in (work / "notes", artifacts / "report"):
        await check._check_file_path("Write", {"file_path": str(path)})
    for tool in ("Write", "Edit"):
        for path in (
            tmp_path / "agenda",
            work.parent / "old",
            artifacts.parent / "old",
        ):
            with pytest.raises(Forbidden):
                await check._check_file_path(tool, {"file_path": str(path)})


@pytest.mark.asyncio
async def test_scheduled_native_file_writes_are_anchored_in_nas(tmp_path):
    from egis_agentkit.core.workspace._egis_sandbox_backend import ScheduledFileBackend
    from egis_agentkit.errors import Conflict, Forbidden

    files = ProjectFileStorage(tmp_path)
    files.initialize_project("alice", "demo", scheduled=True)
    project = files.project_root("alice", "demo")
    backend = ScheduledFileBackend(
        SimpleNamespace(
            egis_files=files,
            egis_user_id="alice",
            egis_project_id="demo",
            client=TestSandboxClient(),
            workdir=str(project),
        )
    )
    for path in (
        project / ".work/schedules/notes.txt",
        project / "artifacts/schedules/report.txt",
    ):
        await backend.write_file(str(path), b"first")
        await backend.write_file(str(path), b"latest")
        assert path.read_bytes() == b"latest"
    outside = project / "original"
    outside.write_bytes(b"keep")
    link = project / ".work/schedules/link"
    link.symlink_to(outside)
    with pytest.raises(Conflict):
        await backend.write_file(str(link), b"change")
    for path in (outside, link.parent / "../other"):
        with pytest.raises(Forbidden):
            await backend.write_file(str(path), b"change")
    assert outside.read_bytes() == b"keep"
    assert files.artifact_metadata("alice", "demo", ["schedules/report.txt"])


@pytest.mark.asyncio
async def test_explicit_bash_denial_and_isolation_startup_failure():
    from unittest.mock import AsyncMock

    from agentscope.permission import PermissionBehavior, PermissionRule
    from agentscope.tool import ExecResult

    from egis_agentkit.tool._scheduled_bash import ScheduledBash

    backend = AsyncMock()
    backend.exec_shell.return_value = ExecResult(
        1, b"", b"bwrap: namespace unavailable"
    )
    bash = ScheduledBash(
        backend=backend,
        project="/project",
        work="/project/.work/schedules",
        artifacts="/project/artifacts/schedules",
        skills="/skills",
    )
    context = PermissionContext(mode=PermissionMode.DONT_ASK)
    context.deny_rules["Bash"] = [
        PermissionRule(
            tool_name="Bash",
            rule_content=None,
            behavior=PermissionBehavior.DENY,
            source="session",
        )
    ]
    assert (
        await PermissionEngine(context).check_permission(
            bash, {"command": "python3 --version"}
        )
    ).behavior == PermissionBehavior.DENY
    chunks = [chunk async for chunk in bash.call("python3 --version")]
    assert "文件隔离启动失败" in str(chunks[-1].content)
    backend.exec_shell.assert_awaited_once()
    assert backend.exec_shell.await_args.args[0][0] == "/usr/bin/bwrap"


@pytest.mark.asyncio
async def test_linux_scheduled_shell_enforces_writes(tmp_path):
    import os
    import shlex

    from agentscope.tool import LocalBackend

    from egis_agentkit.tool._scheduled_bash import ScheduledBash

    if os.environ.get("EGIS_TEST_SCHEDULE_BWRAP") != "1":
        pytest.skip("requires the Linux sandbox image and unprivileged namespaces")
    project = tmp_path / "project"
    work = project / ".work/schedules"
    artifacts = project / "artifacts/schedules"
    skills = tmp_path / "skills"
    for directory in (work, artifacts, skills):
        directory.mkdir(parents=True)
    source = project / "input.txt"
    source.write_text("agenda")
    (work / "link").symlink_to(source)
    bash = ScheduledBash(
        backend=LocalBackend(),
        project=project,
        work=work,
        artifacts=artifacts,
        skills=skills,
    )
    program = f"""from pathlib import Path
assert Path({str(source)!r}).read_text() == 'agenda'
Path('notes').write_text('work')
for path in {list(map(str, (source, work / "link", work.parent / "other", artifacts.parent / "other", skills / "other")))!r}:
    try:
        Path(path).write_text('outside')
    except OSError:
        continue
    raise AssertionError(path)
"""
    command = f"python3 -c {shlex.quote(program)} && echo finished > {shlex.quote(str(artifacts / 'report'))} && ls . 2>/dev/null"
    chunks = [chunk async for chunk in bash.call(command)]
    assert chunks[-1].state != "error", chunks
    assert (work / "notes").read_text() == "work"
    assert (artifacts / "report").read_text() == "finished\n"
    assert source.read_text() == "agenda"
