"""A reply owns only files produced while its native tools execute."""
import asyncio
from types import SimpleNamespace

import pytest
from test_domain import expert, identities
from test_workspace_service import make_workspace

from egis_agentkit.client.nacos._settings import ProjectConfig
from egis_agentkit.service.agent._agent_manager import AgentManager


@pytest.mark.asyncio
async def test_reply_artifacts_survive_reload_without_claiming_old_project_files(storage, tmp_path):
    _, _, alice, bob = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    definition = await AgentManager(storage).add_definition(alice, expert())
    first = await svc.tasks.add_session(alice, definition['id'], 'private')
    second = await svc.tasks.add_session(alice, definition['id'], 'private')
    pid, sid = first['project_id'], first['session_id']
    svc.files.write('alice', pid, 'old.pptx', b'old', area='artifacts')
    svc.files.write('alice', pid, 'previous.md', b'previous work')
    async with svc.changes.track_changes('alice', pid, sid, 'reply-one'):
        svc.files.write('alice', pid, 'new.pptx', b'new', area='artifacts')
    async with svc.changes.track_changes('alice', pid, sid, 'reply-two'):
        pass
    async with svc.changes.track_changes('alice', pid, second['session_id'], 'reply-other'):
        svc.files.write('alice', pid, 'other.md', b'other', area='artifacts')
    await svc.changes.finalize_reply('alice',pid,sid,'reply-one')
    await svc.changes.finalize_reply('alice',pid,sid,'reply-two')
    await svc.changes.finalize_reply('alice',pid,second['session_id'],'reply-other')
    reloaded = make_workspace(storage, tmp_path)
    from egis_agentkit.errors import Forbidden
    with pytest.raises(Forbidden):
        await reloaded.workspace.session_artifacts(bob, sid)
    items = (await reloaded.workspace.session_artifacts(alice, sid))['items']
    assert [(row['path'], row['reply_id']) for row in items] == [('new.pptx', 'reply-one')]
    assert {row['path'] for row in (await reloaded.workspace.list_project_files(alice, pid, 'artifacts'))['items']} >= {'old.pptx', 'new.pptx', 'other.md'}
    assert [(r['path'], r['reply_id']) for r in (await reloaded.workspace.session_artifacts(alice, second['session_id']))['items']] == [('other.md', 'reply-other')]


@pytest.mark.asyncio
async def test_same_project_tools_serialize_attribution(storage, tmp_path):
    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    definition = await AgentManager(storage).add_definition(alice, expert())
    task = await svc.tasks.add_session(alice, definition['id'], 'private')
    pid, sid = task['project_id'], task['session_id']
    started = asyncio.Event()
    async def second():
        started.set()
        async with svc.changes.track_changes('alice', pid, sid, 'two'):
            svc.files.write('alice', pid, 'two.pptx', b'two', area='artifacts')
    async with svc.changes.track_changes('alice', pid, sid, 'one'):
        pending = asyncio.create_task(second())
        await started.wait()
        svc.files.write('alice', pid, 'one.pptx', b'one', area='artifacts')
    await pending
    await svc.changes.finalize_reply('alice',pid,sid,'one')
    await svc.changes.finalize_reply('alice',pid,sid,'two')
    rows = (await svc.workspace.session_artifacts(alice, sid))['items']
    assert {(r['path'], r['reply_id']) for r in rows} == {('one.pptx', 'one'), ('two.pptx', 'two')}


@pytest.mark.asyncio
async def test_project_artifacts_only_include_files_in_the_project(storage, tmp_path):
    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    definition = await AgentManager(storage).add_definition(alice, expert())
    task = await svc.tasks.add_session(alice, definition['id'], 'private')
    pid, sid = task['project_id'], task['session_id']
    outside_project = svc.files.user_root('alice') / 'artifacts' / sid
    outside_project.mkdir(parents=True)
    (outside_project / 'late.pptx').write_bytes(b'pptx')
    svc.files.write('alice', pid, 'report.pptx', b'report', area='artifacts')

    items = (await svc.workspace.list_project_files(alice, pid, 'artifacts'))['items']
    assert [r['path'] for r in items] == ['report.pptx']


@pytest.mark.asyncio
async def test_failed_tool_still_records_only_its_new_output(storage, tmp_path):
    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    definition = await AgentManager(storage).add_definition(alice, expert())
    task = await svc.tasks.add_session(alice, definition['id'], 'private')
    pid, sid = task['project_id'], task['session_id']
    with pytest.raises(RuntimeError, match='native failure'):
        async with svc.changes.track_changes('alice', pid, sid, 'reply-one'):
            svc.files.write('alice', pid, 'recovered.pptx', b'pptx', area='artifacts')
            raise RuntimeError('native failure')
    await svc.changes.finalize_reply('alice',pid,sid,'reply-one')
    assert [(r['path'], r['reply_id']) for r in (await svc.workspace.session_artifacts(alice, sid))['items']] == [('recovered.pptx', 'reply-one')]


@pytest.mark.asyncio
async def test_scan_failure_does_not_prevent_native_tool_execution(storage, tmp_path, monkeypatch):
    from egis_agentkit.errors import Conflict
    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    definition = await AgentManager(storage).add_definition(alice, expert())
    task = await svc.tasks.add_session(alice, definition['id'], 'private')
    def failed(*args):
        raise Conflict('scan limit')
    monkeypatch.setattr(svc.changes, 'scan', failed)
    executed = False
    async with svc.changes.track_changes('alice', task['project_id'], task['session_id'], 'reply-one'):
        executed = True
    assert executed
    assert (await svc.workspace.session_artifacts(alice, task['session_id']))['items'] == []


@pytest.mark.parametrize("scratch_timing", ["before", "during"])
async def test_final_edit_survives_scratch_scan_limit(
    storage, tmp_path, scratch_timing
):
    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    pid = (await svc.projects.create(alice, "PPT"))["id"]
    config = ProjectConfig.model_validate(
        {"upload": {"maxBytes": 1024}, "scan": {"maxTotalBytes": 32}, "changes": {"enabled": True}}
    )
    svc.workspace.config = SimpleNamespace(snapshot=SimpleNamespace(project=config))
    svc.files.write("alice", pid, "input.pptx", b"input", area="uploads")
    svc.files.write("alice", pid, "deck.pptx", b"old", area="artifacts")
    await svc.workspace.observe("alice", pid)
    if scratch_timing == "before":
        svc.files.write("alice", pid, "render.png", bytes(40))
    async with svc.workspace.track_changes("alice", pid, "worker", "edit"):
        if scratch_timing == "during":
            svc.files.write("alice", pid, "render.png", bytes(40))
        svc.files.write(
            "alice", pid, "deck.pptx", b"edited", area="artifacts", overwrite=True
        )
        svc.files.write("alice", pid, "another.pptx", b"file", area="artifacts")
    # A later manual write must stay unowned even when the full scan fails.
    svc.files.write(
        "alice", pid, "another.pptx", b"manual", area="artifacts", overwrite=True
    )
    await svc.workspace.finalize_reply("alice", pid, "worker", "edit")
    items = await svc.workspace.reply_artifacts("alice", pid, "worker")
    assert [(r["path"], r["reply_id"]) for r in items] == [("deck.pptx", "edit")]
    assert await svc.workspace.reply_artifacts("alice", pid, "leader") == []
    assert (await svc.workspace.list_changes(pid))["scan_error"] is not None
    assert ("uploads", "input.pptx") in await storage.project_files.fingerprints(pid)


async def test_reply_cards_are_independent_of_other_project_outputs(storage, tmp_path):
    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    definition = await AgentManager(storage).add_definition(alice, expert())
    task = await svc.tasks.add_session(alice, definition["id"], "private")
    pid, sid = task["project_id"], task["session_id"]
    async with svc.workspace.track_changes("alice", pid, sid, "edit"):
        svc.files.write("alice", pid, "final/deck.pptx", b"deck", area="artifacts")
        svc.files.write("alice", pid, "removed.xlsx", b"gone", area="artifacts")
    await svc.workspace.finalize_reply("alice", pid, sid, "edit")
    svc.files.remove("alice", pid, "artifacts", "removed.xlsx")
    svc.files.write("alice", pid, "old/intermediate.pptx", bytes(20), area="artifacts")
    config = ProjectConfig.model_validate(
        {"upload": {"maxBytes": 1024}, "delivery": {"maxTotalBytes": 8}}
    )
    svc.files.config = SimpleNamespace(snapshot=SimpleNamespace(project=config))
    items = (await svc.workspace.session_artifacts(alice, sid))["items"]
    assert [(r["path"], r["reply_id"], r["size"]) for r in items] == [
        ("final/deck.pptx", "edit", 4)
    ]


async def test_invited_expert_output_is_ready_on_its_native_reply_end(
    storage, tmp_path
):
    from agentscope.app._tool import TeamCreate
    from agentscope.app.message_bus import InMemoryMessageBus
    from agentscope.event import ReplyEndEvent
    from agentscope.message import Msg
    from agentscope.tool import ToolResponse

    from egis_agentkit.service.access._permission import PermissionService
    from egis_agentkit.service.agent._personal_manager import PersonalManager
    from egis_agentkit.service.session._preparation import SessionPreparationService
    from egis_agentkit.service.team._collaboration import TeamCollaborationService
    from egis_agentkit.service.team._invitation import apply_invitations

    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    personal = await PersonalManager(storage).get_or_add_definition(alice)
    definition = await AgentManager(storage).add_definition(alice, expert())
    reference = {
        "definition_id": definition["id"],
        "resource_view_type": "private",
        "resource_version": definition["resource_version"],
    }
    leader = await svc.tasks.add_session(alice, personal["id"], "private")
    leader_id = leader["session_id"]
    preparation = SessionPreparationService(storage, tmp_path)
    async with InMemoryMessageBus() as bus:
        await TeamCollaborationService.stage_collaborators(
            svc.tasks, alice, leader_id, bus, "request", [reference]
        )
        async with preparation.bind(leader_id) as scope:
            native = TeamCreate(
                storage, bus, SimpleNamespace(), "alice", leader_id, scope.agent_id
            )
            await apply_invitations(
                alice,
                scope,
                scope.session_record.state,
                native,
                Msg(
                    name="user",
                    role="user",
                    content=[{"type": "text", "text": "调整封面"}],
                ),
                PermissionService(storage),
            )
            await storage.update_session_state(
                "alice", scope.agent_id, leader_id, scope.session_record.state
            )
            team = await storage.get_team("alice", scope.session_record.team_id)
            (member,) = team.data.members
        async with preparation.bind(member.session_id) as worker:
            agent = SimpleNamespace(state=SimpleNamespace(reply_id="expert-edit"))

            async def edit(**kwargs):
                svc.files.write(
                    "alice", worker.project_id, "修改版.pptx", b"PPTX", area="artifacts"
                )
                yield ToolResponse(content=[])

            async def reply(**kwargs):
                tool_input = {"tool_call": SimpleNamespace(name="Bash")}
                async for _ in svc.workspace.on_acting(worker, agent, tool_input, edit):
                    pass
                yield ReplyEndEvent(
                    session_id=member.session_id, reply_id="expert-edit"
                )

            async for event in svc.workspace.on_reply(worker, agent, {}, reply):
                rows = (
                    await svc.workspace.session_artifacts(alice, member.session_id)
                )["items"]
                assert [(r["path"], r["reply_id"]) for r in rows] == [
                    ("修改版.pptx", event.reply_id)
                ]
                assert (await svc.workspace.session_artifacts(alice, leader_id))[
                    "items"
                ] == []


async def test_final_scan_failure_keeps_reply_available_without_claiming_stale_bytes(
    storage, tmp_path, monkeypatch
):
    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    pid = (await svc.projects.create(alice, "PPT"))["id"]
    async with svc.workspace.track_changes("alice", pid, "session", "edit"):
        svc.files.write("alice", pid, "deck.pptx", b"old", area="artifacts")
    svc.files.write(
        "alice", pid, "deck.pptx", b"external", area="artifacts", overwrite=True
    )

    def unavailable(*args, **kwargs):
        raise OSError("NAS temporarily unavailable")

    monkeypatch.setattr(svc.files, "scan", unavailable)
    await svc.workspace.finalize_reply("alice", pid, "session", "edit")
    assert await svc.workspace.reply_artifacts("alice", pid, "session") == []
    assert (await svc.workspace.list_changes(pid))["scan_error"] is not None


async def test_reply_end_waits_for_a_queued_background_writer(storage, tmp_path):
    from agentscope.tool import ToolResponse
    from sqlalchemy import text

    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    pid = (await svc.projects.create(alice, "PPT"))["id"]
    scope = SimpleNamespace(user_id="alice", project_id=pid, session_id="session")
    agent = SimpleNamespace(state=SimpleNamespace(reply_id="edit"))

    async def queue_writer():
        async def edit(**kwargs):
            svc.files.write("alice", pid, "deck.pptx", b"new", area="artifacts")
            yield ToolResponse(content=[])

        async for _ in svc.workspace.on_acting(
            scope, agent, {"tool_call": SimpleNamespace(name="Bash")}, edit
        ):
            pass

    async def wait_for_project_lock_waiters(count):
        query = text("""
            SELECT count(*) FROM pg_locks
            WHERE locktype = 'advisory' AND NOT granted AND objsubid = 1
              AND classid = ((hashtextextended(:pid, 0) >> 32) & 4294967295)::oid
              AND objid = (hashtextextended(:pid, 0) & 4294967295)::oid
        """)
        async with asyncio.timeout(5), storage.engine.connect() as conn:
            while await conn.scalar(query, {"pid": pid}) < count:
                await asyncio.sleep(0.01)

    # A busy project can outlive the native tool offload deadline. Queue the writer
    # first, then queue the reply's finalizer while the writer is still pending.
    async with svc.workspace.locked([pid]):
        writer = asyncio.create_task(queue_writer())
        await wait_for_project_lock_waiters(1)
        end = asyncio.create_task(
            svc.workspace.finalize_reply("alice", pid, "session", "edit")
        )
        await wait_for_project_lock_waiters(2)
    await asyncio.gather(writer, end)
    rows = await svc.workspace.reply_artifacts("alice", pid, "session")
    assert [r["path"] for r in rows] == ["deck.pptx"]
