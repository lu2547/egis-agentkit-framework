"""Directory browsing must not depend on change tracking or file content."""

import asyncio

import pytest
from test_domain import identities
from test_workspace_service import make_workspace

from egis_agentkit.errors import Conflict, Forbidden, InvalidRequest, NotFound
from egis_agentkit.storage._directory import PosixDirectory
from egis_agentkit.storage.project._files import ProjectFileStorage


@pytest.mark.parametrize("area", ["uploads", "work", "artifacts"])
def test_folder_creation_and_batch_delete(tmp_path, area, monkeypatch):
    files = ProjectFileStorage(tmp_path)
    files.initialize_project("alice", "p")
    scope = ("alice", "p", area)
    folder = files.create_folder(*scope, "", "资料")
    assert folder["is_directory"] and folder["modified_at"]
    assert files.create_folder(*scope, "资料", "草稿")["path"] == "资料/草稿"
    with pytest.raises(Conflict):
        files.create_folder(*scope, "", "资料")
    with pytest.raises(NotFound):
        files.create_folder(*scope, "不存在", "草稿")
    files.write("alice", "p", "资料/草稿/初稿.md", b"x", area=area)
    files.write("alice", "p", "资料/旧版.md", b"y", area=area)
    files.write("alice", "p", "资料/保留.md", b"z", area=area)
    with pytest.raises(Conflict):
        files.create_folder(*scope, "资料", "旧版.md")
    original = files._remove_entry

    def remove(parent, name):
        if name == "旧版.md":
            raise PermissionError("internal path")
        original(parent, name)

    monkeypatch.setattr(files, "_remove_entry", remove)
    result = files.remove_many(*scope, "资料", ["草稿", "旧版.md", "草稿"])
    assert result["deleted"] == ["资料/草稿"]
    assert [item["path"] for item in result["failed"]] == ["资料/旧版.md"]
    assert "internal path" not in str(result)
    assert {f["name"] for f in files.list(*scope, "资料")} == {"旧版.md", "保留.md"}


def test_folder_actions_validate_every_name_before_deleting(tmp_path):
    files = ProjectFileStorage(tmp_path)
    files.initialize_project("alice", "p")
    scope = ("alice", "p", "uploads")
    root = files.project_root("alice", "p")
    (root / "keep").write_bytes(b"data")
    (root / "link").symlink_to(tmp_path)
    for name in ["", ".", "..", "../up", "/abs", "a/b", "a\\b", ".work",
                 ".memory", "ARTIFACTS", ".agentkit-probes"]:
        with pytest.raises((Forbidden, InvalidRequest)):
            files.create_folder(*scope, "", name)
        with pytest.raises((Forbidden, InvalidRequest)):
            files.remove_many(*scope, "", ["keep", name])
        assert (root / "keep").read_bytes() == b"data"
    for parent in ["link", "../", ".work", "artifacts"]:
        with pytest.raises(Forbidden):
            files.create_folder(*scope, parent, "new")
        with pytest.raises(Forbidden):
            files.remove_many(*scope, parent, ["keep"])
    assert not (tmp_path / "new").exists()


async def test_artifact_browsing_never_waits_for_writer_or_scans(
    storage, tmp_path, monkeypatch
):
    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    pid = (await svc.projects.create(alice, "无锁浏览"))["id"]
    svc.files.write("alice", pid, "folder/slide.svg", b"svg", area="artifacts")
    async with svc.workspace.locked([pid]):
        for options in ({"limit": 50}, {}, {"recursive": True}):
            result = await asyncio.wait_for(
                svc.workspace.list_project_files(
                    alice, pid, "artifacts", "folder", **options
                ),
                timeout=1,
            )
            assert [f["name"] for f in result["items"]] == ["slide.svg"]
    monkeypatch.setattr(svc.files, "scan", lambda *_: pytest.fail("列表不应扫描项目"))
    page = await svc.workspace.list_project_files(
        alice, pid, "artifacts", "folder", limit=1
    )
    assert page["items"][0]["path"] == "folder/slide.svg"


def test_directory_page_limits_metadata_reads_and_preserves_file_boundaries(
    tmp_path, monkeypatch
):
    files = ProjectFileStorage(tmp_path)
    files.initialize_project("alice", "p")
    root = files.project_root("alice", "p")
    (root / "目录").mkdir()
    (root / ".memory").mkdir()
    (root / ".agentkit-probes").mkdir()
    (root / "link").symlink_to(root / "目录")
    for n in range(150):
        (root / f"{n:03}.md").write_bytes(b"data")
    # APFS 不能创建原始字节文件名，模拟 NAS 返回的目录条目。
    original_names = PosixDirectory.typed_names

    def nas_names(directory):
        yield False, "bad-\udcff"
        yield from original_names(directory)

    monkeypatch.setattr(PosixDirectory, "typed_names", nas_names)
    stats = []
    original = PosixDirectory.stat

    def count(directory, name=None):
        stats.append(name)
        return original(directory, name)

    monkeypatch.setattr(PosixDirectory, "stat", count)
    first = files.list_page("alice", "p", "uploads", limit=3)
    assert [f["name"] for f in first["items"]] == ["目录", "000.md", "001.md"]
    assert 3 <= len(stats) <= 4
    (root / "000.md").unlink()
    second = files.list_page(
        "alice", "p", "uploads", limit=100, cursor=first["next_cursor"]
    )
    last = files.list_page(
        "alice", "p", "uploads", limit=100, cursor=second["next_cursor"]
    )
    assert [f["name"] for f in second["items"] + last["items"]] == [
        f"{n:03}.md" for n in range(2, 150)
    ]
    assert last["next_cursor"] is None
    with pytest.raises(Forbidden):
        files.list_page("alice", "p", "uploads", "../secret", limit=1)
    with pytest.raises(InvalidRequest):
        files.list_page("alice", "p", "uploads", cursor="bad", limit=1)


def test_concurrent_deletion_does_not_break_paging(tmp_path, monkeypatch):
    files = ProjectFileStorage(tmp_path)
    for name in ("a", "b", "c"):
        files.write("alice", "p", name, b"data")
    original = PosixDirectory.stat

    def removing(directory, name):
        if name == "a":
            directory.unlink(name)
        return original(directory, name)

    monkeypatch.setattr(PosixDirectory, "stat", removing)
    first = files.list_page("alice", "p", "work", limit=1)
    assert [f["name"] for f in first["items"]] == ["b"]
    second = files.list_page("alice", "p", "work", limit=1, cursor=first["next_cursor"])
    assert [f["name"] for f in second["items"]] == ["c"]


async def test_changes_default_off_keeps_artifacts_without_project_scans(
    storage, tmp_path, monkeypatch
):
    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    pid = (await svc.projects.create(alice, "关闭变更"))["id"]
    original = svc.files.scan

    def scan(*args, **kwargs):
        assert kwargs.get("artifacts_only"), "关闭变更后不应扫描整个项目"
        return original(*args, **kwargs)

    monkeypatch.setattr(svc.files, "scan", scan)
    await svc.workspace.upload_project_file(alice, pid, "data.txt", b"source")
    with pytest.raises(Forbidden, match="变更"):
        await svc.workspace.project_file_changes(alice, pid)
    await svc.workspace.delete_project_file(alice, pid, "uploads", "data.txt")
    async with svc.workspace.track_changes("alice", pid, "session", "reply"):
        svc.files.write("alice", pid, "scratch.txt", b"scratch", area="work")
        svc.files.write("alice", pid, "report.txt", b"report", area="artifacts")
    await svc.workspace.finalize_reply("alice", pid, "session", "reply")
    artifacts = await svc.workspace.reply_artifacts("alice", pid, "session")
    assert [f["path"] for f in artifacts] == ["report.txt"]
    assert {row["area"] for row in (await svc.workspace.list_changes(pid))["items"]} == {
        "artifacts"
    }


async def test_readonly_shell_does_not_scan_project_when_changes_paused(
    storage, tmp_path, monkeypatch
):
    from types import SimpleNamespace

    from agentscope.tool import Bash
    from runtime_helpers import file_middleware
    from test_tool_loop import run_native

    _, _, alice, _ = await identities(storage)
    svc = make_workspace(storage, tmp_path)
    pid = (await svc.projects.create(alice, "只读工具"))["id"]
    scope = SimpleNamespace(user_id=alice.user_id, project_id=pid, session_id="s")
    files = file_middleware(svc.workspace, scope)
    work = svc.files.area_root(alice.user_id, pid, "work")
    svc.files.write("alice", pid, "item.txt", b"hello", area="work")
    original = svc.files.scan
    full_scans = []

    def count_scans(*args, **kwargs):
        if not kwargs.get("artifacts_only"):
            full_scans.append(args)
        return original(*args, **kwargs)

    monkeypatch.setattr(svc.files, "scan", count_scans)
    results, _, end = await run_native(
        Bash(cwd=work), [{"command": "cat item.txt"}], files=files
    )
    assert results[0].state == "success" and end == "completed"
    assert not full_scans
