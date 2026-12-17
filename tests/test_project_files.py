import hashlib
from pathlib import PurePosixPath

import pytest

from egis_agentkit.errors import Forbidden
from egis_agentkit.service.project._file_manager import ProjectFileManager
from egis_agentkit.storage.project._files import ProjectFileStorage


def test_remote_project_files_use_nas_for_data_and_metadata(tmp_path):
    local = ProjectFileStorage(tmp_path / "nas")
    remote = ProjectFileStorage(tmp_path / "agent")

    class Nas:
        def call(self, scope, operation, **params):
            assert scope == "project"
            return getattr(local, operation)(**params)

    remote._nas = Nas()
    remote.root = PurePosixPath(local.root.as_posix())
    remote.initialize_project("alice", "project")
    metadata = remote.write(
        "alice",
        "project",
        "nested/input.txt",
        b"notes",
        area="uploads",
        return_metadata=True,
    )
    assert metadata == {
        "name": "input.txt",
        "path": "nested/input.txt",
        "size": 5,
        "is_directory": False,
        "modified_at": metadata["modified_at"],
    }
    assert isinstance(metadata["modified_at"], float)
    page = remote.list_page("alice", "project", "uploads", "nested", limit=1)
    assert [item["path"] for item in page["items"]] == ["nested/input.txt"]
    assert page["next_cursor"] is None
    assert remote.context_inputs("alice", "project") == [
        str(local.project_root("alice", "project") / "nested/input.txt")
    ]
    assert remote.scan("alice", "project") == {
        ("uploads", "nested/input.txt"): (hashlib.sha256(b"notes").hexdigest(), 5)
    }
    assert remote.read("alice", "project", "uploads", "nested/input.txt")[0] == b"notes"
    assert not (tmp_path / "agent").exists()


def test_project_scan_and_context_exclude_project_memory_and_symlinks(tmp_path):
    files = ProjectFileStorage(tmp_path / "nas")
    upload = files.write("alice", "project", "input.txt", b"notes", area="uploads")
    root = files.project_root("alice", "project")
    memory = root / ".memory"
    memory.mkdir()
    (memory / "private.md").write_text("memory")
    (root / "link.txt").symlink_to(upload)
    assert files.context_inputs("alice", "project") == [str(upload)]
    assert set(files.scan("alice", "project")) == {("uploads", "input.txt")}


def test_project_probes_cannot_be_listed_or_delivered(tmp_path):
    files = ProjectFileStorage(tmp_path)
    path = f"{files.PROBE_DIRECTORY}/canary.md"
    files.write_probe_file("alice", "project", "work", "canary.md", b"probe")
    nested = files.area_root("alice", "project", "work") / "nested" / path
    nested.parent.mkdir(parents=True)
    nested.write_bytes(b"probe")

    assert files.list("alice", "project", "work", "nested") == []
    assert files.list("alice", "project", "work", recursive=True) == []
    with pytest.raises(Forbidden):
        files.deliver("alice", "project", path)


def test_project_layout_keeps_uploads_flat_and_reserved_areas_separate(tmp_path):
    files = ProjectFileStorage(tmp_path)
    root = tmp_path / "user/alice/projects/project"
    assert files.project_root("alice", "project") == root
    upload = files.write("alice", "project", "input.pdf", b"input", area="uploads")
    work = files.write("alice", "project", "scratch.py", b"script")
    artifact = files.write(
        "alice", "project", "report.pdf", b"report", area="artifacts"
    )
    assert upload == root / "input.pdf"
    assert work == root / ".work/scratch.py"
    assert artifact == root / "artifacts/report.pdf"
    assert [item["path"] for item in files.list("alice", "project", "uploads")] == [
        "input.pdf"
    ]
    assert [
        item["path"]
        for item in files.list("alice", "project", "uploads", recursive=True)
    ] == ["input.pdf"]
    assert set(ProjectFileManager(None, tmp_path).scan("alice", "project")) == {
        ("uploads", "input.pdf"),
        ("work", "scratch.py"),
        ("artifacts", "report.pdf"),
    }


@pytest.mark.parametrize(
    "path", [".work", ".work/secret.txt", "artifacts", "artifacts/report.txt", ".WORK/secret.txt", "Artifacts/report.txt"]
)
def test_upload_area_rejects_reserved_paths_for_all_access(tmp_path, path):
    files = ProjectFileStorage(tmp_path)
    files.write("alice", "project", "secret.txt", b"work")
    files.write("alice", "project", "report.txt", b"artifact", area="artifacts")
    operations = [
        lambda: files.write("alice", "project", path, b"overwrite", area="uploads"),
        lambda: files.read("alice", "project", "uploads", path),
        lambda: files.resolve("alice", "project", "uploads", path),
        lambda: files.list("alice", "project", "uploads", path),
        lambda: files.list("alice", "project", "uploads", path, recursive=True),
    ]
    for operation in operations:
        with pytest.raises(Forbidden):
            operation()
    assert files.read("alice", "project", "work", "secret.txt")[0] == b"work"
    assert files.read("alice", "project", "artifacts", "report.txt")[0] == b"artifact"


def test_project_removal_retains_other_projects_and_does_not_follow_links(tmp_path):
    files = ProjectFileStorage(tmp_path)
    files.write("alice", "first", "input.txt", b"input", area="uploads")
    files.write("alice", "second", "keep.txt", b"keep")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret").write_bytes(b"secret")
    (files.project_root("alice", "first") / "link").symlink_to(outside)
    files.remove_project("alice", "first")
    assert not files.project_root("alice", "first").exists()
    assert files.read("alice", "second", "work", "keep.txt")[0] == b"keep"
    assert (outside / "secret").read_bytes() == b"secret"
    assert files.list("alice", "first", "uploads") == []
    assert not files.project_root("alice", "first").exists()


def test_deliver_copies_only_the_chosen_work_file(tmp_path):
    files = ProjectFileStorage(tmp_path)
    files.write("alice", "project", "input.md", b"input", area="uploads")
    files.write("alice", "project", "copy.md", b"input")
    files.write("alice", "project", "report.md", b"report")
    files.write("alice", "project", "script.py", b"print('hello')")
    files.deliver("alice", "project", "report.md")
    assert [item["path"] for item in files.list("alice", "project", "artifacts")] == [
        "report.md"
    ]


@pytest.mark.asyncio
async def test_native_workspace_uses_project_scope_for_shared_sessions(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from runtime_helpers import sandbox_manager

    from egis_agentkit.core.session._context import session_execution_context

    manager = sandbox_manager(tmp_path, monkeypatch)
    manager.files.initialize_project("alice", "project")
    record = SimpleNamespace(origin=SimpleNamespace(type="user"))
    scope = session_execution_context.set(
        SimpleNamespace(user_id="alice", project_id="project", session_id="first", session_record=record)
    )
    try:
        first = await manager.get_workspace(
            "alice", "agent", "first", project_id="project"
        )
        session_execution_context.set(
            SimpleNamespace(user_id="alice", project_id="project", session_id="second", session_record=record)
        )
        second = await manager.get_workspace(
            "alice", "agent", "second", project_id="project"
        )
        assert first is not second
        assert first.workspace_id == second.workspace_id
        assert first.egis_project_id == "project"
        bash = next(tool for tool in await second.list_tools() if tool.name == "Bash")
        files_root = manager.files.project_root("alice", "project") / ".work"
        assert files_root.is_dir()
        chunks = [chunk async for chunk in bash.call("pwd")]
        assert str(files_root) in str(chunks)
        instructions = await second.get_instructions()
        assert str(manager.files.user_root("alice")) in instructions
    finally:
        session_execution_context.reset(scope)
        await manager.close_all()


@pytest.mark.asyncio
async def test_project_history_records_each_physical_file_once(storage, tmp_path):
    from sqlalchemy import insert

    from egis_agentkit.storage import tables as t

    async with storage.engine.begin() as conn:
        await conn.execute(
            insert(t.projects).values(
                id="project",
                owner_id="alice",
                project_name="Shared",
                created_by="alice",
                updated_by="alice",
            )
        )
    first = ProjectFileManager(storage, tmp_path)
    second = ProjectFileManager(storage, tmp_path)
    await first.observe("alice", "project")
    for area in ("uploads", "work", "artifacts"):
        first.files.write("alice", "project", "file.txt", area.encode(), area=area)
    await second.observe("alice", "project")
    changes = (await first.list_changes("project"))["items"]
    assert {(item["area"], item["path"], item["change_type"]) for item in changes} == {
        (area, "file.txt", "created") for area in ("uploads", "work", "artifacts")
    }
    assert len(changes) == 3
    await first.observe("alice", "project")
    assert (await second.list_changes("project"))["items"] == changes


@pytest.mark.asyncio
async def test_late_observation_skips_deleted_and_deleting_projects(
    storage, tmp_path, monkeypatch
):
    from sqlalchemy import insert, select

    from egis_agentkit.errors import Conflict
    from egis_agentkit.storage import tables as t

    service = ProjectFileManager(storage, tmp_path)
    async with storage.engine.begin() as conn:
        await conn.execute(
            insert(t.projects).values(
                id="deleting",
                owner_id="alice",
                project_name="Deleting",
                status_type="deleting",
                created_by="alice",
                updated_by="alice",
            )
        )
    service.files.write("alice", "deleting", "keep.txt", b"existing")
    await service.observe_safe("alice", "deleted")
    await service.observe_safe("alice", "deleting")

    def fail(*args, **kwargs):
        raise Conflict("interrupted scan")

    monkeypatch.setattr(service, "observe", fail)
    await service.observe_safe("alice", "deleted")
    await service.observe_safe("alice", "deleting")
    assert not service.files.project_root("alice", "deleted").exists()
    assert service.files.read("alice", "deleting", "work", "keep.txt")[0] == b"existing"
    async with storage.engine.connect() as conn:
        for table in (
            t.file_fingerprints,
            t.file_changes,
        ):
            assert not (await conn.execute(select(table))).all()


def test_scan_ignores_non_utf8_work_entry_and_keeps_valid_deliveries(
    tmp_path, monkeypatch
):
    from egis_agentkit.storage._directory import PosixDirectory

    files = ProjectFileStorage(tmp_path)
    files.write("alice", "project", "scratch/notes.txt", b"scratch")
    files.write("alice", "project", "修订.pptx", b"result", area="artifacts")

    # Simulate the names returned by POSIX readdir on a NAS containing a raw
    # non-UTF-8 directory name. APFS refuses to create that name on disk.
    invalid = b"scratch-\xff".decode("utf-8", "surrogateescape")
    list_directory, stat_entry = PosixDirectory.list, PosixDirectory.stat

    def nas_names(directory):
        return [
            invalid if name == "scratch" else name for name in list_directory(directory)
        ]

    def nas_stat(directory, name=None):
        return stat_entry(directory, "scratch" if name == invalid else name)

    monkeypatch.setattr(PosixDirectory, "list", nas_names)
    monkeypatch.setattr(PosixDirectory, "stat", nas_stat)
    assert set(files.scan("alice", "project")) == {("artifacts", "修订.pptx")}


def test_non_utf8_entries_are_omitted_from_lists_and_prompt(tmp_path, monkeypatch):
    from agentscope.message import SystemMsg
    from starlette.responses import JSONResponse

    from egis_agentkit.core.project._project import Project
    from egis_agentkit.storage._directory import PosixDirectory

    files = ProjectFileStorage(tmp_path)
    files.write("u", "p", "ok/报告.txt", b"x", area="uploads")
    raw = b"broken-\xff".decode("utf-8", "surrogateescape")
    files.write("u", "p", "raw-file", b"x", area="uploads")
    files.write("u", "p", "raw-dir/nested.txt", b"x", area="uploads")
    aliases = {"raw-file": raw, "raw-dir": raw + "-dir"}
    names, stat_entry = PosixDirectory.list, PosixDirectory.stat
    monkeypatch.setattr(
        PosixDirectory, "list", lambda d: [aliases.get(n, n) for n in names(d)]
    )
    originals = {alias: name for name, alias in aliases.items()}
    monkeypatch.setattr(
        PosixDirectory, "stat", lambda d, n=None: stat_entry(d, originals.get(n, n))
    )
    for recursive, visible in ((False, "ok"), (True, "ok/报告.txt")):
        items = files.list("u", "p", "uploads", recursive=recursive)
        assert [item["path"] for item in items] == [visible]
        JSONResponse(items)
    paths = files.context_inputs("u", "p")
    assert paths == [str(files.project_root("u", "p") / "ok/报告.txt")]
    prompt = Project.build_context(tmp_path, tmp_path, paths, "")
    SystemMsg(name="system", content=prompt).model_dump_json()
    with pytest.raises(Forbidden):
        files.list("u", "p", "uploads", raw)
