"""持久化项目文件，管理项目目录和交付区域，不承担页面管理流程。

核心能力
- 定位和初始化项目输入、工作、交付目录，校验长期记忆目录。
- 读写、交付和删除项目文件，保留显式覆盖及内容并发校验。
- 按配置限额枚举文件并记录文件指纹，不查询数据库或权限。
"""

import hashlib
import os
import stat
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from egis_agentkit.client.nacos._settings import (
    ProjectContextConfig,
    ProjectDeliveryConfig,
    ProjectScanConfig,
)
from egis_agentkit.errors import AgentKitError, Conflict, Forbidden, InvalidRequest, NotFound
from egis_agentkit.storage._directory import is_link
from egis_agentkit.storage._files import FileStorage


class ProjectFileStorage(FileStorage):
    """在通用文件存储上实现项目目录、输入保护和交付规则。"""

    SCHEDULE_DIRECTORY = "schedules"
    MEMORY_DIRECTORY = ".memory"
    RESERVED = frozenset((".work", "artifacts", MEMORY_DIRECTORY))
    PROBE_DIRECTORY = ".agentkit-probes"  # 内部命名空间，禁止用于项目业务文件。

    @property
    def max_bytes(self):
        """读取当前上传及下载大小限制。"""
        return (
            self.config.snapshot.project.upload.max_bytes
            if self.config
            else self._max_bytes
        )

    def project_root(self, user_id, project_id):
        return self.user_root(user_id) / "projects" / self._identifier(project_id)

    def memory_root(self, user_id, project_id) -> Path:
        """确认已有记忆目录不经过符号链接，首次创建交给 ReMe。"""
        directory = self.project_root(user_id, project_id) / self.MEMORY_DIRECTORY
        try:
            with self.open_directory(directory, []):
                pass
        except NotFound:
            return directory
        return directory

    def initialize_project(self, user_id, project_id, *, scheduled=False):
        if self._nas is not None:
            return self._nas.call(
                "project",
                "initialize_project",
                user_id=user_id,
                project_id=project_id,
                **({"scheduled": True} if scheduled else {}),
            )
        for area in ("uploads", "work", "artifacts"):
            with self.open_directory(
                self.area_root(user_id, project_id, area, scheduled=scheduled), [], create=True
            ):
                pass

    def area_root(self, user_id, project_id, area, *, scheduled=False):
        if area not in ("work", "artifacts", "uploads"):
            raise Forbidden("非法工作区范围")
        root = self.project_root(user_id, project_id)
        if area == "uploads":
            return root
        directory = root / (".work" if area == "work" else area)
        return directory / self.SCHEDULE_DIRECTORY if scheduled else directory

    def _area_parts(self, area, path):
        if any(
            part.casefold() == self.PROBE_DIRECTORY
            for part in PurePosixPath(path).parts
        ):
            raise Forbidden("该目录由工作区就绪检查保留")
        parts = self._parts(path)
        if area == "uploads" and parts and parts[0].casefold() in self.RESERVED:
            raise Forbidden("上传资料不能访问项目内部目录")
        return parts

    def resolve(self, user_id, project_id, area, path):
        root = self.area_root(user_id, project_id, area)
        parts = self._area_parts(area, path)
        value = root.joinpath(*parts)
        # 即使是目录内部的符号链接也拒绝，避免检查后被重新指向其他位置。
        candidate = root
        for part in parts:
            candidate = candidate / part
            if candidate.is_symlink():
                raise Forbidden("不允许通过符号链接访问文件")
        if not value.resolve().is_relative_to(root.resolve()):
            raise Forbidden()
        return value

    def read(self, user_id, project_id, area, path):
        if self._nas is not None:
            return self._nas.call(
                "project",
                "read",
                user_id=user_id,
                project_id=project_id,
                area=area,
                path=path,
            )
        self._area_parts(area, path)
        return self._read_root(self.area_root(user_id, project_id, area), path)

    def write(
        self,
        user_id,
        project_id,
        path,
        content: bytes,
        *,
        area="work",
        overwrite=None,
        return_metadata=False,
    ):
        if self._nas is not None:
            return self._nas.call(
                "project",
                "write",
                user_id=user_id,
                project_id=project_id,
                path=path,
                content=content,
                area=area,
                overwrite=overwrite,
                return_metadata=return_metadata,
            )
        self._area_parts(area, path)
        root = self.area_root(user_id, project_id, area)
        target = self._write_root(root, path, content, overwrite=overwrite)
        if not return_metadata:
            return target
        relative = target.relative_to(root)
        with self.open_directory(root, relative.parts[:-1]) as directory:
            return {
                "name": relative.name,
                "path": relative.as_posix(),
                "is_directory": False,
                "size": len(content),
                "modified_at": directory.stat(relative.name).st_mtime,
            }

    def update_file(
        self,
        user_id: str,
        project_id: str,
        area: str,
        path: str,
        content: bytes,
        checksum: str,
        *,
        return_metadata: bool = False,
    ) -> Path | PurePosixPath | dict:
        """校验已读文件摘要并原子替换；调用方持有项目文件锁。"""
        if self._nas is not None:
            return self._nas.call(
                "project",
                "update_file",
                user_id=user_id,
                project_id=project_id,
                area=area,
                path=path,
                content=content,
                checksum=checksum,
                return_metadata=return_metadata,
            )
        previous, _ = self.read(user_id, project_id, area, path)
        if hashlib.sha256(previous).hexdigest() != checksum:
            raise Conflict("文件已被更新，请先下载当前编辑内容，再重新打开最新文件")
        return self.write(
            user_id,
            project_id,
            path,
            content,
            area=area,
            overwrite=True,
            return_metadata=return_metadata,
        )

    def scan(self, user_id, project_id, limits=None, *, artifacts_only=False):
        """按同一份扫描限额读取字节并计算文件指纹。"""
        if self._nas is not None:
            return self._nas.call(
                "project", "scan", user_id=user_id, project_id=project_id,
                **({"artifacts_only": True} if artifacts_only else {}),
            )
        if limits is None:
            limits = (
                self.config.snapshot.project.scan
                if self.config
                else ProjectScanConfig()
            )
        result = {}
        count = total = 0

        def walk(directory, area, prefix, depth):
            nonlocal count, total
            if depth > limits.max_depth:
                raise Conflict("文件目录过深，无法完整记录变更")
            for name in directory.list():
                normalized = name.casefold()
                reserved = (
                    area == "uploads" and not prefix and normalized in self.RESERVED
                )
                if normalized == self.PROBE_DIRECTORY or (
                    reserved and normalized == self.MEMORY_DIRECTORY
                ):
                    continue
                count += 1
                if count > limits.max_entries:
                    raise Conflict("文件数量超过变更记录扫描限制")
                path = f"{prefix}/{name}" if prefix else name
                try:
                    path_size = len(path.encode("utf-8"))
                except UnicodeEncodeError:
                    # POSIX 允许原始字节文件名，项目 API 和变更记录只接受 UTF-8。
                    continue
                info = directory.stat(name)
                if is_link(info):
                    continue
                if path_size > limits.max_path_bytes:
                    raise Conflict("文件路径过长，无法完整记录变更")
                if stat.S_ISDIR(info.st_mode):
                    with directory.child(name) as child:
                        if reserved:
                            walk(
                                child,
                                "work" if normalized == ".work" else "artifacts",
                                "",
                                depth + 1,
                            )
                        else:
                            walk(child, area, path, depth + 1)
                elif stat.S_ISREG(info.st_mode) and not reserved:
                    total += info.st_size
                    if total > limits.max_total_bytes:
                        raise Conflict("文件数量或大小超过变更记录扫描限制")
                    item = directory.open_file(name, os.O_RDONLY)
                    try:
                        before = os.fstat(item)
                        if not stat.S_ISREG(before.st_mode):
                            raise Conflict("文件在扫描期间发生变化")
                        digest = hashlib.sha256()
                        size = 0
                        while chunk := os.read(item, limits.read_chunk_bytes):
                            size += len(chunk)
                            if (
                                size > before.st_size
                                or total - info.st_size + size > limits.max_total_bytes
                            ):
                                raise Conflict("文件在扫描期间发生变化")
                            digest.update(chunk)
                        after = os.fstat(item)
                        if (before.st_size, before.st_mtime_ns, before.st_ino) != (
                            after.st_size,
                            after.st_mtime_ns,
                            after.st_ino,
                        ) or size != before.st_size:
                            raise Conflict("文件在扫描期间发生变化")
                        result[(area, path)] = (digest.hexdigest(), size)
                    finally:
                        os.close(item)

        area = "artifacts" if artifacts_only else "uploads"
        try:
            with self.open_directory(self.area_root(user_id, project_id, area), []) as directory:
                walk(directory, area, "", 1 if artifacts_only else 0)
        except NotFound:
            return result
        return result

    def context_inputs(self, user_id, project_id):
        """有界枚举项目可见输入，忽略内部目录和符号链接。"""
        if self._nas is not None:
            return self._nas.call(
                "project", "context_inputs", user_id=user_id, project_id=project_id
            )
        limits = (
            self.config.snapshot.project.context
            if self.config
            else ProjectContextConfig()
        )
        root = self.project_root(user_id, project_id)
        result = []
        remaining_directories = limits.max_directories

        def walk(directory, path):
            nonlocal remaining_directories
            remaining_directories -= 1
            children = []
            for name in sorted(directory.utf8_names()):
                normalized = name.casefold()
                if normalized == self.PROBE_DIRECTORY or (
                    not path and normalized in self.RESERVED
                ):
                    continue
                try:
                    info = directory.stat(name)
                except FileNotFoundError:
                    continue
                if is_link(info):
                    continue
                if stat.S_ISDIR(info.st_mode) and not name.startswith("."):
                    children.append(name)
                elif stat.S_ISREG(info.st_mode):
                    result.append(str(root.joinpath(*path, name)))
                    if len(result) == limits.max_files:
                        return

            for name in children:
                if not remaining_directories or len(result) == limits.max_files:
                    return
                try:
                    with directory.child(name) as child:
                        walk(child, (*path, name))
                except (FileNotFoundError, NotADirectoryError):
                    continue

        try:
            with self.open_directory(root, []) as directory:
                walk(directory, ())
        except (NotFound, Forbidden):
            pass
        return result

    def list(self, user_id, project_id, area, path="", *, recursive=False):
        if self._nas is not None:
            return self._nas.call(
                "project",
                "list",
                user_id=user_id,
                project_id=project_id,
                area=area,
                path=path,
                recursive=recursive,
            )
        root = self.area_root(user_id, project_id, area)
        self._area_parts(area, path)
        ignored = {self.PROBE_DIRECTORY}
        if area == "uploads":
            ignored.update(self.RESERVED)
        if recursive:
            return list(self._walk_files(root, path, ignored_root=ignored))
        return [
            item
            for item in self._list_root(root, path, ignored_root=ignored)
            if item["name"].casefold() != self.PROBE_DIRECTORY
        ]

    def list_page(self, user_id, project_id, area, path="", *, limit, cursor=None):
        """单层列表按目录优先、名称升序翻页。游标只参与排序，不能作为路径使用。"""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise InvalidRequest("目录每页条数应为 1 到 100")
        if cursor is not None and (
            not isinstance(cursor, str)
            or not cursor.startswith(("d:", "f:"))
            or len(cursor) <= 2
            or "/" in cursor
        ):
            raise InvalidRequest("无效的目录游标")
        root = self.area_root(user_id, project_id, area)
        parts = self._area_parts(area, path)
        if self._nas is not None:
            return self._nas.call(
                "project", "list_page", user_id=user_id, project_id=project_id,
                area=area, path=path, limit=limit, cursor=cursor,
            )
        ignored = {self.PROBE_DIRECTORY}
        if area == "uploads" and not parts:
            ignored.update(self.RESERVED)
        items = []
        last = None
        try:
            with self.open_directory(root, parts) as directory:
                # 只为当前页和一条预读记录获取大小与修改时间。
                keys = []
                for is_dir, name in directory.typed_names():
                    if name.casefold() in ignored:
                        continue
                    try:
                        name.encode("utf-8")
                    except UnicodeEncodeError:
                        continue
                    key = ("d:" if is_dir else "f:") + name
                    if cursor is None or key > cursor:
                        keys.append(key)
                keys.sort()
                for key in keys:
                    item = self._directory_item(directory, parts, key[2:])
                    if item is None or item["is_directory"] != key.startswith("d:"):
                        continue
                    if len(items) == limit:
                        return {"items": items, "next_cursor": last}
                    items.append(item)
                    last = key
        except NotFound:
            pass
        return {"items": items, "next_cursor": None}

    def artifact_metadata(self, user_id, project_id, paths):
        """只查看已关联的交付路径，不遍历其他产物或读取文件内容。"""
        result = {}
        if self._nas is not None:
            limit = self.config.snapshot.project.scan.max_entries
            for offset in range(0, len(paths), limit):
                result.update(
                    self._nas.call(
                        "project",
                        "artifact_metadata",
                        user_id=user_id,
                        project_id=project_id,
                        paths=paths[offset : offset + limit],
                    )
                )
            return result
        root = self.area_root(user_id, project_id, "artifacts")
        for path in paths:
            parts = self._area_parts("artifacts", path)
            if not parts:
                continue
            try:
                with self.open_directory(root, parts[:-1]) as directory:
                    info = directory.stat(parts[-1])
            except (NotFound, FileNotFoundError, Forbidden):
                # 历史产物可能已删除，或者其父目录已被替换为链接。
                continue
            if stat.S_ISREG(info.st_mode):
                result[path] = {
                    "name": parts[-1],
                    "path": path,
                    "is_directory": False,
                    "size": info.st_size,
                    "modified_at": datetime.fromtimestamp(
                        info.st_mtime, timezone.utc
                    ).isoformat(),
                }
        return result

    def deliver(self, user_id, project_id, path):
        """在一次交付操作中使用同一个文件大小限额。"""
        if self._nas is not None:
            return self._nas.call(
                "project", "deliver", user_id=user_id, project_id=project_id, path=path
            )
        self._area_parts("work", path)
        max_bytes = self.max_bytes
        work = self.area_root(user_id, project_id, "work")
        artifacts = self.area_root(user_id, project_id, "artifacts")
        content, _ = self._read_root(work, path, max_bytes=max_bytes)
        return self._write_root(artifacts, path, content, max_bytes=max_bytes)

    def _walk_files(self, root, path="", *, ignored_root=()):
        """按交付列表限额递归枚举，和下载一样禁止跟随符号链接。"""
        limits = (
            self.config.snapshot.project.delivery
            if self.config
            else ProjectDeliveryConfig()
        )
        count = total = 0

        def walk(relative):
            nonlocal count, total
            for item in self._list_root(root, relative, ignored_root=ignored_root):
                if item["name"].casefold() == self.PROBE_DIRECTORY:
                    continue
                count += 1
                if count > limits.max_entries:
                    raise Conflict("文件数量超过扫描限制")
                if item["is_directory"]:
                    yield from walk(item["path"])
                else:
                    total += item["size"]
                    if total > limits.max_total_bytes:
                        raise Conflict("文件大小超过扫描限制")
                    yield item

        yield from walk(path)

    def discover_deliveries(
        self, user_id, project_id, *, eligible_paths=None, deleted_after=None
    ):
        """兼容旧 NAS 客户端的扫描请求。工作文件只在显式交付时复制。"""
        return None

    def _child_path(self, area, parts, name):
        """单次目录操作只接受当前目录的直接子项，不能传入相对路径。"""
        if not isinstance(name, str) or name in ("", ".", "..") or "/" in name:
            raise InvalidRequest("请选择当前目录中的文件或文件夹")
        path = "/".join([*parts, name])
        self._area_parts(area, path)
        return path

    def create_folder(self, user_id, project_id, area, path, name):
        if self._nas is not None:
            return self._nas.call(
                "project", "create_folder", user_id=user_id, project_id=project_id,
                area=area, path=path, name=name,
            )
        root = self.area_root(user_id, project_id, area)
        parts = self._area_parts(area, path)
        self._child_path(area, parts, name)
        if not name.strip() or len(name.encode()) > 255 or any(ord(c) < 32 for c in name):
            raise InvalidRequest("文件夹名称无效或过长")
        if area == "uploads" and not parts and name == "产物":
            raise Conflict("工作空间已存在产物目录")
        with self.open_directory(root, parts) as parent:
            try:
                parent.mkdir(name)
                item = self._directory_item(parent, parts, name)
            except FileExistsError as exc:
                raise Conflict("同名文件或文件夹已存在") from exc
            except OSError as exc:
                raise AgentKitError("创建文件夹失败，请检查目录权限和存储空间", 503) from exc
            if not item or not item["is_directory"]:
                raise Conflict("文件夹已变更，请刷新目录")
            return item

    def remove_many(self, user_id, project_id, area, path, names):
        """先验证整批路径，再通过同一个目录描述符逐项删除，单独返回失败项。"""
        if self._nas is not None:
            return self._nas.call(
                "project", "remove_many", user_id=user_id, project_id=project_id,
                area=area, path=path, names=names,
            )
        root = self.area_root(user_id, project_id, area)
        parts = self._area_parts(area, path)
        if not isinstance(names, list) or not names:
            raise InvalidRequest("请选择需要删除的文件或文件夹")
        targets = {self._child_path(area, parts, name): name for name in names}
        deleted, failed = [], []
        with self.open_directory(root, parts) as parent:
            for target, name in targets.items():
                try:
                    self._remove_entry(parent, name)
                except FileNotFoundError:
                    # 子文件被并发移走时，父目录仍可能存在。
                    try:
                        parent.stat(name)
                    except FileNotFoundError:
                        deleted.append(target)
                        continue
                    except OSError:
                        pass
                    failed.append({"path": target, "message": "目录内容已变化，请刷新后重试"})
                except OSError:
                    failed.append({"path": target, "message": "删除失败，请检查目录权限或稍后重试"})
                else:
                    deleted.append(target)
        return {"deleted": deleted, "failed": failed}

    def remove(self, user_id, project_id, area, path):
        """删除项目中的文件或子目录，禁止单独删除各区域根目录。"""
        if self._nas is not None:
            return self._nas.call(
                "project",
                "remove",
                user_id=user_id,
                project_id=project_id,
                area=area,
                path=path,
            )
        parts = self._area_parts(area, path)
        if not parts:
            raise Forbidden("项目根目录、.work 和产物目录不能删除")
        with self.open_directory(
            self.area_root(user_id, project_id, area), parts[:-1]
        ) as parent:
            try:
                self._remove_entry(parent, parts[-1])
            except FileNotFoundError:
                pass  # A retry after a completed delete is idempotent.

    def write_probe_file(self, user_id, project_id, area, token, content, *, scheduled=False):
        """原子写入独立探针文件；覆盖已有内容仅限当前探针的随机身份。"""
        if self._nas is not None:
            return self._nas.call(
                "project",
                "write_probe_file",
                user_id=user_id,
                project_id=project_id,
                area=area,
                token=token,
                **({"scheduled": True} if scheduled else {}),
                content=content,
            )
        root = self.area_root(user_id, project_id, area, scheduled=scheduled)
        path = self.PROBE_DIRECTORY + "/" + self._identifier(token)
        self._write_root(root, path, content, overwrite=False, max_bytes=len(content))
        return str(root / path)

    def read_probe_file(self, user_id, project_id, area, token, size, *, scheduled=False):
        """验证沙箱写回的数据，继续复用受管存储的防符号链接检查。"""
        if self._nas is not None:
            return self._nas.call(
                "project",
                "read_probe_file",
                user_id=user_id,
                project_id=project_id,
                area=area,
                token=token,
                **({"scheduled": True} if scheduled else {}),
                size=size,
            )
        root = self.area_root(user_id, project_id, area, scheduled=scheduled)
        return self._read_root(
            root, self.PROBE_DIRECTORY + "/" + self._identifier(token), max_bytes=size
        )[0]

    def remove_probe_file(self, user_id, project_id, area, token, *, scheduled=False):
        """只清理当前探针文件，不删除保留目录或其他运行实例的探针。"""
        if self._nas is not None:
            return self._nas.call(
                "project",
                "remove_probe_file",
                user_id=user_id,
                project_id=project_id,
                area=area,
                token=token,
                **({"scheduled": True} if scheduled else {}),
            )
        root = self.area_root(user_id, project_id, area, scheduled=scheduled)
        try:
            with self.open_directory(root, [self.PROBE_DIRECTORY]) as parent:
                self._remove_entry(parent, self._identifier(token))
        except (NotFound, FileNotFoundError):
            pass

    def remove_project(self, user_id, project_id):
        """删除一个项目的目录树，遇到符号链接只移除链接本身。"""
        if self._nas is not None:
            return self._nas.call(
                "project", "remove_project", user_id=user_id, project_id=project_id
            )
        try:
            with self.open_directory(
                self.user_root(user_id) / "projects", []
            ) as parent:
                self._remove_entry(parent, self._identifier(project_id))
        except (NotFound, FileNotFoundError):
            pass
