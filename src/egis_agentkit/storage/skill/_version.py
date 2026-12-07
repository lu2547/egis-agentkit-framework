"""Store immutable Skill version files under their registered owner's workspace."""

import errno
import hashlib
import os
import re
import stat
from contextlib import suppress
from pathlib import PurePosixPath
from uuid import uuid4

from egis_agentkit.client.nacos._settings import DEFAULT_SKILL_ARCHIVE_MAX_BYTES
from egis_agentkit.core.skill._archive import (
    build_skill_archive,
    calculate_files_digest,
    unpack_skill_archive,
)
from egis_agentkit.core.skill._avatar import AVATAR_MAX_BYTES
from egis_agentkit.errors import BadRequest, Conflict, Forbidden, NotFound
from egis_agentkit.storage._directory import is_link
from egis_agentkit.storage._files import FileStorage
from egis_agentkit.storage.model._resource import validate_resource_id


class SkillVersionStorage(FileStorage):
    @staticmethod
    def _validate_version(rid, version):
        validate_resource_id(rid)
        if not isinstance(version, str) or not re.fullmatch(
            r"\d+\.\d+\.\d+(?:[-+][A-Za-z0-9.-]+)?", version
        ):
            raise Forbidden("技能版本路径无效")

    def _location(self, asset):
        rid = asset["resource_id"]
        version = asset["resource_version"]
        self._validate_version(rid, version)
        scope = asset.get("storage_scope", "owner")
        if scope not in ("owner", "shared"):
            raise Forbidden("技能存储范围无效")
        if asset["owner_type"] == "system":
            return ["common", "skills", rid, version]
        if asset["owner_type"] == "user":
            owner = self._identifier(asset["owner_id"])
            return (
                ["common", "skills", rid, version]
                if scope == "shared"
                else ["user", owner, "skills", rid, version]
            )
        raise Forbidden("技能归属无效")

    @staticmethod
    def _asset_locator(asset):
        locator = {
            key: asset[key]
            for key in (
                "resource_id",
                "resource_version",
                "owner_type",
                "owner_id",
                "checksum_sha256",
            )
        }
        if package := asset.get("payload", {}).get("publication_package"):
            locator["payload"] = {"publication_package": package}
        return {**locator, "storage_scope": asset.get("storage_scope", "owner")}

    def publish_shared(self, asset, *, max_bytes, avatar_checksum=None):
        """Publish verified personal files into common before activating grants."""
        if asset["owner_type"] != "user":
            raise Forbidden("只能发布个人技能公共副本")
        if self._nas is not None:
            return self._nas.call(
                "skill_version",
                "publish_shared",
                asset=self._asset_locator(asset),
                max_bytes=max_bytes,
                avatar_checksum=avatar_checksum,
            )
        source = {**asset, "storage_scope": "owner"}
        target = {**asset, "storage_scope": "shared"}
        self._publish_shared_package(source, target, max_bytes)
        if avatar_checksum:
            try:
                avatar = self.read_avatar(target)
            except NotFound:
                avatar = self.read_avatar(source)
                if hashlib.sha256(avatar).hexdigest() != avatar_checksum:
                    raise Conflict("技能头像摘要与版本记录不一致")
                self.write_avatar(target, avatar)
            if hashlib.sha256(avatar).hexdigest() != avatar_checksum:
                raise Conflict("技能头像摘要与版本记录不一致")

    def _publish_shared_package(self, source, target, max_bytes):
        try:
            self._load_package(target, max_bytes)
            return
        except NotFound:
            pass

        if not source.get("payload", {}).get("publication_package"):
            # An older public directory remains usable without access to its author.
            try:
                _, files, _ = self._read_version(
                    self._location(target),
                    target["checksum_sha256"],
                    max_bytes=max_bytes,
                )
            except NotFound:
                pass
            else:
                archive = build_skill_archive(files, target["resource_id"])
                self._store_package(target, archive, max_bytes)
                return
        try:
            archive = self._load_package(source, max_bytes)
        except NotFound:
            if source.get("payload", {}).get("publication_package"):
                raise
            _, files, _ = self.read(source, max_bytes=max_bytes)
            archive = build_skill_archive(files, source["resource_id"])
            archive = self._store_package(source, archive, max_bytes)
        self._store_package(target, archive, max_bytes)

    def _package_parts(self, asset):
        *parents, version = self._location(asset)
        return [*parents, f".{version}.bundle"]

    def _load_package(self, asset, max_bytes, *, verify_legacy=True):
        metadata = asset.get("payload", {}).get("publication_package")
        if metadata and metadata["expanded_size"] > max_bytes:
            raise Conflict("技能内容超过大小限制")
        # Legacy versions have only a content checksum. Validate the files inside
        # that ZIP in memory, without reading the owner's directory again.
        limit = (
            metadata["size"]
            if metadata
            else max(DEFAULT_SKILL_ARCHIVE_MAX_BYTES, 2 * max_bytes)
        )
        root = self.root.joinpath(*self._package_parts(asset))
        archive, _ = self._read_root(root, "skill.zip", max_bytes=limit)
        if metadata:
            if (
                len(archive) != metadata["size"]
                or hashlib.sha256(archive).hexdigest() != metadata["sha256"]
            ):
                raise Conflict("技能发布包摘要与版本记录不一致")
        elif verify_legacy:
            self._unpack_version(asset, archive, max_bytes)
        return archive

    def _unpack_version(self, asset, archive, max_bytes):
        try:
            files = unpack_skill_archive(archive, max_bytes)
        except BadRequest as exc:
            raise Conflict("技能发布包无效或超过大小限制") from exc
        self._validate_files(asset, files, max_bytes)
        return files

    def _store_package(self, asset, archive, max_bytes):
        def write(root):
            self._write_root(
                root, "skill.zip", archive, overwrite=False, max_bytes=len(archive)
            )
            with self.open_directory(root, []) as directory:
                directory.sync()

        if not self._install_directory(self._package_parts(asset), write):
            return self._load_package(asset, max_bytes)
        return archive

    def publish(self, asset, files=None, *, max_bytes, archive=None):
        """Install a version and retain the personal ZIP for later sharing."""
        if (files is None) == (archive is None):
            raise BadRequest("请提供技能文件或 ZIP 包")
        if self._nas is not None:
            payload = {"archive": archive} if archive is not None else {"files": files}
            return self._nas.call(
                "skill_version",
                "publish",
                asset=self._asset_locator(asset),
                max_bytes=max_bytes,
                **payload,
            )
        if files is None:
            files = self._unpack_version(asset, archive, max_bytes)
        else:
            self._validate_files(asset, files, max_bytes)
        parts = self._location(asset)
        created = self._install_files(parts, files, max_bytes)
        if not created:
            self._read_version(parts, asset["checksum_sha256"], max_bytes=max_bytes)
        if (
            asset["owner_type"] == "user"
            and asset.get("storage_scope", "owner") == "owner"
        ):
            try:
                if archive is None:
                    archive = build_skill_archive(files, asset["resource_id"])
                archive = self._store_package(asset, archive, max_bytes)
            except Exception:
                # The caller holds the per-resource write lock through registration.
                if created:
                    with self.open_directory(self.root, parts[:-1]) as parent:
                        self._remove_entry(parent, parts[-1])
                        parent.sync()
                raise
            return {
                "sha256": hashlib.sha256(archive).hexdigest(),
                "size": len(archive),
                "expanded_size": sum(map(len, files.values())),
            }

    def _validate_files(self, asset, files, max_bytes):
        if (
            "SKILL.md" not in files
            or calculate_files_digest(files) != asset["checksum_sha256"]
        ):
            raise Conflict("技能内容摘要与版本记录不一致")
        if sum(map(len, files.values())) > max_bytes:
            raise Conflict("技能内容超过大小限制")
        for name in files:
            if self._parts(name) != name.split("/"):
                raise Forbidden("技能文件路径无效")

    def _install_files(self, parts, files, max_bytes):
        def write(staged_root):
            directories = {PurePosixPath(".")}
            for name, content in files.items():
                self._write_root(
                    staged_root, name, content, overwrite=False, max_bytes=max_bytes
                )
                directories.update(PurePosixPath(name).parents)
            for directory in sorted(directories, key=lambda item: -len(item.parts)):
                with self.open_directory(staged_root, list(directory.parts)) as child:
                    child.sync()

        return self._install_directory(parts, write)

    def _install_directory(self, parts, write):
        """Atomically install a complete directory. An existing winner is immutable."""
        version = parts[-1]
        staging = f".skill-{uuid4().hex}"
        with self.open_directory(self.root, parts[:-1], create=True) as parent:
            try:
                parent.stat(version)
            except FileNotFoundError:
                pass
            else:
                # A previous process may have finished writing before the DB commit.
                return False
            parent.mkdir(staging)
            staged_root = self.root.joinpath(*parts[:-1], staging)
            try:
                write(staged_root)
                try:
                    parent.rename(staging, version)
                except OSError as exc:
                    if exc.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                        raise
                    return False
                else:
                    try:
                        parent.sync()
                    except OSError:
                        self._remove_entry(parent, version)
                        raise
                    return True
            finally:
                with suppress(FileNotFoundError):
                    self._remove_entry(parent, staging)

    def read(self, asset, *, max_bytes):
        """Read and verify every file beneath the registered version."""
        if self._nas is not None:
            return self._nas.call(
                "skill_version",
                "read",
                asset=self._asset_locator(asset),
                max_bytes=max_bytes,
            )
        parts = self._location(asset)
        try:
            return self._read_version(
                parts, asset["checksum_sha256"], max_bytes=max_bytes
            )
        except NotFound:
            if parts[0] != "common":
                raise
        return self._materialize_package(asset, parts, max_bytes)

    def _materialize_package(self, asset, parts, max_bytes):
        archive = self._load_package(asset, max_bytes, verify_legacy=False)
        files = self._unpack_version(asset, archive, max_bytes)
        if not self._install_files(parts, files, max_bytes):
            return self._read_version(
                parts, asset["checksum_sha256"], max_bytes=max_bytes
            )
        with self.open_directory(self.root, parts) as directory:
            updated_at = directory.stat().st_mtime
        return self.root.joinpath(*parts), files, updated_at

    def write_avatar(self, asset, content):
        """Persist the generated thumbnail separately from the executable skill files."""
        if self._nas is not None:
            return self._nas.call(
                "skill_version", "write_avatar", asset=asset, content=content
            )
        directory, filename = self._avatar_path(asset)
        self._write_root(
            directory,
            filename,
            content,
            overwrite=True,
            max_bytes=AVATAR_MAX_BYTES,
        )

    def read_avatar(self, asset):
        if self._nas is not None:
            return self._nas.call("skill_version", "read_avatar", asset=asset)
        directory, filename = self._avatar_path(asset)
        content, _ = self._read_root(
            directory,
            filename,
            max_bytes=AVATAR_MAX_BYTES,
        )
        return content

    def _avatar_path(self, asset):
        parts = self._location(asset)
        return self.root.joinpath(*parts[:-1], ".avatars"), f"{parts[-1]}.svg"

    def read_runtime(self, source, *, checksum, max_bytes):
        """Read only a canonical skill version with the expected digest."""
        if self._nas is not None:
            return self._nas.call(
                "skill_version",
                "read_runtime",
                source=str(source),
                checksum=checksum,
                max_bytes=max_bytes,
            )
        try:
            parts = PurePosixPath(source).relative_to(self.root).parts
        except ValueError as exc:
            raise Forbidden("技能版本不在受管目录") from exc
        if len(parts) == 5 and parts[0] == "user" and parts[2] == "skills":
            self._identifier(parts[1])
        elif len(parts) != 4 or parts[:2] != ("common", "skills"):
            raise Forbidden("技能版本不在受管目录")
        try:
            self._validate_version(*parts[-2:])
        except ValueError as exc:
            raise Forbidden("技能版本路径无效") from exc
        if parts[0] == "common":
            asset = dict(
                resource_id=parts[-2],
                resource_version=parts[-1],
                owner_type="system",
                owner_id="system",
                checksum_sha256=checksum,
            )
            return self.read(asset, max_bytes=max_bytes)[1]
        return self._read_version(parts, checksum, max_bytes=max_bytes)[1]

    def _read_version(self, parts, checksum, *, max_bytes):
        with self.open_directory(self.root, parts) as root:
            files = {}
            remaining = max_bytes

            def collect(directory, prefix=""):
                nonlocal remaining
                for name in directory.list():
                    info = directory.stat(name)
                    path = prefix + name
                    if self._parts(path) != path.split("/"):
                        raise Forbidden("技能文件路径无效")
                    if is_link(info):
                        raise Forbidden("技能目录只能包含普通文件及目录")
                    if stat.S_ISDIR(info.st_mode):
                        with directory.child(name) as child:
                            collect(child, path + "/")
                    elif stat.S_ISREG(info.st_mode):
                        item = directory.open_file(name, os.O_RDONLY)
                        with os.fdopen(item, "rb") as stream:
                            current = os.fstat(stream.fileno())
                            if not stat.S_ISREG(current.st_mode):
                                raise Forbidden("技能目录只能包含普通文件及目录")
                            if current.st_size > remaining:
                                raise Conflict("技能内容超过大小限制")
                            content = stream.read(remaining + 1)
                        remaining -= len(content)
                        if remaining < 0:
                            raise Conflict("技能内容超过大小限制")
                        files[path] = content
                    else:
                        raise Forbidden("技能目录只能包含普通文件及目录")

            try:
                collect(root)
            except OSError as exc:
                raise Forbidden("无法安全读取技能目录") from exc
            if (
                "SKILL.md" not in files
                or calculate_files_digest(files) != checksum
            ):
                raise Conflict("技能内容摘要与版本记录不一致")
            updated_at = root.stat().st_mtime
        return self.root.joinpath(*parts), files, updated_at
