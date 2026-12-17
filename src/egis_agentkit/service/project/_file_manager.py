"""管理项目文件操作、扫描基线、变化流水、交付和回复产物。

核心能力
- 页面文件操作校验项目范围；物理文件与记录交给 Storage。
- 工具期间记录会话/回复归属，在 REPLY_END 前汇总产物。
- 预览由 DocumentPreviewService 执行。
"""

import asyncio
import hashlib
import json
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from agentscope.event import ReplyEndEvent
from agentscope.tool import ToolResponse

from egis_agentkit.client._tracing import trace_phase
from egis_agentkit.client.nacos._settings import (
    ProjectChangesConfig,
    ProjectScanConfig,
    ProjectWorkbookConfig,
)
from egis_agentkit.core.agent._tool_progress import record_project_change
from egis_agentkit.errors import Conflict, Forbidden, InvalidRequest
from egis_agentkit.service.project._document_preview import DocumentPreviewService
from egis_agentkit.service.project._project_manager import ProjectManager
from egis_agentkit.storage.model import User
from egis_agentkit.storage.project._files import ProjectFileStorage


class ProjectFileManager:
    """统一管理项目文件、变化记录和回复产物，所有 SQL 与文件 IO 通过 Storage。"""

    def __init__(
        self,
        storage,
        root,
        *,
        files=None,
        projects=None,
        sessions=None,
        preview=None,
        config_provider=None,
    ):
        self.storage = storage
        self.config = config_provider
        self.files = (
            files
            if files is not None
            else ProjectFileStorage(root, config_provider=config_provider)
        )
        self.projects = (
            projects
            if projects is not None
            else ProjectManager(
                storage, root, files=self.files, config_provider=config_provider
            )
        )
        self.sessions = sessions
        self.preview = (
            preview
            if preview is not None
            else DocumentPreviewService(config_provider=config_provider)
        )

    async def get_preview_options(self, user, project_id) -> dict:
        """校验项目访问权后返回文件引用限制；不暴露连接配置和密钥。"""
        async with self.projects.guard(user, project_id):
            return self.preview.get_config().reference.model_dump(by_alias=True)

    @property
    def max_upload_bytes(self):
        return self.files.max_bytes

    async def project_file_changes(self, user, project_id, cursor=None, limit=None):
        """观察所属项目后返回文件变更页。"""
        async with self.projects.guard(user, project_id):
            if not self._change_settings().enabled:
                raise Forbidden("工作空间变更功能已暂停")
            await self.observe_safe(user.user_id, project_id)
            return await self.list_changes(project_id, cursor, limit)

    async def list_project_files(
        self, user, project_id, area="uploads", path="", recursive=False, *,
        limit=None, cursor=None,
    ):
        """只读浏览不刷新指纹，避免等待同项目写工具持有的文件锁。"""
        if recursive and (limit is not None or cursor is not None):
            raise InvalidRequest("递归文件列表不支持目录分页")
        async with self.projects.guard(user, project_id):
            if limit is not None or cursor is not None:
                page = await asyncio.to_thread(
                    self.files.list_page, user.user_id, project_id, area, path,
                    limit=50 if limit is None else limit, cursor=cursor,
                )
                return {
                    "items": [dict(item, area=area) for item in page["items"]],
                    "next_cursor": page["next_cursor"],
                    "area": area,
                    "path": path,
                }
            items = await asyncio.to_thread(
                self.files.list,
                user.user_id,
                project_id,
                area,
                path,
                recursive=recursive,
            )
            return {
                "items": [{**item, "area": area} for item in items],
                "area": area,
                "path": path,
            }

    async def session_artifacts(self, user, sid):
        """按会话所有者返回仍存在的回复产物。"""
        session = await self.sessions.get_session_record(user, sid, require_use=False)
        project_id = session.state.middle_context["egis_agentkit"]["project_id"]
        async with self.projects.guard(user, project_id):
            return {"items": await self.reply_artifacts(user.user_id, project_id, sid)}

    async def read_project_file(self, user, project_id, area, path):
        async with self.projects.guard(user, project_id):
            return await asyncio.to_thread(
                self.files.read, user.user_id, project_id, area, path
            )

    async def update_project_file(
        self,
        user: User,
        project_id: str,
        area: str,
        path: str,
        content: bytes,
        checksum: str,
    ) -> dict[str, Any]:
        """保存页面编辑结果：校验归属、检测文件冲突、替换文件并记录变更。"""
        if len(checksum) != hashlib.sha256().digest_size * 2 or any(
            char not in "0123456789abcdef" for char in checksum
        ):
            raise InvalidRequest("保存必须携带打开文件时的 SHA-256 摘要")
        # 1. 项目管理校验用户归属，建立保存前的变化基线。
        async with self.projects.guard(user, project_id):
            await self.observe_safe(user.user_id, project_id)
            # 2. Storage 在锁内检测旧摘要，拒绝覆盖其他编辑者的新内容。
            async with self.locked([project_id]):
                metadata = await asyncio.to_thread(
                    self.files.update_file,
                    user.user_id,
                    project_id,
                    area,
                    path,
                    content,
                    checksum,
                    return_metadata=True,
                )
            # 3. 页面编辑不归属于任何 Agent 回复，只记录普通文件变更。
            await self.observe_safe(user.user_id, project_id)
            return {
                **metadata,
                "area": area,
                "checksum": hashlib.sha256(content).hexdigest(),
            }

    async def get_workbook_options(self, user: User, project_id: str) -> dict[str, Any]:
        """返回工作簿编辑限制，不包含服务端密钥。"""
        async with self.projects.guard(user, project_id):
            config = (
                self.config.snapshot.project.workbook
                if self.config
                else ProjectWorkbookConfig()
            )
            return config.model_dump(by_alias=True)

    async def create_project_folder(self, user, project_id, area, path, name):
        """创建空目录。文件变更基线只记录普通文件。"""
        async with self.projects.guard(user, project_id):
            async with self.locked([project_id]):
                folder = await asyncio.to_thread(
                    self.files.create_folder, user.user_id, project_id, area, path, name
                )
            return {**folder, "area": area}

    async def delete_project_files(self, user, project_id, area, path, names):
        async with self.projects.guard(user, project_id):
            await self.observe_safe(user.user_id, project_id)
            async with self.locked([project_id]):
                result = await asyncio.to_thread(
                    self.files.remove_many, user.user_id, project_id, area, path, names
                )
            await self.observe_safe(user.user_id, project_id)
            return result

    async def delete_project_file(self, user, project_id, area, path):
        """先建立基线，删除文件后保存变更。"""
        async with self.projects.guard(user, project_id):
            if self._change_settings().enabled:
                await self.observe(user.user_id, project_id)
            async with self.locked([project_id]):
                await asyncio.to_thread(
                    self.files.remove, user.user_id, project_id, area, path
                )
            if self._change_settings().enabled:
                await self.observe(user.user_id, project_id)

    async def upload_project_file(
        self,
        user,
        project_id,
        filename,
        content: bytes,
        area="uploads",
        path="",
        *,
        overwrite=False,
    ):
        """校验项目范围，在文件锁内写入并观察变更。"""
        if area != "uploads":
            raise Forbidden("上传只能保存到项目根目录")
        await self.projects.get(user, project_id)
        filename = Path(filename or "upload").name
        async with self.projects.guard(user, project_id):
            await self.observe_safe(user.user_id, project_id)
            async with self.locked([project_id]):
                metadata = await asyncio.to_thread(
                    self.files.write,
                    user.user_id,
                    project_id,
                    "/".join(filter(None, [path, filename])),
                    content,
                    area="uploads",
                    overwrite=overwrite,
                    return_metadata=True,
                )
            await self.observe_safe(user.user_id, project_id)
            return {**metadata, "area": "uploads"}

    async def deliver_project_file(self, user, project_id, path):
        """交付所属项目的工作文件并记录变更。"""
        async with self.projects.guard(user, project_id):
            await self.observe_safe(user.user_id, project_id)
            async with self.locked([project_id]):
                target = await asyncio.to_thread(
                    self.files.deliver, user.user_id, project_id, path
                )
            await self.observe_safe(user.user_id, project_id)
            return {
                "path": target.relative_to(
                    self.files.area_root(user.user_id, project_id, "artifacts")
                ).as_posix(),
                "area": "artifacts",
            }

    async def preview_project_document(
        self, user, project_id, area, path, *, checksum=None, page=None
    ):
        async with self.projects.guard(user, project_id):
            content, _ = await asyncio.to_thread(
                self.files.read, user.user_id, project_id, area, path
            )
            if checksum is not None and hashlib.sha256(content).hexdigest() != checksum:
                raise Conflict("源文件已更新，请重新打开后预览")
        # 原件已在项目生命周期锁内读取并校验；转换不再占用项目数据库连接。
        return await self.preview.convert(
            content, path, **({"page": page} if page is not None else {})
        )

    def locked(self, project_ids):
        """串行修改项目文件，并共享变更记录使用的锁。"""
        return self.storage.project_files.locked(project_ids)

    def scan(self, user_id, project_id, limits=None):
        """取得用于变更记录的文件指纹。"""
        return self.files.scan(user_id, project_id, limits)

    async def _observe_locked(
        self,
        workspace,
        user_id,
        project_id,
        limits,
        *,
        before=None,
        session_id=None,
        reply_id=None,
        allow_partial=False,
        artifacts_only=False,
        keep_history=True,
    ):
        """保存同一范围的前后指纹；全项目超限时仍可单独核对本轮交付。"""
        if before is None:
            state = await workspace.scan_state(user_id, project_id)
            if state is None:
                return None
            previous = state["fingerprints"]
            initialized, has_error = state["initialized"], state["has_error"]
        else:
            previous, artifacts_only = before
            initialized, has_error = True, False

        error = None
        if not artifacts_only:
            try:
                current = await asyncio.to_thread(
                    self.scan, user_id, project_id, limits
                )
            except Conflict as exc:
                if not allow_partial:
                    raise
                artifacts_only, error = True, str(exc)
        if artifacts_only:
            current = await asyncio.to_thread(
                self.files.scan, user_id, project_id, limits, artifacts_only=True
            )
        # 关闭历史时，Shell 仍需临时比较完整快照来区分实际写入和原地空转。
        # 只持久化交付所需的产物指纹与归属，排除输入文件和 .work。
        snapshot = current, artifacts_only
        if artifacts_only or not keep_history:
            current = {
                key: value for key, value in current.items() if key[0] == "artifacts"
            }
            previous = {
                key: value for key, value in previous.items() if key[0] == "artifacts"
            }

        changes = self._make_changes(
            project_id,
            previous if initialized else {**current, **previous},
            current,
            session_id=session_id,
            reply_id=reply_id,
        )
        await workspace.save_observation(
            user_id,
            project_id,
            current,
            changes,
            previous=previous,
            initialized=initialized or artifacts_only or not keep_history,
            has_error=has_error and not artifacts_only and keep_history,
        )
        if error is not None:
            await workspace.record_scan_error(user_id, project_id, error)
        return snapshot

    @asynccontextmanager
    async def track_changes(
        self, user_id, project_id, session_id, reply_id, *, check_progress=False
    ):
        """锁内记录工具实际新增、修改、删除的文件及所属会话；此时不生成产物清单。"""
        settings = self.config.snapshot.project if self.config else None
        limits = settings.scan if settings else ProjectScanConfig()
        keep_history = self._change_settings().enabled
        failure = None
        async with self.locked([project_id]) as workspace:
            try:
                before = await self._observe_locked(
                    workspace, user_id, project_id, limits, allow_partial=True,
                    keep_history=keep_history,
                    artifacts_only=not keep_history and not check_progress,
                )
            except Exception:
                logging.getLogger(__name__).exception(
                    "Could not snapshot session file changes"
                )
                before = None
            observation = {}
            try:
                yield observation
            except BaseException as exc:
                # 记录已写入的文件后，将工具执行的失败或取消传回调用方。
                failure = exc
            finally:
                if before is not None:
                    try:
                        after = await self._observe_locked(
                            workspace,
                            user_id,
                            project_id,
                            limits,
                            before=before,
                            keep_history=keep_history,
                            session_id=session_id,
                            reply_id=reply_id,
                            allow_partial=True,
                        )
                        # A partial scan only covers artifacts, not working files.
                        if after is not None and not before[1] and not after[1]:
                            observation["changed"] = before[0] != after[0]
                    except Exception:
                        logging.getLogger(__name__).exception(
                            "Could not record session file changes"
                        )
        if failure is not None:
            raise failure

    @staticmethod
    def _make_changes(project_id, previous, current, *, session_id=None, reply_id=None):
        """统一构造变更流水；普通扫描保留空归属，只有实际执行的工具可指定会话。"""
        changes = []
        for area, path in sorted(current.keys() | previous.keys()):
            old, new = previous.get((area, path)), current.get((area, path))
            if old == new:
                continue
            changes.append(
                dict(
                    project_id=project_id,
                    session_id=session_id,
                    reply_id=reply_id,
                    area=area,
                    path=path,
                    change_type="created"
                    if old is None
                    else "deleted"
                    if new is None
                    else "modified",
                    size=new[1] if new else None,
                    previous_size=old[1] if old else None,
                )
            )
        return changes

    async def finalize_reply(
        self, user_id: str, project_id: str, session_id: str, reply_id: str
    ):
        """在结束事件发出前同步最终文件状态，并按会话与回复汇总一次产物。"""
        limits = (
            self.config.snapshot.project.scan if self.config else ProjectScanConfig()
        )
        try:
            async with self.locked([project_id]) as workspace:
                snapshot = await self._observe_locked(
                    workspace, user_id, project_id, limits, allow_partial=True,
                    artifacts_only=not self._change_settings().enabled,
                )
                if snapshot is not None:
                    await workspace.collect_reply_artifacts(
                        project_id, session_id, reply_id
                    )
        except Exception as exc:
            # 无法核对交付内容时保留回复，不能将陈旧指纹归给本轮。
            await self._record_scan_failure(user_id, project_id, exc)

    async def reply_artifacts(self, user_id, project_id, session_id):
        """读取仍在项目目录中的该会话回复产物。"""
        rows = await self.storage.project_files.reply_artifacts(project_id, session_id)
        if not rows:
            return []
        paths = sorted({row["path"] for row in rows})
        files = await asyncio.to_thread(
            self.files.artifact_metadata, user_id, project_id, paths
        )
        return [
            dict(files[row["path"]], area="artifacts", reply_id=row["reply_id"])
            for row in rows
            if row["path"] in files
        ]

    async def observe(self, user_id, project_id):
        """在同一把文件锁内扫描、比较并保存文件变更。"""
        settings = self.config.snapshot.project if self.config else None
        limits = settings.scan if settings else ProjectScanConfig()
        async with self.locked([project_id]) as workspace:
            await self._observe_locked(workspace, user_id, project_id, limits)

    async def observe_safe(self, user_id, project_id):
        if not self._change_settings().enabled:
            return
        try:
            await self.observe(user_id, project_id)
        except Exception as exc:
            await self._record_scan_failure(user_id, project_id, exc)

    async def _record_scan_failure(self, user_id, project_id, exc):
        logging.getLogger(__name__).warning(
            "File change scan failed for project %s", project_id, exc_info=True
        )
        message = str(exc) if isinstance(exc, Conflict) else "文件扫描失败，请稍后重试"
        try:
            async with self.locked([project_id]) as workspace:
                await workspace.record_scan_error(user_id, project_id, message)
        except Exception:
            logging.getLogger(__name__).exception("Could not persist file scan status")

    async def list_changes(self, project_id, cursor=None, limit=None):
        """返回项目变更页和最近一次扫描错误。"""
        settings = (
            self.config.snapshot.project.changes
            if self.config
            else ProjectChangesConfig()
        )
        limit = settings.default_page_size if limit is None else limit
        if not 1 <= limit <= settings.max_page_size:
            raise InvalidRequest(f"文件变更每页条数应为 1 到 {settings.max_page_size}")
        rows, error = await self.storage.project_files.list_changes(
            project_id, cursor, limit
        )
        items = [dict(row) for row in rows[:limit]]
        for item in items:
            item.pop("project_id")
        return {
            "items": items,
            "next_cursor": items[-1]["change_id"] if len(rows) > limit else None,
            "scan_error": error,
        }

    async def on_reply(self, scope, agent, input_kwargs, next_handler):
        """在回复结束事件可见前汇总本会话产物，异常退出仍观察文件变化。"""
        await self.observe_safe(scope.user_id, scope.project_id)
        try:
            async for event in next_handler(**input_kwargs):
                if isinstance(event, ReplyEndEvent):
                    with trace_phase("artifacts.finalize"):
                        await self.finalize_reply(
                            scope.user_id,
                            scope.project_id,
                            scope.session_id,
                            event.reply_id,
                        )
                yield event
        finally:
            await self.observe_safe(scope.user_id, scope.project_id)

    @staticmethod
    async def _read_only_shell(agent, call):
        """仅使用原生工具确认过的只读语义，未知命令仍按可能写入处理。"""
        if not getattr(call, "input", None):
            return False
        try:
            args = json.loads(call.input)
        except (TypeError, ValueError):
            return False
        if not isinstance(args, dict) or not isinstance(args.get("command"), str):
            return False
        tool = await agent.toolkit.get_tool(call.name)
        return tool is not None and await tool.check_read_only(args)

    async def on_acting(self, scope, agent, input_kwargs, next_handler):
        """在实际写文件的工具执行期间记录归属，先提交事务再发送最终结果。"""
        # 1. 非写入工具直接放行，团队消息等等待不能持有项目文件锁。
        tool = input_kwargs.get("tool_call")
        settings = self._change_settings()
        shell = tool is not None and tool.name in ("Bash", "PowerShell")
        if (
            tool is None
            or tool.name not in settings.writing_tools
            or (not settings.enabled and shell and await self._read_only_shell(agent, tool))
        ):
            async for event in next_handler(**input_kwargs):
                yield event
            return
        # 工具可能被原生层卸载，基线与写入须在同一次排队的文件锁内完成。
        response = None
        try:
            async with self.track_changes(
                scope.user_id,
                scope.project_id,
                scope.session_id,
                agent.state.reply_id,
                check_progress=shell,
            ) as observation:
                async for event in next_handler(**input_kwargs):
                    # 原生卸载层收到 ToolResponse 会取消尾部任务；先完成变更事务。
                    if isinstance(event, ToolResponse):
                        response = event
                    else:
                        yield event
        finally:
            await self.observe_safe(scope.user_id, scope.project_id)
        if response is not None:
            if observation and "changed" in observation:
                record_project_change(agent.state, response.id, observation["changed"])
            yield response

    def context_inputs(self, user_id, project_id):
        """取得可用于项目提示的输入文件。"""
        return self.files.context_inputs(user_id, project_id)

    def _change_settings(self):
        """一次工具回调使用同一份已校验的变更配置。"""
        return (
            self.config.snapshot.project.changes
            if self.config
            else ProjectChangesConfig()
        )
