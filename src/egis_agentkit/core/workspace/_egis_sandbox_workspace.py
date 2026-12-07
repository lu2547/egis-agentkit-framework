"""继承原生 SandboxedWorkspaceBase，实现固定执行绑定下的沙箱核心能力。

公开能力
- check_ready：工作区内部校验入口，检查实现封装于 _checks，不作为独立组件。
- build_mounts：挂载 NAS 用户标准目录及当前项目，资料只读，工作和交付目录可写。
- renew_workspace / close_workspace：续期或暂停当前实例，关闭 SDK 和 MCP 连接。
- destroy_sandbox_instances：校验归属并销毁指定用户、项目的全部底层实例。
- get_builtin_tools / configure_workspace_resources：构造原生工具，装载已授权工具和 MCP。
- offload_data_block：将多模态内容落盘到当前项目的工作目录。
- publish_skill / unpublish_skill：发布或移除沙箱中的技能运行副本。
内部实现
- 元数据摘要、技能目标路径、文件复制与 MCP 分区校验均由下划线方法承担。
原生接入
- close、list_tools、list_mcps、list_skills 及沙箱创建、恢复、网关钩子保留协议名称。
- close 只接入原生关闭协议；实际关闭能力统一实现于 close_workspace。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import mimetypes
import re
import shlex
from pathlib import Path, PurePosixPath
from uuid import uuid4

from agentscope.message import Base64Source, DataBlock, URLSource
from agentscope.skill import Skill
from agentscope.tool import Bash, Edit, Glob, Read, Write
from agentscope.workspace._gateway_client import GatewayMCPClient
from agentscope.workspace._sandboxed_base import SandboxedWorkspaceBase
from agentscope.workspace._utils import _GATEWAY_BASE_REQUIREMENTS, UV_VERSION

from egis_agentkit.client._tracing import trace_phase
from egis_agentkit.client.mcp._gateway_mcp_client_override import (
    AuthorizedGatewayClient,
    credential_fingerprint,
)
from egis_agentkit.client.nacos._settings import (
    SandboxWorkspaceConfig,
    WorkspaceProbeConfig,
)
from egis_agentkit.client.sandbox import SandboxClient, SandboxMount
from egis_agentkit.errors import Conflict, Forbidden
from egis_agentkit.storage.project._files import ProjectFileStorage
from egis_agentkit.storage.skill._version import SkillVersionStorage
from egis_agentkit.tool._glob import WorkspaceGlob
from egis_agentkit.tool._scheduled_bash import ScheduledBash

from ._checks._egis_sandbox_checks import _EgisSandboxChecks
from ._egis_sandbox_backend import EgisSandboxBackend, ScheduledFileBackend
from ._identity import sandbox_binding_for, workspace_id_for


class EgisSandboxWorkspace(SandboxedWorkspaceBase):
    """实现通用沙箱生命周期，组合企业 Backend 和当前项目持久挂载。"""

    # 初始化固定执行绑定与沙箱配置。

    def __init__(
        self,
        *,
        user_id: str,
        agent_id: str,
        project_id: str,
        files: ProjectFileStorage,
        settings: SandboxWorkspaceConfig,
        client: SandboxClient,
        probe: WorkspaceProbeConfig | None = None,
        session_id: str = "",
        runtime_binding_id: str | None = None,
        scheduled: bool = False,
        read_guard_factory=None,
        mcp_client_factory=GatewayMCPClient,
        workspace_id: str | None = None,
    ):
        self.egis_user_id = user_id
        self.egis_agent_id = agent_id
        self.egis_session_id = session_id
        self.egis_project_id = project_id
        self.egis_files = files
        self._read_guard_factory = read_guard_factory
        self._selected_tools = None
        self._selected_mcps = []
        self.egis_mcp_clients = {}
        self.egis_mcp_reconcile = asyncio.Lock()

        self.scheduled = scheduled
        self.runtime_binding_id = runtime_binding_id or sandbox_binding_for(
            user_id, project_id, agent_id, session_id, scheduled=scheduled
        )
        logical_id = workspace_id_for(user_id)
        if workspace_id is not None and workspace_id != logical_id:
            raise Forbidden("工作区标识与用户不一致")
        self._mcp_client_factory = mcp_client_factory
        self.settings = settings
        self.probe_settings = probe if probe is not None else WorkspaceProbeConfig()
        self._checks = _EgisSandboxChecks(self)
        self._skill_publication_lock = asyncio.Lock()
        self._bootstrap_cmd_timeout = settings.bootstrap_timeout_seconds
        self.client = client
        # Workspace 根目录属于用户；Nacos 只提供 NAS 基础路径，不单独配置通用 workdir。
        self.workdir = str(files.user_root(user_id))
        self._gateway_home = settings.gateway_home
        self.gateway_port = settings.gateway_port
        super().__init__(workspace_id=logical_id)
        mounts = self.build_mounts()
        self.sandbox_metadata = {
            # 外部身份可以包含 Unicode 或邮箱，不能直接作为 provider label。
            "agentkit.user.hash": self._hash_metadata(user_id.encode()),
            "agentkit.project.id": project_id,
            # 服务端 metadata 遵循 label 长度约束；Base32 保留完整摘要且仅含字母数字。
            "agentkit.mount.hash": client.mount_fingerprint(mounts),
            "agentkit.workspace.id": self.workspace_id,
            "agentscope.workspace.id": self.runtime_binding_id,
        }

    # 公开执行能力：挂载、续期、资源装载、技能发布及实例关闭和销毁。

    def build_mounts(self) -> list[SandboxMount]:
        """用户目录持久化到 NAS，只挂入当前项目，不暴露其他项目或用户。"""
        user = self.egis_files.user_root(self.egis_user_id)
        runtime = PurePosixPath(self.workdir)
        binding = self.runtime_binding_id
        project = self.egis_files.project_root(self.egis_user_id, self.egis_project_id)
        work = self.egis_files.area_root(
            self.egis_user_id, self.egis_project_id, "work", scheduled=self.scheduled
        )
        artifacts = self.egis_files.area_root(self.egis_user_id, self.egis_project_id, "artifacts", scheduled=self.scheduled)
        return [
            # 运行资源仍按绑定隔离，但实际文件均落在该用户的 NAS 目录下。
            SandboxMount(
                "user-skills",
                str(
                    self.egis_files.user_skill_runtime_root(self.egis_user_id, binding)
                ),
                str(runtime / "skills"),
            ),
            # NAS 按约定使用单数 session，沙箱内复用 SDK 的 sessions 路径。
            SandboxMount(
                "user-session",
                str(user / "session" / binding),
                str(runtime / "sessions"),
            ),
            SandboxMount(
                "project-inputs",
                str(project),
                str(project),
                self.scheduled or self.settings.inputs_read_only,
            ),
            SandboxMount("project-work", str(work), str(work)),
            SandboxMount(
                "project-artifacts",
                str(artifacts),
                str(artifacts),
            ),
        ]

    @property
    def sandbox_id(self) -> str | None:
        """仅暴露中立实例 ID，不向调用方交出提供方 SDK 对象。"""
        return self.client.instance_id

    async def check_ready(self, *, full=False):
        """校验当前工作区是否可执行；内部辅助实现位于 _checks，失败不交付环境。"""
        await self._checks.check_ready(full=full)

    async def check_active_instance(self):
        """Check the active handle without changing the connection of an in-flight tool."""
        await self._checks.check_instance(allow_reconnect=False)

    async def disconnect_workspace(self):
        """只释放本节点句柄，不暂停实例或注销其他节点正在使用的 MCP。"""
        if self._gateway is not None:
            await self._gateway.aclose()
            self._gateway = None
        self._mcp_instances.clear()
        self._mcp_last_used.clear()
        self.egis_mcp_clients.clear()
        self._backend = None
        self.is_alive = False
        await self.client.close()

    async def renew_workspace(self):
        """延长当前实例有效期，明确失效时由 Manager 决定是否重建。"""
        if self.client.instance_id is None:
            raise RuntimeError("工作区尚未初始化，不能续期沙箱")
        await self._checks.renew()

    @classmethod
    async def destroy_sandbox_instances(
        cls, user_id: str, project_id: str, *, client: SandboxClient, guard_instance
    ) -> None:
        """检查全部实例归属后销毁；不查询项目数据库或删除持久文件。"""
        metadata = {
            "agentkit.user.hash": cls._hash_metadata(user_id.encode()),
            "agentkit.project.id": project_id,
        }
        try:
            instances = await client.list_instances(metadata)
            if any(
                any(info.metadata.get(key) != value for key, value in metadata.items())
                for info in instances
            ):
                raise Forbidden("沙箱归属与待删除项目不一致")
            # 所有权和运行绑定必须全部校验完，才允许进入任何一个销毁操作。
            if any(
                not info.metadata.get("agentscope.workspace.id") for info in instances
            ):
                raise Forbidden("沙箱缺少运行绑定，拒绝无锁销毁")
            owned = {info.id: info for info in instances}
            for identifier, info in sorted(owned.items()):
                async with guard_instance(info.metadata["agentscope.workspace.id"]):
                    await client.destroy_instance(identifier)
        finally:
            await client.close()

    async def get_builtin_tools(self):
        """原生工具使用本次执行的 Backend 和目录，Read 增强由管理层注入。"""
        backend = self.get_backend()
        with trace_phase("tools.load_defaults"):
            tools = await super().list_tools()
        result = []
        for tool in tools:
            if tool.name == "Bash":
                files, uid, pid = (
                    self.egis_files,
                    self.egis_user_id,
                    self.egis_project_id,
                )
                work = files.area_root(uid, pid, "work", scheduled=self.scheduled)
                if self.scheduled:
                    tool = ScheduledBash(
                        backend=backend,
                        project=files.project_root(uid, pid),
                        work=work,
                        artifacts=files.area_root(
                            uid, pid, "artifacts", scheduled=True
                        ),
                        skills=PurePosixPath(self.workdir) / "skills",
                    )
                else:
                    tool = Bash(cwd=str(work), backend=backend)
            elif self.scheduled and type(tool) in (Write, Edit):
                tool = type(tool)(backend=ScheduledFileBackend(self))
            elif type(tool) is Glob:
                tool = WorkspaceGlob(
                    backend=backend, glob_helper_path=self._glob_helper_path
                )
            elif tool.name == "Read" and self._read_guard_factory is not None:
                tool = Read(
                    backend=backend, middlewares=[self._read_guard_factory(backend)]
                )
                # 保留原生 Read 按模型能力生成的图片和 PDF 说明。
                tool._DESCRIPTION_HEAD = (
                    "按绝对路径读取已授权文件。文本支持按行读取，可用 offset 和 limit 分页。"
                    "Office 文件、压缩包等二进制格式超出此工具的解析范围。"
                )
            result.append(tool)
        return result

    def configure_workspace_resources(self, *, tools, mcps):
        """装载管理服务已选择的资源，Core 不自行查询用户、广场或授权。"""
        self._selected_tools = tools
        self._selected_mcps = mcps

    async def publish_skill(
        self, skill: Skill, *, agent_id: str, checksum: str
    ) -> Skill:
        """先完整暂存再安装技能，已完成的同一内容直接复用。"""
        # 1. 校验目标及受管源，仅挂载当前运行副本目录。
        destination = self._get_skill_destination(agent_id, checksum)
        if self.egis_files.uses_nas_api:
            source = PurePosixPath(skill.dir)
        else:
            source = Path(skill.dir)
            if source.is_symlink() or not source.resolve().is_relative_to(
                self.egis_files.root
            ):
                raise Forbidden("技能版本不在受管目录")
        backend = self.get_backend()
        marker = destination + ".complete"
        async with self._skill_publication_lock:
            # 2. 完成标记只在安装成功后写入；重用时不删除使用中的脚本。
            complete = await backend.file_exists(marker)
            if not complete or await backend.read_file(marker) != checksum.encode():
                staging = destination + ".staging-" + uuid4().hex
                try:
                    await self._copy_skill(source, staging, checksum=checksum)
                    # 未完成内容可能来自上次中断，完整暂存后才清理并替换。
                    await backend.delete_path(destination)
                    moved = await backend.exec_shell(["mv", staging, destination])
                    if not moved.ok():
                        raise Conflict("无法安装沙箱技能目录")
                    await backend.write_file(marker, checksum.encode())
                finally:
                    await backend.delete_path(staging)
        return Skill(
            skill.name, skill.description, destination, skill.markdown, skill.updated_at
        )

    async def unpublish_skill(self, *, agent_id: str, checksum: str) -> None:
        """授权失效时移除运行副本，保留原始技能版本。"""
        destination = self._get_skill_destination(agent_id, checksum)
        async with self._skill_publication_lock:
            await self.get_backend().delete_path(destination)
            await self.get_backend().delete_path(destination + ".complete")

    async def close_workspace(self):
        """持有租约时注销连接并暂停；取消意味着可能失锁，此时只断开本地句柄。"""
        cancelled = False
        try:
            await self._close_all_mcp_instances()
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            self.egis_mcp_clients.clear()
            if cancelled:
                await self.disconnect_workspace()
            else:
                try:
                    await super().close()
                finally:
                    await self.client.close()

    # 内部辅助方法：元数据编码、技能文件发布与 MCP 分区校验。

    @staticmethod
    def _hash_metadata(content: bytes) -> str:
        """完整 SHA256 以无填充 Base32 编码，满足提供方 label 字符及长度约束。"""
        return base64.b32encode(hashlib.sha256(content).digest()).decode().rstrip("=")

    def _get_skill_destination(self, agent_id: str, checksum: str) -> str:
        """统一校验 Agent 分区和内容身份，发布与撤销使用同一目标。"""
        if (
            agent_id in (".", "..")
            or not re.fullmatch(r"[\w.@-]+", agent_id)
            or not re.fullmatch(r"[a-f0-9]{64}", checksum)
        ):
            raise Forbidden("技能运行分区或内容校验值无效")
        return self.get_backend().join_path(self.workdir, "skills", agent_id, checksum)

    async def _skill_contents(self, source: PurePosixPath, checksum: str):
        """读取安装内容，HTTP 模式由文件服务校验正式版本目录和摘要。"""
        if self.egis_files.uses_nas_api:
            versions = SkillVersionStorage(
                self.egis_files.root, config_provider=self.egis_files.config
            )
            contents = await asyncio.to_thread(
                versions.read_runtime, source, checksum=checksum,
                max_bytes=self.settings.max_skill_bytes,
            )
            for relative, content in contents.items():
                yield relative, content
            return

        local = Path(source)
        remaining = self.settings.max_skill_bytes
        for path in sorted(local.rglob("*")):
            if path.is_symlink():
                raise Forbidden("技能内容不允许符号链接")
            if path.is_file():
                relative = path.relative_to(local).as_posix()
                content, _ = await asyncio.to_thread(
                    self.egis_files._read_root, local, relative,
                    max_bytes=remaining,
                )
                remaining -= len(content)
                yield relative, content

    async def _copy_skill(
        self, source: PurePosixPath, staging: str, *, checksum: str
    ) -> None:
        """按总量限制读取受管内容，仅写入当前发布的暂存目录。"""
        backend = self.get_backend()
        result = await backend.exec_shell(["mkdir", "-p", staging])
        if not result.ok():
            raise Conflict("无法创建沙箱技能暂存目录")
        async for relative, content in self._skill_contents(source, checksum):
            target = backend.join_path(staging, relative)
            result = await backend.exec_shell(["mkdir", "-p", backend.dirname(target)])
            if not result.ok():
                raise Conflict("无法创建沙箱技能子目录")
            await backend.write_file(target, content)

    def _validate_mcp_partition(self, agent_id, session_id):
        aid, sid = agent_id or self.egis_agent_id, session_id or self.egis_session_id
        if (aid, sid) != (self.egis_agent_id, self.egis_session_id):
            raise Forbidden("MCP 请求与当前执行环境绑定不一致")
        return aid, sid

    # AgentScope 原生接口与覆盖钩子：名称由父类协议规定。

    async def _provision_backend(self):
        """准备 NAS 挂载源，创建或恢复实例，再初始化沙箱内目录。"""
        # 1. 进入沙箱 Client 前补齐当前执行绑定的全部 NAS 挂载源。
        await asyncio.to_thread(
            self.egis_files.initialize_user_workspace,
            self.egis_user_id,
            self.runtime_binding_id,
        )
        await asyncio.to_thread(
            self.egis_files.initialize_project,
            self.egis_user_id,
            self.egis_project_id,
            scheduled=self.scheduled,
        )
        # 2. 查找实例不代表可以接入，必须逐项检查执行绑定和挂载身份。
        existing = await self.client.find_instance(self.runtime_binding_id)
        if existing is not None:
            if any(
                existing.metadata.get(key) != value
                for key, value in self.sandbox_metadata.items()
            ):
                raise Forbidden("已有沙箱的用户、项目或挂载与当前绑定不一致")
            with trace_phase("sandbox.connect"):
                await self.client.connect_instance(existing)
        else:
            with trace_phase("sandbox.create"):
                await self.client.create_instance(
                    dict(self.sandbox_metadata), self.build_mounts()
                )
        # 3. 实例连接可用后，初始化原生运行目录，再将 Backend 交给父类。
        backend = EgisSandboxBackend(self.client, self.workdir)
        self._backend = backend
        result = await backend.exec_shell(
            [
                "mkdir", "-p", self.workdir, self._skills_dir,
                self._sessions_dir, self._gateway_home,
            ],
            cwd="/",
        )
        if not result.ok():
            raise RuntimeError("沙箱运行目录初始化失败")

    async def _ensure_workspace_layout(self) -> None:
        """目录已在 _provision_backend 准备完成，保留原生初始化钩子。"""

    async def offload_data_block(self, block: DataBlock) -> DataBlock:
        """沿用原生卸载协议，将媒体和引用放到当前项目。"""
        if not isinstance(block.source, Base64Source):
            return block

        work = self.egis_files.area_root(
            self.egis_user_id, self.egis_project_id, "work", scheduled=self.scheduled
        )
        digest = hashlib.sha256(block.source.data.encode()).hexdigest()
        suffix = mimetypes.guess_extension(block.source.media_type) or ".bin"
        path = work / "data" / f"{digest}{suffix}"
        backend = self.get_backend()
        if not await backend.file_exists(str(path)):
            await backend.write_file(str(path), base64.b64decode(block.source.data))

        source = URLSource(
            url=f"workspace:///{path.relative_to(self.workdir).as_posix()}",
            media_type=block.source.media_type,
        )
        return block.model_copy(update={"source": source})

    async def _teardown_backend(self):
        """原生 close 的接入点；关闭实例与销毁项目是不同操作。"""
        await self.client.close_instance()

    async def get_instructions(self):
        return self.settings.instructions.format(
            backend="Sandbox", workdir=self.workdir
        )

    def _bootstrap_commands(self):
        """执行命令来自 Nacos；只替换明确的网关占位符，不解释其他花括号。"""
        replacements = {
            "{uv_version}": UV_VERSION,
            "{gateway_venv}": shlex.quote(self._gateway_venv),
            "{gateway_python}": shlex.quote(self._gateway_python),
            "{pip_requirements}": " ".join(
                shlex.quote(value)
                for value in [*_GATEWAY_BASE_REQUIREMENTS, *self.settings.extra_pip]
            ),
        }
        commands = []
        for template in self.settings.bootstrap_commands:
            for key, value in replacements.items():
                template = template.replace(key, value)
            commands.append(template)
        return commands

    async def _restore_mcp_specs(self):
        """每轮根据当前授权构建声明，不恢复可能包含旧凭据的配置文件。"""
        return {}

    async def _setup_mcp_gateway(self):
        """复用原生网关，只允许请求和响应临时内容经过内存文件系统。"""
        with trace_phase("mcp.gateway.initialize"):
            await super()._setup_mcp_gateway()
        result = await self.get_backend().exec_shell(
            ["stat", "-f", "-c", "%T", self.settings.gateway_tmp_dir]
        )
        if not result.ok() or result.stdout.strip() != b"tmpfs":
            raise Conflict("MCP 网关临时目录必须是 tmpfs，禁止凭据临时内容落盘")
        self._gateway.tmp_dir = self.settings.gateway_tmp_dir

    async def _save_mcp_file(self):
        """覆盖原生写入钩子，避免创建 .mcp。"""
        return None

    async def list_tools(self):
        return (
            await self.get_builtin_tools()
            if self._selected_tools is None
            else self._selected_tools
        )

    async def list_skills(self, *, agent_id=None):
        """技能由会话 Loader 激活后发布，不预先复制全部技能。"""
        return []

    async def list_mcps(self, *, agent_id=None, session_id=None):
        """协调获授权声明，实际连接和工具调用复用原生沙箱网关。"""
        aid, sid = self._validate_mcp_partition(agent_id, session_id)
        declared = self._selected_mcps
        async with self.egis_mcp_reconcile:
            if self._gateway is not None and not isinstance(self._gateway, AuthorizedGatewayClient):
                self._gateway = AuthorizedGatewayClient(
                    self._gateway,
                    declarations=self._declared_specs,
                    client_factory=self._mcp_client_factory,
                )
            previous = self.egis_mcp_clients.setdefault((aid, sid), {})
            desired = {
                client.name: (client.model_dump(mode="json"), credential_fingerprint(client))
                for client in declared
            }
            for name, old in list(previous.items()):
                if desired.get(name) != old:
                    await super().remove_mcp(name, agent_id=aid, session_id=sid)
            self._mcp_specs[(aid, sid)] = declared
            self.egis_mcp_clients[(aid, sid)] = desired
            return await super().list_mcps(agent_id=aid, session_id=sid)

    async def close(self):
        """接入 AgentScope 固定关闭接口，转入本类的单实例关闭能力。"""
        await self.close_workspace()
