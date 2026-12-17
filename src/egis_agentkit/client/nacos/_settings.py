"""配置的领域分组、YAML 键和类型。"""

from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from string import Formatter
from typing import Annotated, ClassVar, Literal
from urllib.parse import urlsplit

from agentscope.permission import PermissionMode
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    StrictBool,
    StringConstraints,
    field_validator,
    model_validator,
)
from pydantic.alias_generators import to_camel

PositiveInt = Annotated[int, Field(strict=True, gt=0)]
NonNegativeInt = Annotated[int, Field(strict=True, ge=0)]
Seconds = Annotated[float, Field(strict=True, gt=0, allow_inf_nan=False)]
NonNegativeSeconds = Annotated[float, Field(strict=True, ge=0, allow_inf_nan=False)]
NonEmptyString = Annotated[str, Field(min_length=1)]
SecretRef = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]

DEFAULT_SKILL_ARCHIVE_MAX_BYTES = 50 * 1024 * 1024 - 1
DEFAULT_WORKSPACE_UPLOAD_BYTES = 20 * 1024 * 1024
DEFAULT_WORKSPACE_TREE_BYTES = 200 * 1024 * 1024


class ConfigModel(BaseModel):
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        alias_generator=to_camel,
        populate_by_name=True,
        hide_input_in_errors=True,
    )


class PaginationConfig(ConfigModel):
    default_page_size: PositiveInt = 50
    max_page_size: PositiveInt = 100

    @model_validator(mode="after")
    def check_page_size(self):
        if self.default_page_size > self.max_page_size:
            raise ValueError("defaultPageSize exceeds maxPageSize")
        return self


class AdminPaginationConfig(PaginationConfig):
    default_page_size: PositiveInt = 20


class AdminConfig(ConfigModel):
    pagination: AdminPaginationConfig = Field(default_factory=AdminPaginationConfig)


class AuthConfig(ConfigModel):
    mode: Literal["jwt"] = "jwt"
    issuer: NonEmptyString
    audience: NonEmptyString
    algorithm: Literal["RS256"] = "RS256"
    jwks_url: NonEmptyString
    jwt_clock_skew_seconds: NonNegativeSeconds = 10
    jwt_max_token_length: PositiveInt = 16_384
    jwks_cache_seconds: PositiveInt = 300
    jwks_timeout_seconds: Seconds = 10


class IdentityConfig(ConfigModel):
    identity: AuthConfig


class TemplateConfig(ConfigModel):
    agent: NonEmptyString = "agent.md"
    soul: NonEmptyString = "soul.md"
    user: NonEmptyString = "user.md"


class PersonalDocumentsConfig(ConfigModel):
    templates: TemplateConfig = Field(default_factory=TemplateConfig)
    max_bytes: PositiveInt = 64_000


class PersonalConfig(ConfigModel):
    max_iters: PositiveInt = 1000
    documents: PersonalDocumentsConfig = Field(default_factory=PersonalDocumentsConfig)


class RemoteRequestConfig(ConfigModel):
    max_progress_characters: int = Field(default=2000, gt=0)
    max_bytes: PositiveInt = 1024 * 1024


class RemoteCallbackConfig(ConfigModel):
    public_base_url: str | None = None
    public_base_url_env: SecretRef | None = None
    max_bytes: PositiveInt = 1024 * 1024
    max_clock_skew_seconds: PositiveInt = 300
    min_secret_bytes: Annotated[int, Field(strict=True, ge=32)] = 32
    poll_seconds: Seconds = 1

    @field_validator("public_base_url")
    @classmethod
    def check_public_url(cls, value):
        if value is not None:
            url = urlsplit(value)
            if (
                url.scheme not in ("http", "https")
                or not url.hostname
                or url.username is not None
                or url.password is not None
                or url.query
                or url.fragment
            ):
                raise ValueError("HTTP(S) callback base URL required")
        return value


class RemoteTimeoutConfig(ConfigModel):
    default_seconds: Seconds = 60
    max_seconds: Seconds = 300
    cancel_seconds: Seconds = 1
    websocket_close_seconds: Seconds = 0.5
    stop_seconds: Seconds = 0.75


class RemoteRetryConfig(ConfigModel):
    default_retries: NonNegativeInt = 1
    max_attempts: PositiveInt = 4
    backoff_seconds: NonNegativeSeconds = 0.1


class RemoteConfig(ConfigModel):
    request: RemoteRequestConfig = Field(default_factory=RemoteRequestConfig)
    callback: RemoteCallbackConfig = Field(default_factory=RemoteCallbackConfig)
    timeout: RemoteTimeoutConfig = Field(default_factory=RemoteTimeoutConfig)
    retry: RemoteRetryConfig = Field(default_factory=RemoteRetryConfig)


class CatalogPaginationConfig(PaginationConfig):
    default_page_size: PositiveInt = 10
    max_query_length: PositiveInt = 500
    max_cursor_length: PositiveInt = 2048


class ToolLoopConfig(ConfigModel):
    history_size: PositiveInt = 30
    warning_limit: PositiveInt = 10
    repeat_limit: PositiveInt = 10
    empty_read_warning_limit: PositiveInt = 3
    empty_read_limit: PositiveInt = 5
    same_result_warning_limit: PositiveInt = 5
    unchanged_write_limit: PositiveInt = 5
    alternation_limit: Annotated[int, Field(strict=True, ge=4)] = 20
    poll_limit: PositiveInt = 20
    poll_stall_seconds: Seconds = 60
    terminal_error_limit: PositiveInt = 3
    # 工具名映射到被查询任务的参数名。
    poll_tools: dict[NonEmptyString, NonEmptyString] = Field(
        default_factory=lambda: {"TaskGet": "task_id"}
    )

    @model_validator(mode="after")
    def check_history_size(self):
        if self.history_size < max(
            self.warning_limit,
            self.repeat_limit,
            self.empty_read_warning_limit,
            self.empty_read_limit,
            self.same_result_warning_limit,
            self.unchanged_write_limit,
            self.alternation_limit,
            self.poll_limit,
            self.terminal_error_limit,
        ):
            raise ValueError("historySize must cover every tool loop threshold")
        return self


class AgentConfig(ConfigModel):
    image_review_batch_size: PositiveInt = 5
    tool_loop: ToolLoopConfig = Field(default_factory=ToolLoopConfig)
    catalog: CatalogPaginationConfig = Field(default_factory=CatalogPaginationConfig)
    personal: PersonalConfig = Field(default_factory=PersonalConfig)
    remote: RemoteConfig = Field(default_factory=RemoteConfig)


class TeamInviteConfig(ConfigModel):
    max_members: PositiveInt = 16
    max_request_id_length: PositiveInt = 128


class TeamRosterConfig(ConfigModel):
    max_members: PositiveInt = 20


class TeamConfig(ConfigModel):
    invite: TeamInviteConfig = Field(default_factory=TeamInviteConfig)
    roster: TeamRosterConfig = Field(default_factory=TeamRosterConfig)


class SessionPermissionsConfig(ConfigModel):
    default_mode: PermissionMode = PermissionMode.BYPASS
    allowed_modes: list[PermissionMode] = Field(
        default_factory=lambda: [
            PermissionMode.DEFAULT,
            PermissionMode.ACCEPT_EDITS,
            PermissionMode.EXPLORE,
            PermissionMode.BYPASS,
        ]
    )


class ComposerOptionsConfig(PaginationConfig):
    default_page_size: PositiveInt = 10
    max_page_size: PositiveInt = 10
    candidate_batch_size: PositiveInt = 50
    max_query_length: PositiveInt = 500
    max_cursor_length: PositiveInt = 2048


class SessionListingConfig(ConfigModel):
    max_sessions: PositiveInt = 200


class SessionNamingConfig(ConfigModel):
    default_name: NonEmptyString = "新对话"
    max_length: PositiveInt = 80
    create_max_length: PositiveInt = 200

    @model_validator(mode="after")
    def check_name_length(self):
        if len(self.default_name) > self.create_max_length:
            raise ValueError("defaultName exceeds createMaxLength")
        return self


class SessionFeedbackConfig(PaginationConfig):
    max_comment_length: PositiveInt = 4000
    max_snapshot_chars: PositiveInt = 20000


class SessionBranchConfig(ConfigModel):
    max_messages: PositiveInt = 2000
    name_suffix: NonEmptyString = " · 分支"


class SessionSteeringConfig(ConfigModel):
    max_batch_size: PositiveInt = 20
    max_message_bytes: PositiveInt = 1_048_576
    max_text_length: PositiveInt = 32_000


class SessionConfig(ConfigModel):
    permissions: SessionPermissionsConfig = Field(
        default_factory=SessionPermissionsConfig
    )
    composer: ComposerOptionsConfig = Field(default_factory=ComposerOptionsConfig)
    listing: SessionListingConfig = Field(default_factory=SessionListingConfig)
    naming: SessionNamingConfig = Field(default_factory=SessionNamingConfig)
    feedback: SessionFeedbackConfig = Field(default_factory=SessionFeedbackConfig)
    branch: SessionBranchConfig = Field(default_factory=SessionBranchConfig)
    steering: SessionSteeringConfig = Field(default_factory=SessionSteeringConfig)


class SkillArchiveConfig(ConfigModel):
    max_bytes: Annotated[
        int, Field(strict=True, gt=0, le=DEFAULT_SKILL_ARCHIVE_MAX_BYTES)
    ] = DEFAULT_SKILL_ARCHIVE_MAX_BYTES
    max_expanded_bytes: PositiveInt | None = None

    @property
    def expanded_bytes_limit(self) -> int:
        return (
            self.max_expanded_bytes
            if self.max_expanded_bytes is not None
            else self.max_bytes
        )


class SkillImportConfig(ConfigModel):
    lease_seconds: Seconds = 90
    max_attempts: PositiveInt = 3
    poll_seconds: Seconds = 2
    retry_backoff_seconds: Seconds = 5
    max_retry_delay_seconds: Seconds = 60
    list_limit: PositiveInt = 100
    approval_batch_limit: PositiveInt = 50


class SkillStorageConfig(ConfigModel):
    """API 实例共用的 NAS 上传暂存绝对路径。"""

    root: NonEmptyString | None = None

    @field_validator("root")
    @classmethod
    def validate_root(cls, value):
        if value is None:
            return value
        path = PurePosixPath(value)
        if (
            not path.is_absolute()
            or path in (PurePosixPath("/"), PurePosixPath("."))
            or ".." in path.parts
            or "\\" in value
            or "\x00" in value
        ):
            raise ValueError("技能存储必须使用限定目录")
        return value


class SkillAvatarConfig(ConfigModel):
    enabled: StrictBool = True
    model_key: NonEmptyString | None = None
    timeout_seconds: Seconds = 45


class SkillConfig(ConfigModel):
    catalog: CatalogPaginationConfig = Field(default_factory=CatalogPaginationConfig)
    storage: SkillStorageConfig = Field(default_factory=SkillStorageConfig)
    archive: SkillArchiveConfig = Field(default_factory=SkillArchiveConfig)
    import_settings: SkillImportConfig = Field(
        default_factory=SkillImportConfig, alias="import"
    )
    avatar: SkillAvatarConfig = Field(default_factory=SkillAvatarConfig)


class ConnectorOAuthConfig(ConfigModel):
    credential_key_env: SecretRef = "AGENTKIT_MCP_CREDENTIAL_KEY"
    redirect_uri: str | None = None
    redirect_uri_env: SecretRef | None = "AGENTKIT_MCP_OAUTH_REDIRECT_URI"
    timeout_seconds: Seconds = 10
    state_lifetime_seconds: Seconds = 600
    refresh_window_seconds: NonNegativeSeconds = 15
    token_lifetime_seconds: PositiveInt = 3600
    max_token_lifetime_seconds: PositiveInt = 31_536_000


class ConnectorConfig(ConfigModel):
    catalog: CatalogPaginationConfig = Field(default_factory=CatalogPaginationConfig)
    oauth: ConnectorOAuthConfig = Field(default_factory=ConnectorOAuthConfig)


class ToolDefaultsConfig(ConfigModel):
    registered_ids: list[NonEmptyString] | None = None


class KnowledgeBaseToolConfig(ConfigModel):
    query_url: NonEmptyString | None = None
    timeout_seconds: Seconds = 1800

    @field_validator("query_url")
    @classmethod
    def check_query_url(cls, value: str | None) -> str | None:
        if value is not None:
            url = urlsplit(value)
            if (
                url.scheme not in ("http", "https")
                or not url.hostname
                or url.username is not None
                or url.query
                or url.fragment
            ):
                raise ValueError(
                    "queryUrl must be an HTTP URL without credentials, query or fragment"
                )
        return value


class ToolConfig(ConfigModel):
    catalog: CatalogPaginationConfig = Field(default_factory=CatalogPaginationConfig)
    defaults: ToolDefaultsConfig = Field(default_factory=ToolDefaultsConfig)
    knowledge_base: KnowledgeBaseToolConfig = Field(default_factory=KnowledgeBaseToolConfig)


class AccessConfig(ConfigModel):
    company_group_id: Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[\w.-]+$")] = "company"
    company_group_name: Annotated[str, Field(min_length=1, max_length=128)] = "公司组"
    allow_private_self_use: StrictBool = True
    allow_personal_self_use: StrictBool = True


class ProjectDefaultsConfig(ConfigModel):
    name: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)] = (
        "默认项目"
    )
    max_name_length: Annotated[int, Field(strict=True, gt=0, le=128)] = 128


class ProjectContextConfig(ConfigModel):
    """项目上下文文件枚举限额。"""

    max_files: PositiveInt = 50
    max_directories: PositiveInt = 200


class SandboxWorkspaceConfig(ConfigModel):
    """通用工作区的执行、生命周期和网关配置，持久目录统一由 runtime.root 指定。"""

    inputs_read_only: StrictBool = True
    ready_timeout_seconds: Seconds = 60
    timeout_seconds: Annotated[int, Field(strict=True, ge=60)] = 3600
    bootstrap_timeout_seconds: Seconds = 600
    ttl_seconds: Seconds = 900
    sweep_interval_seconds: Seconds = 60
    renew_interval_seconds: Seconds = 60
    gateway_port: Annotated[int, Field(strict=True, ge=1, le=65535)] = 5600
    gateway_tmp_dir: NonEmptyString = "/dev/shm"
    gateway_home: NonEmptyString = "/root/.agentscope"
    instructions: str = "企业沙箱挂载根目录：{workdir}。"
    bootstrap_commands: list[str] = Field(
        default_factory=lambda: [
            "apt-get update -qq && apt-get install -y --no-install-recommends curl ca-certificates ripgrep bubblewrap && update-ca-certificates && rm -rf /var/lib/apt/lists/*",
            "curl -LsSf https://astral.sh/uv/{uv_version}/install.sh | env UV_INSTALL_DIR=/usr/local/bin INSTALLER_NO_MODIFY_PATH=1 sh",
            "uv venv {gateway_venv}",
            "uv pip install --python {gateway_python} {pip_requirements}",
            "uv pip install --python {gateway_python} --no-deps 'agentscope==2.0.12'",
        ]
    )
    max_skill_bytes: PositiveInt = DEFAULT_SKILL_ARCHIVE_MAX_BYTES
    # 原生轻量网关未安装 Tool 模块的传递依赖，调用 MCP 工具时才会触发这些导入。
    extra_pip: list[str] = Field(
        default_factory=lambda: [
            "docstring-parser",
            "jinja2",
            "aiofiles",
            "python-frontmatter",
            "tree-sitter",
            "tree-sitter-bash",
            "pypdf",
        ]
    )

    @model_validator(mode="after")
    def validate_renew_interval(self):
        if self.renew_interval_seconds >= self.timeout_seconds:
            raise ValueError("沙箱续期间隔必须小于实例有效期")
        return self

    @field_validator("instructions")
    @classmethod
    def clarify_legacy_mount_hint(cls, value):
        if value == "当前执行环境为企业沙箱，工作根目录：{workdir}。":
            return cls.model_fields["instructions"].default
        return value

    @field_validator("gateway_home", "gateway_tmp_dir")
    @classmethod
    def validate_absolute_directory(cls, value):
        path = PurePosixPath(value)
        if not path.is_absolute() or ".." in path.parts or path == PurePosixPath("/"):
            raise ValueError("沙箱目录必须是限定的绝对路径")
        return str(path)


class SandboxConfig(SandboxWorkspaceConfig):
    """sandbox 节点统一声明执行与连接参数；注入的公司 Client 可自行管理连接。"""

    domain: NonEmptyString | None = None
    api_key_env: SecretRef = "OPEN_SANDBOX_API_KEY"
    protocol: Literal["http", "https"] = "http"
    image: NonEmptyString = "python:3.11-slim"
    use_server_proxy: StrictBool = True
    request_timeout_seconds: Seconds = 600
    env: dict[str, str] = Field(default_factory=dict)
    resource: dict[str, str] = Field(
        default_factory=lambda: {"cpu": "1", "memory": "1Gi"}
    )
    entrypoint: list[str] = Field(default_factory=lambda: ["tail", "-f", "/dev/null"])

    @field_validator("domain")
    @classmethod
    def validate_domain(cls, value):
        if value is None:
            return value
        url = urlsplit("http://" + value)
        if (
            not url.hostname
            or url.username
            or url.password
            or url.path
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "sandbox domain 必须是 host[:port]，不包含协议、凭据或路径"
            )
        return value


class WorkspaceRuntimeConfig(ConfigModel):
    """声明 NAS 根目录及沙箱执行提供方。"""

    root: NonEmptyString
    mode: Literal["pks"] = "pks"
    sandbox: SandboxConfig

    @field_validator("root")
    @classmethod
    def validate_root(cls, value):
        path = PurePosixPath(value)
        if not path.is_absolute() or ".." in path.parts or path == PurePosixPath("/"):
            raise ValueError("workspace root 必须是限定的绝对路径")
        return str(path)


class ProjectUploadConfig(ConfigModel):
    max_bytes: PositiveInt


class ProjectScanConfig(ConfigModel):
    max_depth: PositiveInt = 32
    max_entries: PositiveInt = 10_000
    max_path_bytes: PositiveInt = 2048
    max_total_bytes: PositiveInt = DEFAULT_WORKSPACE_TREE_BYTES
    read_chunk_bytes: PositiveInt = 1024 * 1024


class ProjectReferenceConfig(ConfigModel):
    """文件框选与聊天引用限制；接口只向前端返回本组非敏感配置。"""

    max_count: PositiveInt = 4
    max_total_bytes: PositiveInt = 1_048_576
    max_image_bytes: PositiveInt = 262_144
    max_image_pixels: PositiveInt = 1_500_000
    max_image_edge: PositiveInt = 1600
    max_regions: PositiveInt = 8
    min_region_pixels: PositiveInt = 5
    max_excerpt_chars: PositiveInt = 8000
    max_note_chars: PositiveInt = 500
    capture_timeout_ms: PositiveInt = 15_000
    jpeg_quality: Annotated[float, Field(strict=True, gt=0, le=1)] = 0.85
    jpeg_min_quality: Annotated[float, Field(strict=True, gt=0, le=1)] = 0.25
    jpeg_quality_step: Annotated[float, Field(strict=True, gt=0, le=1)] = 0.15

    @model_validator(mode="after")
    def validate_reference_limits(self):
        if self.max_image_bytes > self.max_total_bytes:
            raise ValueError("maxImageBytes 不能超过 maxTotalBytes")
        if self.jpeg_min_quality > self.jpeg_quality:
            raise ValueError("jpegMinQuality 不能超过 jpegQuality")
        return self


class ProjectPreviewCacheConfig(ConfigModel):
    is_enabled: StrictBool = True
    root: NonEmptyString = "var/cache/document-preview"
    ttl_seconds: Seconds = 86400
    max_entries: PositiveInt = 128
    max_total_bytes: PositiveInt = 536870912
    renderer_revision: PositiveInt = 1


class ProjectPreviewConfig(ConfigModel):
    cache: ProjectPreviewCacheConfig = Field(default_factory=ProjectPreviewCacheConfig)
    font_directories: list[NonEmptyString] = Field(default_factory=list)
    font_config_file: NonEmptyString | None = None
    reference: ProjectReferenceConfig = Field(default_factory=ProjectReferenceConfig)
    timeout_seconds: Seconds = 45
    max_bytes: PositiveInt = DEFAULT_WORKSPACE_UPLOAD_BYTES
    max_concurrent: PositiveInt = 2
    max_pending: PositiveInt = 4


class ProjectDeliveryConfig(ConfigModel):
    max_entries: PositiveInt = 10_000
    max_total_bytes: PositiveInt = DEFAULT_WORKSPACE_TREE_BYTES


class ProjectDownloadConfig(ConfigModel):
    secret_env: SecretRef = "AGENTKIT_DOWNLOAD_SECRET"
    min_secret_length: Annotated[int, Field(strict=True, ge=32)] = 32


class ProjectChangesConfig(PaginationConfig):
    enabled: bool = False
    writing_tools: list[NonEmptyString] = Field(
        default_factory=lambda: [
            "Write",
            "Edit",
            "Bash",
            "PowerShell",
            "CreateDemoReport",
        ]
    )


class ProjectWorkbookConfig(ConfigModel):
    """浏览器工作簿打开和引用预算；由项目文件管理接口公开。"""

    max_bytes: PositiveInt = DEFAULT_WORKSPACE_UPLOAD_BYTES
    max_reference_cells: PositiveInt = 2000
    max_entries: PositiveInt = 1000
    max_entry_bytes: PositiveInt = DEFAULT_WORKSPACE_UPLOAD_BYTES
    max_expanded_bytes: PositiveInt = 52_428_800


class ProjectPresentationConfig(ConfigModel):
    """PPTX 页面管理及目录缩略图预算。"""

    max_bytes: PositiveInt = DEFAULT_WORKSPACE_UPLOAD_BYTES
    max_entries: PositiveInt = 5000
    max_entry_bytes: PositiveInt = DEFAULT_WORKSPACE_UPLOAD_BYTES
    max_expanded_bytes: PositiveInt = 104_857_600
    max_slides: PositiveInt = 200
    max_title_chars: PositiveInt = 120
    thumbnail_width: PositiveInt = 144
    max_thumbnail_pixels: PositiveInt = 65_536
    thumbnail_concurrency: PositiveInt = 2


class ProjectMemoryConfig(ConfigModel):
    is_enabled: StrictBool = False
    top_k: PositiveInt = 5


class ProjectConfig(ConfigModel):
    """项目文件、预览、上下文、记忆和交付配置。"""

    memory: ProjectMemoryConfig = Field(default_factory=ProjectMemoryConfig)
    defaults: ProjectDefaultsConfig = Field(default_factory=ProjectDefaultsConfig)
    context: ProjectContextConfig = Field(default_factory=ProjectContextConfig)
    changes: ProjectChangesConfig = Field(default_factory=ProjectChangesConfig)
    upload: ProjectUploadConfig
    scan: ProjectScanConfig = Field(default_factory=ProjectScanConfig)
    preview: ProjectPreviewConfig = Field(default_factory=ProjectPreviewConfig)
    workbook: ProjectWorkbookConfig = Field(default_factory=ProjectWorkbookConfig)
    presentation: ProjectPresentationConfig = Field(
        default_factory=ProjectPresentationConfig
    )
    delivery: ProjectDeliveryConfig = Field(default_factory=ProjectDeliveryConfig)
    download: ProjectDownloadConfig = Field(default_factory=ProjectDownloadConfig)


class WorkspaceReadGuardConfig(ConfigModel):
    """Read 二进制拦截的采样预算和控制字节占比阈值，由 Nacos 提供。"""

    sample_bytes: PositiveInt = 4096
    control_byte_ratio_threshold: Annotated[
        float, Field(ge=0, le=1, allow_inf_nan=False)
    ] = 0.3


class WorkspaceProbeConfig(ConfigModel):
    """工作区分层探测的频率、单阶段预算和只读运行环境命令。"""

    interval_seconds: Seconds = 30
    full_interval_seconds: Seconds = 300
    timeout_seconds: Seconds = 15
    retry_attempts: PositiveInt = 2
    retry_delay_seconds: NonNegativeSeconds = 0.25
    failure_cooldown_seconds: Seconds = 60
    command: list[NonEmptyString] = Field(default_factory=lambda: ["sh", "-c", ":"])
    storage_python: NonEmptyString = "{gateway_python}"
    runtime_commands: list[list[NonEmptyString]] = Field(
        default_factory=lambda: [
            [
                "{gateway_python}",
                "-c",
                "import agentscope, mcp; import sys; print(sys.version)",
            ],
            ["sh", "-c", "command -v curl >/dev/null && command -v rg >/dev/null"],
        ]
    )

    @model_validator(mode="after")
    def validate_probe_policy(self):
        if self.full_interval_seconds < self.interval_seconds:
            raise ValueError("完整探测间隔不能小于轻量探测间隔")
        if (
            not self.command
            or not self.runtime_commands
            or any(not command for command in self.runtime_commands)
        ):
            raise ValueError("工作区探测命令不能为空")
        return self


class WorkspaceLockConfig(ConfigModel):
    """复用消息总线租约的工作区互斥预算，不保存业务连接。"""

    lease_seconds: Seconds = 90
    wait_timeout_seconds: Seconds = 30


class WorkspaceFilesConfig(ConfigModel):
    """选择工作区文件由 Agent 宿主读取还是交给 Linux 文件服务。"""

    win: StrictBool = False
    endpoint: NonEmptyString | None = None
    token_env: SecretRef = "AGENTKIT_NAS_FILE_TOKEN"
    timeout_seconds: Seconds = 60

    @model_validator(mode="after")
    def validate_connection(self):
        if self.win and self.endpoint is None:
            raise ValueError("agentkit.workspace.files.endpoint 不能为空")
        if self.endpoint is not None:
            url = urlsplit(self.endpoint)
            if (
                url.scheme not in ("http", "https")
                or not url.hostname
                or url.username is not None
                or url.query
                or url.fragment
            ):
                raise ValueError("文件服务 endpoint 必须为无凭据的 HTTP(S) 地址")
        return self


class WorkspaceConfig(ConfigModel):
    """配置工作区执行环境与文件访问。"""

    runtime: WorkspaceRuntimeConfig
    probe: WorkspaceProbeConfig = Field(default_factory=WorkspaceProbeConfig)
    lock: WorkspaceLockConfig = Field(default_factory=WorkspaceLockConfig)
    files: WorkspaceFilesConfig = Field(default_factory=WorkspaceFilesConfig)
    read_guard: WorkspaceReadGuardConfig = Field(
        default_factory=WorkspaceReadGuardConfig
    )


class ModelSpec(ConfigModel):
    key: NonEmptyString
    display_name: str
    model: NonEmptyString
    credential_type: str = "openai_credential"
    model_class: str = "openai_chat"
    base_url: str | None = None
    api_key_env: SecretRef
    parameters: dict = Field(default_factory=dict)


class ModelCatalogConfig(ConfigModel):
    models: list[ModelSpec] = Field(min_length=1)


class ModelSelectionConfig(ConfigModel):
    default_key: NonEmptyString
    allow_override: StrictBool = True
    allowed_keys: list[NonEmptyString] = Field(default_factory=list)


class ModelGatewayConfig(ConfigModel):
    max_concurrent_calls: PositiveInt = 4
    repeat_sentence_limit: Annotated[int, Field(strict=True, ge=2)] = 16
    max_retry_after_seconds: NonNegativeSeconds = 30
    max_retries: Annotated[int, Field(strict=True, ge=0, le=3)] = 1
    rate_limit_codes: list[NonEmptyString] = Field(default_factory=list)


class ModelConfig(ConfigModel):
    gateway: ModelGatewayConfig = Field(default_factory=ModelGatewayConfig)
    catalog: ModelCatalogConfig
    selection: ModelSelectionConfig


class CyberArkConfig(ConfigModel):
    """CCP REST 定位及 TLS 配置；账号密码仅在建立物理连接前获取。"""

    endpoint: NonEmptyString
    app_id: NonEmptyString
    safe: NonEmptyString
    object_name: NonEmptyString
    folder: NonEmptyString = "Root"
    timeout_seconds: Seconds = 10
    tls_ca_file: NonEmptyString | None = None
    client_cert_file: NonEmptyString | None = None
    client_key_file: NonEmptyString | None = None

    @model_validator(mode="after")
    def check_transport(self):
        url = urlsplit(self.endpoint)
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.query
            or url.fragment
        ):
            raise ValueError("CCP requires an HTTPS endpoint without URL credentials")
        if bool(self.client_cert_file) != bool(self.client_key_file):
            raise ValueError(
                "CCP client certificate and key must be configured together"
            )
        return self


class PostgresConnectionConfig(ConfigModel):
    """数据库地址与取密模式；密码用 SecretStr 避免配置对象意外输出明文。"""

    mode: Literal["key", "cyberark"] = "key"
    host: NonEmptyString = "127.0.0.1"
    port: Annotated[int, Field(strict=True, gt=0, le=65535)] = 5432
    database: NonEmptyString = "agentscope"
    username: NonEmptyString = "agentkit"
    password: SecretStr | None = None
    cyberark: CyberArkConfig | None = None
    connect_timeout_seconds: Seconds = 10
    ssl_mode: Literal["disable", "require", "verify-full"] = "disable"
    ssl_ca_file: NonEmptyString | None = None

    @model_validator(mode="after")
    def check_credentials(self):
        if self.mode == "cyberark" and (
            self.cyberark is None or self.password is not None
        ):
            raise ValueError(
                "cyberark mode requires CCP settings and no static password"
            )
        if self.mode == "key" and self.cyberark is not None:
            raise ValueError("key mode cannot contain CCP settings")
        if self.ssl_ca_file is not None and self.ssl_mode != "verify-full":
            raise ValueError("sslCaFile requires verify-full mode")
        return self


class PostgresPoolConfig(ConfigModel):
    size: PositiveInt = 10
    max_overflow: NonNegativeInt = 10


class PostgresConfig(ConfigModel):
    connection: PostgresConnectionConfig = Field(
        default_factory=PostgresConnectionConfig
    )
    pool: PostgresPoolConfig = Field(default_factory=PostgresPoolConfig)


class KafkaConnectionConfig(ConfigModel):
    deployment_mode: Literal["standalone", "cluster"] = "standalone"
    bootstrap_servers: list[NonEmptyString] = Field(
        default_factory=lambda: ["127.0.0.1:9092"], min_length=1
    )
    topic_prefix: NonEmptyString = "egis-agentkit"
    consumer_group: NonEmptyString = "egis-agentkit-wakeup-v1"


class KafkaTopicConfig(ConfigModel):
    partitions: PositiveInt = 8
    replication_factor: PositiveInt = 1


class KafkaTransportConfig(ConfigModel):
    buffer_size: PositiveInt = 256
    startup_timeout_seconds: Seconds = 45
    poll_timeout_milliseconds: PositiveInt = 200
    full_buffer_backoff_seconds: Seconds = 0.05
    retry_backoff_seconds: Seconds = 0.5
    expiry_sweep_seconds: Seconds = 60
    partition_fetch_max_bytes: PositiveInt = 1024 * 1024
    fetch_max_bytes: PositiveInt = 4 * 1024 * 1024


class KafkaBroadcastConfig(ConfigModel):
    inline_max_bytes: Annotated[int, Field(strict=True, gt=0, le=1024 * 1024)] = (
        512 * 1024
    )
    max_bytes: PositiveInt = 32 * 1024 * 1024
    max_key_bytes: PositiveInt = 64 * 1024
    payload_ttl_seconds: PositiveInt = 3600
    storage_timeout_seconds: Seconds = 30


class KafkaConfig(ConfigModel):
    connection: KafkaConnectionConfig = Field(default_factory=KafkaConnectionConfig)
    topics: KafkaTopicConfig = Field(default_factory=KafkaTopicConfig)
    transport: KafkaTransportConfig = Field(default_factory=KafkaTransportConfig)
    broadcast: KafkaBroadcastConfig = Field(default_factory=KafkaBroadcastConfig)


class RedisConfig(ConfigModel):
    host: NonEmptyString = "127.0.0.1"
    port: Annotated[int, Field(strict=True, ge=1, le=65535)] = 6380
    db: NonNegativeInt = 0
    password_env: SecretRef | None = None
    max_connections: PositiveInt = 128
    connect_timeout_seconds: Seconds = 3.0
    socket_timeout_seconds: Seconds = 5.0
    retention_seconds: PositiveInt = 86_400


class NacosRefreshConfig(ConfigModel):
    interval_seconds: Seconds = 10
    failure_interval_seconds: Seconds = 10


class NacosConfig(ConfigModel):
    refresh: NacosRefreshConfig = Field(default_factory=NacosRefreshConfig)


class TracingConfig(ConfigModel):
    """OTLP HTTP 导出、采样和批处理限制；启动后变更需要重启。"""

    enabled: StrictBool = False
    endpoint: NonEmptyString = "http://127.0.0.1:6006/v1/traces"
    project_name: NonEmptyString = "egis-agentkit"
    http_project_name: NonEmptyString | None = "egis-agentkit-http"
    service_name: NonEmptyString = "egis-agentkit"
    sample_ratio: Annotated[
        float, Field(strict=True, ge=0, le=1, allow_inf_nan=False)
    ] = 1.0
    export_timeout_seconds: Seconds = 10
    shutdown_timeout_milliseconds: PositiveInt = 5000
    max_queue_size: PositiveInt = 2048
    max_export_batch_size: PositiveInt = 512
    schedule_delay_milliseconds: PositiveInt = 5000
    headers: dict[str, SecretStr] = Field(default_factory=dict)

    @model_validator(mode="after")
    def check_export(self):
        url = urlsplit(self.endpoint)
        if (
            url.scheme not in ("http", "https")
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "OTLP requires an HTTP(S) endpoint without URL credentials"
            )
        if self.max_export_batch_size > self.max_queue_size:
            raise ValueError("maxExportBatchSize exceeds maxQueueSize")
        return self


class LoggingConfig(ConfigModel):
    """Framework 的日志级别、格式、输出目录和 HTTP 访问日志开关。"""

    TEXT_FIELDS: ClassVar[frozenset[str]] = frozenset(
        {
            "time",
            "level",
            "logger",
            "package",
            "function",
            "component",
            "file",
            "line",
            "message",
        }
    )
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    format: Literal["json", "text"] = "json"
    text_pattern: NonEmptyString = "{time} [{level}] {package}.{function} - {message}"
    text_date_format: NonEmptyString | None = None
    access_log: StrictBool = True
    directory: Path | None = None

    @field_validator("text_pattern")
    @classmethod
    def check_text_pattern(cls, pattern: str) -> str:
        if "\n" in pattern or "\r" in pattern:
            raise ValueError("textPattern must be a single line")
        fields = set()
        for _, field, spec, conversion in Formatter().parse(pattern):
            if field is not None:
                if field not in cls.TEXT_FIELDS or spec or conversion:
                    raise ValueError("textPattern only supports simple log field names")
                fields.add(field)
        if "message" not in fields:
            raise ValueError("textPattern must include {message}")
        return pattern

    @field_validator("text_date_format")
    @classmethod
    def check_text_date_format(cls, date_format: str | None) -> str | None:
        if date_format is not None:
            datetime.now(timezone.utc).strftime(date_format)
        return date_format

    @field_validator("directory")
    @classmethod
    def check_directory(cls, directory: Path | None) -> Path | None:
        if directory is not None and not directory.is_absolute():
            raise ValueError("directory must be an absolute path")
        return directory


class ClientConfig(ConfigModel):
    postgres: PostgresConfig = Field(default_factory=PostgresConfig)
    kafka: KafkaConfig = Field(default_factory=KafkaConfig)
    redis: RedisConfig = Field(default_factory=RedisConfig)
    nacos: NacosConfig = Field(default_factory=NacosConfig)
    tracing: TracingConfig = Field(default_factory=TracingConfig)


class AgentKitConfig(ConfigModel):
    revision: PositiveInt
    admin: AdminConfig = Field(default_factory=AdminConfig)
    agent: AgentConfig = Field(default_factory=AgentConfig)
    team: TeamConfig = Field(default_factory=TeamConfig)
    skill: SkillConfig = Field(default_factory=SkillConfig)
    session: SessionConfig = Field(default_factory=SessionConfig)
    connector: ConnectorConfig = Field(default_factory=ConnectorConfig)
    tool: ToolConfig = Field(default_factory=ToolConfig)
    access: AccessConfig = Field(default_factory=AccessConfig)
    user: IdentityConfig
    project: ProjectConfig
    workspace: WorkspaceConfig
    model: ModelConfig
    client: ClientConfig = Field(default_factory=ClientConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
