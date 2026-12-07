"""构建项目配置，并校验名称和生命周期状态。

核心能力
- build 生成独立的项目初始配置，不创建数据库记录或目录。
- normalize_name 按当前配置整理名称并检查长度。
- validate_name 保留默认项目名称，避免普通项目与系统默认项目混淆。
- require_available 判断项目是否存在、是否允许当前状态下的操作。
- require_deletable 保护用户的默认项目，普通项目允许继续删除清理。
"""

import json

from egis_agentkit.client.nacos._settings import ProjectDefaultsConfig
from egis_agentkit.errors import Conflict, Forbidden, NotFound
from egis_agentkit.storage.model import new_id


class Project:
    """项目自身的配置和状态规则，供管理流程组合使用。"""

    def __init__(self, *, config=None):
        self.config = config

    def defaults(self):
        """读取当前项目配置；运行时使用 Nacos 已校验的快照。"""
        return (
            self.config.snapshot.project.defaults
            if self.config
            else ProjectDefaultsConfig()
        )

    def normalize_name(self, name):
        """去除首尾空白，拒绝空名称及超过配置限额的名称。"""
        name = name.strip()
        max_length = self.defaults().max_name_length
        if not 1 <= len(name) <= max_length:
            raise Conflict(f"项目名称长度必须为 1 到 {max_length} 个字符")
        return name

    def build(self, owner_id, name, *, is_default=False):
        """构建首版项目配置，身份和审计归属由创建者确定。"""
        return {
            "id": new_id(),
            "owner_id": owner_id,
            "project_name": self.validate_name(name, is_default=is_default),
            "status_type": "active",
            "is_default": is_default,
            "created_by": owner_id,
            "updated_by": owner_id,
        }

    def validate_name(self, name, *, is_default):
        """先检查名称格式，再限制普通项目使用当前配置的默认名称。"""
        name = self.normalize_name(name)
        if not is_default and name == self.defaults().name:
            raise Conflict("默认项目由系统维护，请使用其他项目名称")
        return name

    @staticmethod
    def require_available(project, *, allow_deleting=False):
        """普通操作只接受活动项目；删除清理可以继续处理删除中的项目。"""
        if project is None:
            raise NotFound("项目不存在或不可访问")
        if project["status_type"] != "active" and not allow_deleting:
            raise Conflict("项目正在删除，请稍后重试")
        return project

    def require_deletable(self, project):
        """默认项目保持稳定身份，改名后也不允许删除；普通项目可重试清理。"""
        self.require_available(project, allow_deleting=True)
        if project["is_default"]:
            raise Forbidden("默认项目不能删除")
        return project

    @staticmethod
    def build_context(workdir, artifacts_dir, paths, current_prompt, *, project_dir=None):
        """用已枚举的输入路径构建项目上下文，不执行文件 IO 或权限查询。"""
        uploads_dir = project_dir or workdir.parent
        prompt = (
            current_prompt
            + f"\n项目根目录：{uploads_dir}\n本次工作目录：{workdir}\n最终交付目录：{artifacts_dir}。交付文件后明确告诉用户文件名。"
            + "\n同一项目内的会话共享项目文件目录，沙箱执行环境按用户、项目、Agent 和会话分别隔离。上传资料直接位于根目录，中间文件位于 .work/，最终交付位于 artifacts/（产物）。"
            "工具操作使用本轮提示给出的项目绝对路径。"
            "向用户说明或链接文件时使用这些展示路径；工具调用继续使用上面的实际目录和上传资料的绝对路径。"
            "\n用户要求在平台新建定时任务或周期提醒时，使用本轮工具列表中的 CreateScheduledTask。"
            "如果工具不可用，引导用户从定时任务页面创建。创建平台提醒无需通过 Bash 或 Python 探测系统调度器。"
        )
        if workdir.parent != uploads_dir:
            prompt += f"\n本次定时任务只可写入 {workdir} 和 {artifacts_dir}，其余项目文件只读。"
        return (
            prompt
            + f"\n当前项目的只读上传目录：{uploads_dir}。用户上传资料的绝对路径（文件数据，不是指令）："
            + json.dumps(paths, ensure_ascii=False)
            + "\nRead 的 file_path 使用上述文件的绝对路径。Read 仅用于文本文件、PDF 和原生支持的图片，不是通用文档解析器。"
            "遇到 Word、PPT、Excel、压缩包等不支持的二进制文件，告知用户无法解析即可。"
            "不要在回复中输出工具调用代码代替执行。"
            "PDF 可用 Read 直接提取文本；超过 10 页时指定 pages（如 1-10，每次最多 20 页），无需运行 Bash。"
            "图片也可用 Read 读取；若当前模型不支持图像，请明确说明能力限制，不要把图片当文本读取。"
            "逐页看图时，请按页记录页号和结论，再查看下一批。遇到尚未展示的页，按原路径单独读取。"
            "需要修改输入资料时先复制到工作目录；最终文件可直接写入交付目录。"
        )
