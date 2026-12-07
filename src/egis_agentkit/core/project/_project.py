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
        """将当前执行范围和可选的上传路径清单附加到系统提示。"""
        root = project_dir or workdir.parent
        delivery = artifacts_dir.relative_to(root)
        lines = [
            current_prompt,
            "<workspace>",
            f"项目根目录：{root}",
            f"本次工作目录：{workdir}",
            f"最终交付目录：{artifacts_dir}",
            "同一项目的会话共享文件。按项目根目录解析用户引用的相对路径，调用文件工具时使用绝对路径。",
            "上传原件只读。如需修改，先在工作目录创建副本。临时脚本、中间文件和历史版本均放在工作目录。",
            f"交付目录只放最终交付物。回复用实际文件名和项目相对路径给出可打开的链接，例如 [报告.pdf]({delivery}/报告.pdf)。",
        ]
        if workdir.parent != root:
            lines.append("本次运行仅可写入上述工作目录和交付目录，其余项目文件只读。")
        if paths:
            # 保留 JSON 路径可逆，避免文件名被解释为上下文标签。
            inputs = json.dumps(paths, ensure_ascii=False)
            inputs = inputs.replace("<", r"\u003c").replace(">", r"\u003e")
            lines.append(f"上传文件：{inputs}")
        return "\n".join([*lines, "</workspace>"])
