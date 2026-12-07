"""Run scheduled Bash and its children in a read-only filesystem view."""

from agentscope.permission import PermissionBehavior, PermissionDecision, PermissionMode
from agentscope.tool import Bash, ExecResult


class _ScheduledShell:
    os_name = "posix"

    def __init__(self, backend, project, work, artifacts, skills):
        self.backend = backend
        self.work = str(work)
        # Only expose the runtime, selected skills and this project's mounts.
        # The gateway, its sockets and other sessions are outside this namespace.
        self.launcher = [
            "/usr/bin/bwrap",
            "--unshare-all",
            "--unshare-user",
            "--cap-drop",
            "ALL",
            "--die-with-parent",
            "--new-session",
            "--clearenv",
            "--setenv",
            "PATH",
            "/usr/local/bin:/usr/bin:/bin",
            "--setenv",
            "LANG",
            "C.UTF-8",
            "--setenv",
            "HOME",
            self.work,
            "--setenv",
            "TMPDIR",
            self.work,
        ]
        for path in ("/usr", "/bin", "/lib", "/etc"):
            self.launcher.extend(["--ro-bind", path, path])
        for path in ("/lib64", "/sbin", "/opt"):
            self.launcher.extend(["--ro-bind-try", path, path])
        for path in ("/dev/null", "/dev/zero", "/dev/urandom"):
            self.launcher.extend(["--dev-bind", path, path])
        self.launcher.extend(["--ro-bind", str(project), str(project)])
        self.launcher.extend(["--ro-bind", str(skills), str(skills)])
        for path in (work, artifacts):
            self.launcher.extend(["--bind", str(path), str(path)])
        self.launcher.extend(["--chdir", self.work, "--remount-ro", "/", "--"])

    async def exec_shell(self, command, *, cwd=None, timeout=None):
        try:
            result = await self.backend.exec_shell(
                [*self.launcher, *command], cwd=self.work, timeout=timeout
            )
        except FileNotFoundError as exc:
            raise RuntimeError(
                "定时任务文件隔离启动失败，沙箱缺少 /usr/bin/bwrap 或工作目录"
            ) from exc
        if not result.ok() and (
            result.stderr.startswith(b"bwrap:")
            or (result.exit_code == 127 and b"/usr/bin/bwrap" in result.stderr)
        ):
            return ExecResult(
                result.exit_code,
                result.stdout,
                "定时任务文件隔离启动失败，请检查沙箱镜像和用户命名空间配置。\n".encode()
                + result.stderr,
            )
        return result

    def __getattr__(self, name):
        # Native Bash also consults the backend for path metadata in safety checks.
        return getattr(self.backend, name)


class ScheduledBash(Bash):
    def __init__(self, *, backend, project, work, artifacts, skills):
        super().__init__(
            cwd=str(work),
            backend=_ScheduledShell(backend, project, work, artifacts, skills),
        )

    async def check_permissions(self, tool_input, context):
        decision = await super().check_permissions(tool_input, context)
        if (
            context.mode == PermissionMode.DONT_ASK
            and decision.behavior == PermissionBehavior.PASSTHROUGH
            and tool_input.get("command")
        ):
            return PermissionDecision(
                behavior=PermissionBehavior.ALLOW,
                message="允许在定时任务专用目录范围内执行命令",
                decision_reason="Command runs inside the scheduled task filesystem boundary",
            )
        return decision
