# AgentKit 1.0.5

定时任务的手动试跑、到期执行和有状态续跑使用同一套目录权限。每个项目共用 `.work/schedules/` 存放中间文件，`artifacts/schedules/` 存放交付文件。其余项目文件只读。定时 Bash 使用独立的网络命名空间。

## 从 1.0.4 升级

1. 记录当前 API、Worker、Frontend、沙箱镜像和 Nacos 配置版本。此次升级无需执行数据库迁移。
2. 使用更新后的 `scripts/build_workspace_image.py` 构建沙箱镜像，并按 [Nacos 配置说明](nacos.md) 更新实际使用的镜像或初始化命令。镜像需要 `/usr/bin/bwrap`，容器运行策略需支持非特权用户命名空间。
3. 在与生产沙箱相同的 Linux 运行用户和容器策略下执行 `EGIS_TEST_SCHEDULE_BWRAP=1 pytest -q tests/test_schedule_workspace.py::test_linux_scheduled_shell_enforces_writes`。该用例检查 Python、Shell 重定向以及目录外文件的写入保护。
4. 使用 HTTP NAS 的环境先升级文件服务，再将 Framework 与 App 升级到 1.0.5 并重启 API、Worker，随后发布同版本前端。
5. 试跑一个已有的 `dont_ask` 任务，使用 Python 读取项目输入并将报告写入 `artifacts/schedules/`。核对运行记录和交付文件，再用一次到期执行验证自动调度。

## 回退

恢复原有 API、Worker、Frontend、沙箱镜像和 Nacos 配置。升级期间生成的工作文件与产物保留在上述两个项目子目录中。
