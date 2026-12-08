# Changelog

## 1.0.7 — 2026-12-08

- 按当前工作区、本轮可调用的工具、已绑定的 Skills 和专家职责生成工作指引。用户本轮的明确要求优先于长期偏好。
- 从个人助理的新旧设置模板中提取用户填写的内容，区分沙箱挂载根目录与当前项目目录。

[升级与回退说明](https://github.com/lu2547/egis-agentkit-framework/blob/1.0.7/scripts/releases/1.0.7/README.md)

## 1.0.6 — 2026-12-07

- 个人 Skill 保留上传的原 ZIP，在线编辑的版本在保存时打包。批准共享时只复制一个版本包，避免逐文件读写。
- 共享版本首次读取时展开，随后复用已展开的目录。只有目录的旧版本在首次发布时自动补包。
- PPT Master 的 13,055 个文件在本机测试中，三次发布耗时的中位数从 4.65 秒降至 21 毫秒。首次读取并展开公共版本耗时约 4.3 秒。

使用 HTTP NAS 的环境应先升级文件服务，再升级 API 与 Worker。[升级与回退说明](https://github.com/lu2547/egis-agentkit-framework/blob/1.0.6/scripts/releases/1.0.6/README.md)

## 1.0.5 — 2026-12-07

- 修复定时任务在 `dont_ask` 模式下误拒绝 Python 和 Shell 重定向的问题。试跑、到期执行和有状态续跑共用项目下的 `.work/schedules/` 与 `artifacts/schedules/` 两个可写目录，其余项目文件只读。
- 定时 Bash 在独立的 Linux 文件系统、进程和网络命名空间运行。沙箱镜像需安装 `bubblewrap`，运行环境需支持非特权用户命名空间。
- 对话中创建提醒时优先使用平台调度工具。提醒到期后，助手直接输出提醒内容。

[升级与回退说明](https://github.com/lu2547/egis-agentkit-framework/blob/1.0.5/scripts/releases/1.0.5/README.md)

## 1.0.4 — 2026-12-05

- 会话工具清单按批次读取用户、资源和授权。工具实际执行时仍校验当前权限。
- 知识库工具可并行检索，增加慢请求成功与超时两种回归，校验结果回到同一条回复。
- 专家向组长汇报，受邀专家无法继续邀请成员。定时任务默认使用完全访问权限，已有任务保留已保存的设置。
- 工作区区分中间文件和明确交付的产物。文件查找支持跳过非 UTF-8 路径。
- 会话历史持久化到 NAS，事件支持 Redis 回放。补充资源共享审核、工具循环检测及会话中断处理。

从旧标签升级，请核对历史存储、审核表及运行配置。[部署与回退说明](https://github.com/lu2547/egis-agentkit-framework/blob/1.0.4/scripts/releases/1.0.4/README.md)

## 1.0.3 — 2026-11-23

- 新增项目定时任务、原生会话队列和引导消息，支持专家候选人及协作进度查询。
- 加入带用户身份校验的知识库检索，支持个人选择工具。改进企业资源管理、NAS 文件访问与运行链路追踪。
- 优化资源查询并提供 PostgreSQL 增量脚本和对应 Nacos 配置说明。

[完整变更](https://github.com/lu2547/egis-agentkit-framework/blob/1.0.3/scripts/releases/1.0.3/release-notes.md) · [升级步骤](https://github.com/lu2547/egis-agentkit-framework/blob/1.0.3/scripts/releases/1.0.3/README.md)

## 1.0.1 — 2026-11-16

- 统一 NAS 工作区根目录，提供首次安装所需的初始化脚本。
- 在分布式租约内检查工作区就绪状态，整理沙箱工作区与提供方的接口。

## 1.0.0 — 2026-11-16

- 首次发布 AgentKit 框架，提供项目工作区、专家协作及资源管理服务。
- 整理运行时存储及资源访问表，将技能归档存入 NAS。
