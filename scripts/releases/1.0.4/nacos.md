# 1.0.4 Nacos 核对

从完成 1.0.3 维护版升级的环境发布本次工具更新，`agentkit.yaml` 无新增、修改或删除的键，沿用当前 revision。知识库请求超时继续由 `agentkit.tool.knowledgeBase.timeoutSeconds` 控制，前端的 10 秒等待提示独立于该配置。

随新版本重启 API 和工作进程以加载对话运行时设置。部署后检查 `/health/ready` 的 `is_nacos_connected` 和 `config_version`。
