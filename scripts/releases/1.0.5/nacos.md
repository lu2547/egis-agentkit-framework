# 1.0.5 Nacos 配置

沿用现有配置键，根据沙箱供给方式更新 `agentkit.yaml`。

| 配置路径 | 更新方式 |
| --- | --- |
| `agentkit.workspace.runtime.sandbox.image` | 使用预构建镜像时，填入包含 `/usr/bin/bwrap` 的新镜像标识。 |
| `agentkit.workspace.runtime.sandbox.bootstrapCommands` | 使用启动时安装依赖的镜像且已自定义此列表时，在已有系统包安装命令中加入 `bubblewrap`。完整示例见 [agentkit.yaml](../../../examples/nacos/agentkit.yaml)。 |

按环境现有流程发布新配置并重启 API 和 Worker。容器对非特权用户命名空间的支持由沙箱运行策略决定，需在实际运行环境中验证。
