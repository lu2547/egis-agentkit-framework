"""登记默认专家助手的目录查询及私有专家创建工具。"""

from functools import partial

from egis_agentkit.tool._expert_tools import (
    CreatePersonalExpert,
    PrepareExpertDraft,
    SearchExpertResources,
)

EXPERT_TOOL_VERSION = "1.0.0"
EXPERT_TOOLS = (SearchExpertResources, PrepareExpertDraft, CreatePersonalExpert)


def deploy_expert_tools(registry, resources):
    for tool in EXPERT_TOOLS:
        registry.deploy(
            tool.name,
            EXPERT_TOOL_VERSION,
            partial(tool, resources=resources),
            description=tool.description,
            input_schema=tool.input_schema,
            dependency_only=True,
        )
