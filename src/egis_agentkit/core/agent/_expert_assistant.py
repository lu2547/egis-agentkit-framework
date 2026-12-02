"""默认专家助手的稳定定义身份。"""

from uuid import NAMESPACE_URL, uuid5

EXPERT_ASSISTANT_NAME = "expert-assistant"
EXPERT_ASSISTANT_ID = uuid5(NAMESPACE_URL, f"egis-agentkit:{EXPERT_ASSISTANT_NAME}").hex
