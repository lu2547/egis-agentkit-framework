"""为专家助手检索当前用户可绑定的资源。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from egis_agentkit.errors import InvalidRequest
from egis_agentkit.storage.model import ResourceRef, User

if TYPE_CHECKING:
    from ._catalog import ResourceService


async def search_expert_resources(
    resources: ResourceService,
    user: User,
    *,
    kind: str,
    query: str = "",
    cursor: str | None = None,
) -> dict:
    if kind not in ("skill", "mcp"):
        raise InvalidRequest("专家助手仅可检索技能和 MCP 连接器")
    page = await resources.catalog_page(
        user, kind, query=query, cursor=cursor, usable_only=True
    )
    items = []
    for card in page["items"]:
        binding = ResourceRef(
            resource_type=kind,
            resource_id=card["resource_id"],
            resource_view_type=card["resource_view_type"],
            resource_version=card.get("resource_version"),
        )
        item = {
            "display_name": card["display_name"],
            "description": card["description"],
            "binding": binding.model_dump(mode="json"),
        }
        if kind == "mcp":
            item.update(
                auth_type=card["auth_type"], is_authorized=card["is_authorized"]
            )
        items.append(item)
    return {"items": items, "next_cursor": page["next_cursor"]}
