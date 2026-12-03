"""Keep large batches of native Read results usable within the model's image limit."""

import hashlib
import json

from agentscope.message import (
    Base64Source,
    DataBlock,
    TextBlock,
    ToolCallBlock,
    ToolResultBlock,
)

PRESENTED_IMAGE = "egis_presented_image"
REPEATED_READS = "egis_repeated_image_reads"
_LAST_NOTE = "egis_image_review_note"


def _review_note(reply):
    for block in reversed(reply.content):
        if isinstance(block, TextBlock) and block.text.strip():
            return hashlib.sha256(
                block.text.encode("utf-8", errors="surrogatepass")
            ).hexdigest()
    return None


def has_new_review_note(reply):
    return _review_note(reply) != reply.metadata.get(_LAST_NOTE)


def prepare_image_batch(reply, limit):
    """Select unseen file versions in call order. The SDK enforces the total image limit."""
    if reply is None or limit <= 0:
        return []

    calls = {}
    results = {}
    presented = set()
    for block in reply.content:
        if isinstance(block, ToolCallBlock) and block.name == "Read":
            calls[block.id] = block
        elif isinstance(block, ToolResultBlock) and block.name == "Read":
            if isinstance(previous := block.metadata.get(PRESENTED_IMAGE), dict):
                if isinstance(digest := previous.get("digest"), str):
                    presented.add(digest)
            elif (
                block.state == "success"
                and isinstance(block.output, list)
                and len(block.output) == 1
                and isinstance(image := block.output[0], DataBlock)
                and isinstance(image.source, Base64Source)
                and image.source.media_type.startswith("image/")
            ):
                results[block.id] = block

    batch = []
    for call_id, call in calls.items():
        if call_id not in results:
            continue
        try:
            args = json.loads(call.input)
        except ValueError:
            continue
        path = args.get("file_path") if isinstance(args, dict) else None
        if not isinstance(path, str):
            continue
        block = results[call_id]
        source = block.output[0].source
        key = hashlib.sha256(path.encode("utf-8", errors="surrogatepass"))
        key.update(b"\0")
        key.update(source.data.encode("utf-8"))
        batch.append((block, path, key.hexdigest()))

    if not batch:
        return []

    # Count rereads only once the original pixels were offered to the model.
    # A newly delivered page or a fresh assessment makes the batch productive.
    note_hash = _review_note(reply)
    repeats = reply.metadata.get(REPEATED_READS, 0)
    if note_hash != reply.metadata.get(_LAST_NOTE) or any(
        digest not in presented for _, _, digest in batch
    ):
        repeats = 0
    else:
        repeats += len(batch)
    reply.metadata.update({REPEATED_READS: repeats, _LAST_NOTE: note_hash})

    selected = []
    for block, path, digest in batch:
        if len(batch) > limit and digest in presented:
            text = f"本轮已提供此版本图片 {path}。请沿用已有逐页结论，需要复核时可单独读取该页。"
        elif len(selected) >= limit:
            text = f"本批尚未展示 {path}。请先按页记录当前图片的结论，再读取剩余页。"
        else:
            presented.add(digest)
            selected.append((block, {"path": path, "digest": digest}))
            continue
        block.output = [TextBlock(text=text)]
    return selected
