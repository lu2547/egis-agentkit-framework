"""Filter non-UTF-8 filesystem names at the Glob helper boundary."""

import json
import re
import sys

from agentscope.message import TextBlock, ToolResultState
from agentscope.tool import Glob, ToolChunk
from agentscope.tool._builtin._glob import DEFAULT_HEAD_LIMIT

_SURROGATE = re.compile(r"[\ud800-\udfff]")


def _result(text: str, *, error: bool = False) -> ToolChunk:
    return ToolChunk(
        content=[TextBlock(text=text)],
        state=ToolResultState.ERROR if error else ToolResultState.RUNNING,
        is_last=True,
    )


class WorkspaceGlob(Glob):
    async def call(
        self,
        pattern: str,
        path: str | None = None,
        head_limit: int | None = None,
        offset: int = 0,
    ):
        limit = DEFAULT_HEAD_LIMIT if head_limit is None else head_limit
        if limit < 0:
            return _result("Error: head_limit must be non-negative.", error=True)
        if offset < 0:
            return _result("Error: offset must be non-negative.", error=True)

        base_dir = path or "."
        if base_dir == ".":
            base_dir = await self._backend.getcwd()
        elif not self._backend.isabs(base_dir):
            base_dir = self._backend.join_path(await self._backend.getcwd(), base_dir)
        if not await self._backend.is_dir(base_dir):
            return _result(f"Directory not found: {base_dir}", error=True)

        result = await self._backend.exec_shell(
            [
                sys.executable if self._is_local else "python3",
                self._glob_helper_path,
                f"--pattern={pattern}",
                f"--base-dir={base_dir}",
            ],
            timeout=30.0,
        )
        if not result.ok():
            detail = result.stderr.decode("utf-8", errors="replace").strip()
            return _result(
                f"Glob helper failed: {detail}"
                if detail
                else "Glob helper failed with no error output.",
                error=True,
            )
        try:
            paths = json.loads(result.stdout.decode("utf-8"))
        except ValueError:
            paths = None
        if not isinstance(paths, list) or not all(
            isinstance(item, str) for item in paths
        ):
            return _result(
                "Glob helper returned invalid output: expected a JSON array of file paths.",
                error=True,
            )

        # A helper can return POSIX surrogateescape names as valid ASCII JSON.
        # Only paths that can round-trip through the tool protocol are addressable.
        valid = [item for item in paths if not _SURROGATE.search(item)]
        page = valid[offset : offset + limit] if limit else valid[offset:]
        output = "\n".join(page)
        if not paths:
            output = f"No files found matching pattern: {pattern}"
        if limit and len(valid) > offset + limit:
            position = f", offset: {offset}" if offset else ""
            output += (
                f"\n\n[Showing results with pagination = limit: {limit}{position}]"
            )
        skipped = len(paths) - len(valid)
        if skipped:
            notice = f"[已跳过 {skipped} 个无法用 UTF-8 表示的路径。]"
            output = f"{output}\n\n{notice}" if output else notice
        return _result(output)
