"""读取可编辑的个人设置模板，从当前及历史模板中识别用户填写的正文。"""

import re
from contextlib import suppress
from difflib import SequenceMatcher
from functools import cache
from importlib.resources import files

_FRONTMATTER = re.compile(
    r"\A---[ \t]*\n(.*?)^---[ \t]*(?:\n|\Z)", re.MULTILINE | re.DOTALL
)


def read_template(name: str) -> str:
    return files("egis_agentkit.core.agent").joinpath("templates", name).read_text(
        encoding="utf-8"
    )


def _body(document: str) -> str:
    text = document.replace("\r\n", "\n").lstrip("\ufeff").strip("\n")
    metadata = _FRONTMATTER.match(text)
    if metadata and (
        not metadata[1].strip() or re.search(r"^[\w.-]+:", metadata[1], re.MULTILINE)
    ):
        text = text[metadata.end() :]
    return text.strip("\n")


@cache
def _bundled_templates(filename: str) -> tuple[str, ...]:
    # 已发布的两套旧模板可能仍保存在用户目录。只用于识别原样保留的行。
    return tuple(
        _body(read_template(prefix + filename))
        for prefix in ("", "legacy/1.0.0/", "legacy/1.0.5/")
    )


def _matching_template(templates: tuple[str, ...], lines: list[str]) -> list[str]:
    present = set(lines)
    first_line = next((line for line in lines if line), "")
    best = []
    best_score = (0, 0.0)
    for template in templates:
        scaffold = [line.strip() for line in template.splitlines()]
        known = set(scaffold) - {"", "---"}
        if not known:
            continue
        matches = len(known & present)
        if len(known) == 1:
            # 单行编辑框可直接在标题下填写，正文中偶然提及标题仍是用户内容。
            if first_line not in known:
                continue
        elif matches < 2 or matches * 2 < len(known):
            # 多行模板至少要识别两行，且覆盖一半不同的非空内容行。
            continue
        score = (matches, matches / len(known))
        if score > best_score:
            best, best_score = scaffold, score
    return best


def preference_body(document: str, filename: str, configured_name: str) -> str:
    """为本轮提示提取正文，保留用户文档原文供下次编辑。"""
    body = _body(document)
    if not body.strip():
        return ""
    templates = _bundled_templates(filename)
    if configured_name != filename:
        # 部署已移除的编辑模板不应阻断现有的用户设置。
        with suppress(FileNotFoundError):
            templates = (_body(read_template(configured_name)), *templates)
    lines = body.splitlines()
    normalized = [line.strip() for line in lines]
    scaffold = _matching_template(templates, normalized)
    if scaffold:
        # 只删除与模板顺序相同的片段。用户新增段落可以包含相同的标题或分隔符。
        changes = SequenceMatcher(None, scaffold, normalized).get_opcodes()
        body = "\n".join(
            line
            for kind, _, _, start, end in changes
            if kind != "equal"
            for line in lines[start:end]
        ).strip("\n")
    if body.lstrip().startswith("<!--") and body.rstrip().endswith("-->"):
        if not re.sub(r"<!--.*?-->", "", body, flags=re.DOTALL).strip():
            return ""
    return body
