"""
    项目知识页：本地 Markdown 经验，只读检索。

    知识页只用于产生假设和历史参考，不能作为"已确认原因"的证据；这条边界由
    `CONFIRMABLE_OBSERVATION_TOOLS` 在报告校验处强制。
"""

from importlib.resources import files

# 单页摘录上限，避免一次把整页塞进上下文。
_MAX_EXCERPT = 600
_MAX_QUERY = 200


def _page_texts():
    """返回 (页面名, 正文) 列表；缺少知识目录时返回空列表。"""
    root = files("robotops.resources").joinpath("knowledge")
    try:
        entries = sorted(root.iterdir(), key=lambda entry: entry.name)
    except (FileNotFoundError, NotADirectoryError, OSError):
        return []
    pages = []
    for entry in entries:
        if entry.name == "INDEX.md" or not entry.name.endswith(".md"):
            continue
        try:
            text = entry.read_text(encoding="utf-8")
        except OSError:
            continue
        pages.append((entry.name.removesuffix(".md"), text))
    return pages


def has_knowledge_pages() -> bool:
    return bool(_page_texts())


def _title(text: str, fallback: str) -> str:
    for line in text.splitlines():
        if line.startswith("# "):
            return line[2:].strip()
    return fallback


def _updated(text: str) -> str | None:
    for line in text.splitlines():
        if "最后核对" in line:
            return line.strip().strip("- ").split("：")[-1].strip()
    return None


def search_knowledge(query: str, limit: int = 3) -> dict:
    """
        按关键词在知识页里检索，返回页面标题、核对日期和命中段落。

        Args:
            query: 关键词；按空白切分后，命中任意一个词即算匹配。
            limit: 最多返回多少页。

        Returns:
            dict: 命中的页面和一句说明；知识目录为空时返回空列表。
        """
    query = query.strip()[:_MAX_QUERY]
    tokens = [token.casefold() for token in query.split()] if query else []
    pages = []
    for name, text in _page_texts():
        if len(pages) >= limit:
            break
        if tokens:
            hit = next(
                (line for line in text.splitlines()
                 if any(token in line.casefold() for token in tokens)),
                None,
            )
        else:
            hit = None
        if tokens and hit is None:
            continue
        excerpt = (hit or "").strip()[:_MAX_EXCERPT]
        pages.append({
            "page": name,
            "title": _title(text, name),
            "updated": _updated(text),
            "excerpt": excerpt,
        })
    note = (
        "知识页只是历史经验，不能作为根因证据；引用时写页面名和最后核对日期。"
        if pages else "知识库里没有匹配页面；不要据此推断原因。"
    )
    return {"kind": "knowledge", "pages": pages, "note": note}
