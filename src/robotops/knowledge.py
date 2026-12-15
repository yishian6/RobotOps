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


def incident_kind(incident: dict) -> str | None:
    """只从已保存的观测取类型，退出和控制台合并时优先按退出处理。"""
    for key in ("execution_exit", "console_event"):
        if key in incident:
            return key
    return (incident.get("runtime_event") or incident.get("ros_fact") or {}).get("kind")


def search_knowledge(query: str, limit: int = 3, *, fault_kind: str | None = None) -> dict:
    """按命中词数排序，优先返回包含排查方法的正文，避免只摘录标题。"""
    terms = set(query.strip()[:_MAX_QUERY].casefold().split())
    ranked = []
    for name, text in _page_texts():
        kinds = next((line.split("：", 1)[1].split() for line in text.splitlines()
                      if line.startswith("- **适用事件**：")), [])
        if fault_kind and kinds and fault_kind not in kinds:
            continue
        title = _title(text, name)
        paragraphs = [line.strip() for line in text.splitlines()
                      if line.strip() and not line.startswith(("#", "- **"))]

        def score(line):
            folded = line.casefold()
            return sum(term in folded for term in terms)

        excerpt = max(paragraphs, key=score, default=title)
        relevance = score(title + " " + excerpt)
        if terms and not relevance:
            continue
        ranked.append((relevance, {
            "applicable": not fault_kind or fault_kind in kinds,
            "page": name,
            "title": title,
            "updated": _updated(text),
            "excerpt": excerpt[:_MAX_EXCERPT],
        }))
    ranked.sort(key=lambda item: (item[1]["applicable"], item[0]), reverse=True)
    pages = [page for _, page in ranked[:limit]]
    note = (
        "知识页只是历史经验，不能作为根因证据；引用时写页面名和最后核对日期。"
        if pages else "知识库里没有匹配页面；不要据此推断原因。"
    )
    return {"kind": "knowledge", "pages": pages, "note": note}
