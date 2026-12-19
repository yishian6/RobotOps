"""只读关联视图。时间接近且存在依赖路径仅表示值得排查。"""

from collections import defaultdict, deque


def _parents(graph, start):
    """按名称稳定选择一条最短路径，菱形依赖下每个节点仅入队一次。"""
    parents = {start: None}
    queue = deque([start])
    while queue:
        current = queue.popleft()
        for neighbor in sorted(graph.get(current, ())):
            if neighbor not in parents:
                parents[neighbor] = current
                queue.append(neighbor)
    return parents


def correlate(anchor, neighbors, dependencies: dict, window_seconds: int) -> dict:
    target = anchor["component"]
    result = {
        "incident_id": anchor["incident_id"], "component": target,
        "observed_at_ms": anchor["observed_at_ms"], "window_seconds": window_seconds,
        "upstream_candidates": [], "relations": [],
    }
    if not target:
        return result

    downstream = defaultdict(list)
    for child, sources in dependencies.items():
        for source in sources:
            downstream[source].append(child)
    upstream = _parents(dependencies, target)
    consumers = _parents(downstream, target)
    candidates = set()
    for row in neighbors:
        node = row["component"]
        if node == target or (node not in upstream and node not in consumers):
            continue
        is_upstream = node in upstream
        parents = upstream if is_upstream else consumers
        path = [node]
        while path[-1] != target:
            path.append(parents[path[-1]])
        if is_upstream:
            candidates.add(node)
        else:
            path.reverse()
        result["relations"].append({
            **dict(row), "direction": "upstream" if is_upstream else "downstream",
            "path": path, "delta_ms": row["observed_at_ms"] - anchor["observed_at_ms"],
        })
    result["upstream_candidates"] = sorted(candidates)
    return result
