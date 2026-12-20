"""只读关联视图。时间接近且存在依赖路径仅表示值得排查。"""

from collections import defaultdict, deque
from heapq import nsmallest
from math import isfinite


def _hz(value):
    return value if type(value) in (int, float) and 0 <= value and isfinite(value) else None


def flow_analysis(contract: dict, metrics: dict, focus: str | None) -> dict:
    """单次采样中的断点候选。区分上游发布、组件实际接收和组件输出。"""
    dependencies = contract.get("dependencies", {})
    rates = metrics.get("rates")
    if not dependencies or not isinstance(rates, dict):
        return {}
    inputs, outputs = {}, {}
    sources = {source for parents in dependencies.values() for source in parents}
    scope = _parents(dependencies, focus) if focus else contract["components"]
    for name in sorted(scope):
        sample = rates.get(name)
        if not isinstance(sample, dict):
            continue
        inputs[name] = _hz(sample.get("input_hz", sample.get("received_hz")))
        # Pipeline 对所有组件都填充未使用的零计数，源看发送，处理器看完成。
        key = "processed_hz" if dependencies.get(name) else "sent_hz"
        outputs[name] = _hz(sample.get("output_hz", sample.get(key)))
    candidates, affected = [], []
    for name, rate in outputs.items():
        parents = dependencies.get(name, [])
        if rate != 0:
            continue
        if not parents and name in sources:
            candidates.append({"component": name, "reason": "source_output_zero"})
        elif parents and inputs[name] and inputs[name] >= contract.get("health", {}).get("min_input_hz", 0):
            candidates.append({"component": name, "reason": "input_present_output_zero"})
        elif inputs[name] == 0 and parents:
            silent = [p for p in parents if outputs.get(p) == 0]
            if silent:
                affected.append({"component": name, "silent_upstream": silent})
            elif all(outputs.get(p) for p in parents):
                candidates.append({"component": name, "reason": "delivery_or_receive_gap",
                                   "upstream": parents})
    if not candidates and not affected:
        return {}
    return {"candidates": candidates, "possibly_affected": affected,
            "note": "单窗候选，仅供排查。上游有输出不证明下游收到，未知不等于零。"}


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


def correlate(anchor, neighbors, dependencies: dict, window_seconds: int, *, limit=None) -> dict:
    target = anchor["component"]
    result = {
        "incident_id": anchor["incident_id"], "component": target,
        "observed_at_ms": anchor["observed_at_ms"], "window_seconds": window_seconds,
        "upstream_candidates": [], "relations": [],
    }
    if not target:
        return {**result, "reason": "unmapped_incident"}

    downstream = defaultdict(list)
    for child, sources in dependencies.items():
        for source in sources:
            downstream[source].append(child)
    upstream = _parents(dependencies, target)
    consumers = _parents(downstream, target)
    reachable = (upstream.keys() | consumers.keys()) - {target}
    related = (r for r in neighbors if r["component"] in reachable)
    if limit is not None:
        # 只为最近的少量候选还原路径。API 和执行器不截断。
        related = nsmallest(limit, related, key=lambda r: abs(r["observed_at_ms"] - anchor["observed_at_ms"]))
    candidates = set()
    for row in related:
        node = row["component"]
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
