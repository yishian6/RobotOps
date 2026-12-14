"""Fixed trajectory cache experiment; live mode sends synthetic data only to DeepSeek."""

import json
import os
import time
from copy import deepcopy

from robotops_benchmarks.context import exchange, memory, protocol_valid

from robotops.agent.client import DeepSeekClient
from robotops.agent.context import assemble, canonical
from robotops.config import Config
from robotops.tools import tool_definitions


def trajectory(label):
    history = [{"role": "system", "content": f"测试组 {label}。根据证据回答，简述现象。"},
               {"role": "user", "content": "模拟摄像头启动失败，请判断已知情况。"}]
    snapshots = []
    for index in range(1, 7):
        rows = [{"at": f"2026-12-14T00:{index:02d}:{n % 60:02d}Z",
                 "message": "camera device open failed", "instance_id": "sim-camera"}
                for n in range(100)]
        exchange(history, index, "search_logs", {
            "status": "ok", "evidence_id": f"ev-{index:032x}",
            "data": {"rows": rows, "exit_code": 17, "device": "/dev/sim-camera"},
        })
        snapshots.append(deepcopy(history))
    return snapshots


def views(label, chunked):
    histories = trajectory(label)
    result = []
    base, _ = assemble(histories[2], memory(), "evidence")
    for i in range(2, 6):
        current, _ = assemble(histories[i], memory(), "evidence")
        # Freeze the previous view until the chunk boundary; the original history remains untouched.
        if chunked and i % 3 != 2:
            current = base + histories[i][len(histories[i - 1]):]
        else:
            base = current
        if chunked:
            base = current
        result.append(current)
    return result


def run(live=False):
    tools = tool_definitions()
    client = DeepSeekClient(Config.load()) if live else None
    results = []
    for label, chunked in (("current", False), ("chunked", True)):
        previous = None
        for index, messages in enumerate(views(label, chunked), 1):
            prefix = 0
            if previous is not None:
                for left, right in zip(previous, messages):
                    if canonical(left) != canonical(right):
                        break
                    prefix += 1
            row = {"strategy": label, "round": index,
                   "request_bytes": len(canonical({"messages": messages, "tools": tools}).encode()),
                   "unchanged_prefix_messages": prefix, "protocol_valid": protocol_valid(messages),
                   "exit_code_visible": '"exit_code": 17' in '\n'.join(m.get('content') or '' for m in messages),
                   "device_visible": '/dev/sim-camera' in '\n'.join(m.get('content') or '' for m in messages)}
            if client:
                start = time.monotonic()
                reply = client.complete(messages, tools)
                row.update(usage=reply.get("usage"), elapsed_seconds=round(time.monotonic() - start, 2))
            results.append(row)
            previous = messages
    return results


if __name__ == "__main__":
    print(json.dumps(run(os.getenv("ROBOTOPS_CACHE_LIVE") == "1"), ensure_ascii=False, indent=2))
