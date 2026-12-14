"""Offline completed-step comparison on a fixed, log-free investigation."""

import json
from copy import deepcopy

from robotops_benchmarks.context import exchange, memory, protocol_valid

from robotops.agent.context import assemble, canonical
from robotops.tools import tool_definitions


def run():
    history = [{"role": "system", "content": "调查机器人应用故障"},
               {"role": "user", "content": "摄像头退出，检查设备和依赖"}]
    steps = [
        ("inspect_execution", "进程 camera 以退出码 17 退出", {"process_name": "camera", "exit_code": 17}),
        ("inspect_devices", "恢复前 /dev/video0 不存在", {"path": "/dev/video0", "exists": False}),
        ("get_recent_config_changes", "启动配置 camera.yaml 未变更", {"file": "camera.yaml", "changed": False}),
        ("inspect_devices", "恢复后 /dev/video0 存在", {"path": "/dev/video0", "exists": True}),
    ]
    summaries = []
    for i, (tool, summary, data) in enumerate(steps, 1):
        eid = f"ev-{i:032x}"
        data = {**data, "details": "diagnostic metadata " * 200}
        exchange(history, i, tool, {"status": "ok", "evidence_id": eid,
                                   "observed_at": f"2026-12-14T00:00:0{i}Z", "data": data})
        summaries.append({"summary": summary, "evidence_ids": [eid]})
    exchange(history, 5, "inspect_execution", {
        "status": "ok", "evidence_id": "ev-" + "5" * 32,
        "data": {"process": {"pid": 99, "alive": True}},
    })
    tools = tool_definitions()
    result = []
    for label in ("baseline", "completed_steps"):
        state = memory()
        if label == "completed_steps":
            state["version"] = 1
            state["memory"]["completed_steps"] = summaries
        messages, manifest = assemble(deepcopy(history), state, "evidence")
        text = "\n".join(item.get("content") or "" for item in messages)
        result.append({"strategy": label, "request_bytes": len(canonical({"messages": messages, "tools": tools}).encode()),
                       "selected_view": manifest["selected_view"], "protocol_valid": protocol_valid(messages),
                       "evidence_ids_visible": all(item["evidence_ids"][0] in text for item in summaries),
                       "observed_times_visible": all(f"2026-12-14T00:00:0{i}Z" in text for i in range(1, 5)),
                       "latest_process_visible": '"alive": true' in text,
                       "summaries_visible": all(item["summary"] in text for item in summaries)
                       if label == "completed_steps" else None})
    return {"model_calls": 0, "measurement": "offline_fixed_trajectory_utf8_bytes", "results": result}


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2))
