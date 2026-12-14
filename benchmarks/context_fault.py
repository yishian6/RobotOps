"""Offline fixed-trajectory comparison; no model calls or diagnosis-quality measurement."""

import json
from copy import deepcopy

from robotops_benchmarks.context import exchange, protocol_valid

import robotops.agent.context as context
from robotops.agent.memory import WorkingMemory
from robotops.config import ContextWindow


def run():
    history = [{"role": "system", "content": "调查进程故障"},
               {"role": "user", "content": "camera 退出，判断是否可以恢复"}]
    before_id, after_id = ("ev-" + c * 32 for c in "ab")
    exchange(history, 1, "inspect_execution", {
        "status": "ok", "evidence_id": "ev-" + "c" * 32,
        "observed_at": "2026-12-10T00:00:01Z",
        "data": {"exit_event": {"process_name": "camera", "exit_code": 17}},
    })
    for number, eid, exists in ((2, before_id, False), (3, after_id, True)):
        devices = {f"device{i}": {"path": f"/dev/video{i}", "exists": exists}
                   for i in range(20)}
        exchange(history, number, "inspect_devices", {
            "status": "ok", "evidence_id": eid,
            "observed_at": f"2026-12-10T00:00:0{number}Z",
            "data": {"source": "device_nodes", "devices": devices},
        })
    exchange(history, 4, "search_logs", {
        "status": "ok", "evidence_id": "ev-" + "d" * 32,
        "data": {"rows": [{"message": "device open failed", "at": str(i)} for i in range(400)]},
    })
    exchange(history, 5, "inspect_execution", {
        "status": "ok", "evidence_id": "ev-" + "e" * 32,
        "data": {"process": {"pid": 43, "alive": True}, "detail": "verbose " * 3000},
    })
    memory = {"version": 0, "protected_ids": [], "memory": WorkingMemory().model_dump()}
    window = ContextWindow(1500, 50000, 100)
    original = context.window_diagnostic_fields

    def render(keep_devices):
        def projection(tool, data):
            return original(tool, data) if keep_devices or tool != "inspect_devices" else {}
        context.window_diagnostic_fields = projection
        try:
            outgoing, manifest = context.assemble(deepcopy(history), memory, "full")
            return context.fit_context_window(history, outgoing, [], memory, manifest, window)
        finally:
            context.window_diagnostic_fields = original

    results = []
    for label, keep_devices in (("prior_projection", False), ("device_projection", True)):
        messages, audit = render(keep_devices)
        archive = json.loads(messages[2]["content"])["archive"]
        entries = {entry.get("evidence_id"): entry for entry in archive}
        visible = []
        for eid, expected in ((before_id, False), (after_id, True)):
            entry = entries[eid]
            observed = entry.get("data", {}).get("devices", {}).get("device0", {})
            visible.append(observed.get("path") == "/dev/video0" and observed.get("exists") is expected)
        serialized = "\n".join(item.get("content", "") or "" for item in messages)
        results.append({"strategy": label, "request_bytes": len(context.canonical(messages).encode()),
                        "stages": audit["stages"], "fits": audit["fits"],
                        "protocol_valid": protocol_valid(messages),
                        "before_and_after_device_visible": visible,
                        "exit_code_visible": '"exit_code": 17' in serialized,
                        "running_visible": '"alive": true' in serialized})
    return {"measurement": "offline_fixed_trajectory_utf8_bytes", "model_calls": 0,
            "full_history_bytes": len(context.canonical(history).encode()), "results": results}


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2))
