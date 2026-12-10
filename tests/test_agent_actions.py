import json
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from robotops.agent.actions import execute_action
from robotops.config import Config
from robotops.models import ApplicationContract
from robotops.ros_facts import investigate_fact
from robotops.storage import Store


@pytest.mark.parametrize("verification, expected", [(True, "PASSED"), (False, "FAILED")])
def test_automatic_action_executes_once_and_records_verification(tmp_path, verification, expected):
    marker = tmp_path / "calls"
    store = Store(tmp_path)
    store.register(ApplicationContract.model_validate({
        "app_id": "camera", "components": ["camera"], "recovery_actions": {
            "reconnect": {
                "description": "重新连接测试设备",
                "target": "camera",
                "command": [sys.executable, "-c", "import pathlib,sys; p=pathlib.Path(sys.argv[1]); p.write_text(p.read_text()+'x' if p.exists() else 'x')", str(marker)],
                "verify": [sys.executable, "-c", f"raise SystemExit({0 if verification else 1})"],
            },
        },
    }))
    store.start_execution("camera", "exec-test")
    (tmp_path / "executions").mkdir(exist_ok=True)
    (tmp_path / "executions" / "exec-test.log").write_text("device disconnected\n")
    incident_id = store.record_console_error("exec-test", "disconnected", 20)

    def complete(messages, tools):
        if messages[-1]["role"] != "tool":
            return {"message": {"role": "assistant", "content": "", "tool_calls": [{
                "id": "log", "type": "function", "function": {"name": "search_logs", "arguments": "{}"},
            }]}}
        evidence = json.loads(messages[-1]["content"])["evidence_id"]
        report = {
            "status": "proposed", "summary": "设备连接断开",
            "hypotheses": [{"cause": "设备报告连接断开", "assessment": "supported", "evidence_ids": [evidence]}],
            "recommended_action": {"kind": "run_action", "action": "reconnect", "target": "camera",
                                   "reason": "尝试重新连接", "evidence_ids": [evidence]},
        }
        return {"message": {"role": "assistant", "content": "", "tool_calls": [{
            "id": "report", "type": "function", "function": {"name": "submit_report", "arguments": json.dumps(report)},
        }]}}

    run = investigate_fact(store, Config(data_dir=tmp_path), incident_id, complete, 6)
    assert run["state"] == "COMPLETED"
    receipt = store.incident(incident_id)
    assert receipt["action_receipt"]["state"] == expected
    assert receipt["state"] == ("RESOLVED" if verification else "NEEDS_HUMAN")
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda _: execute_action(store, run), range(2)))
    assert marker.read_text() == "x"


def test_action_is_blocked_when_new_execution_exists(tmp_path):
    marker = tmp_path / "called"
    store = Store(tmp_path)
    store.register(ApplicationContract.model_validate({
        "app_id": "camera", "components": ["camera"], "recovery_actions": {
            "restart": {"target": "camera", "description": "重启", "command": [sys.executable, "-c",
                        "import pathlib,sys; pathlib.Path(sys.argv[1]).touch()", str(marker)],
                        "verify": [sys.executable, "-c", "pass"]},
        },
    }))
    store.start_execution("camera", "old")
    incident_id = store.record_console_error("old", "error", 0)
    run_id = store.start_run(incident_id, "fixture", automatic=True)
    report = {"status": "proposed", "recommended_action": {"kind": "run_action", "action": "restart", "target": "camera"}}
    store.finish_run(run_id, report=report)
    store.start_execution("camera", "new")
    with store.connection() as db:
        db.execute(
            "INSERT INTO action_receipts VALUES (?, ?, 'restart', 'RUNNING', '', 'now')",
            (incident_id, run_id),
        )
    execute_action(store, store.run(run_id))
    assert store.incident(incident_id)["state"] == "PROPOSED"
    assert store.incident(incident_id)["action_receipt"]["state"] == "RUNNING"
    with store.connection() as db:
        db.execute("DELETE FROM action_receipts WHERE incident_id=?", (incident_id,))
    execute_action(store, store.run(run_id))
    assert not marker.exists()
    assert store.incident(incident_id)["action_receipt"]["state"] == "BLOCKED"
    assert store.incident(incident_id)["state"] == "NEEDS_HUMAN"
