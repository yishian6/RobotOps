import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest
from pydantic import ValidationError

from robotops.agent.actions import execute_action
from robotops.config import Config
from robotops.models import ApplicationContract, RecoveryAction
from robotops.ros_facts import investigate_fact
from robotops.storage import Store
from robotops.tools import ToolGateway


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

    exit_id = store.record_execution_exit("exec-test", "camera", 17, 20)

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
    investigate_fact(store, Config(data_dir=tmp_path), exit_id, complete, 6)
    assert marker.read_text() == "x"
    related = store.incident(exit_id)
    assert related["state"] == receipt["state"]
    assert "复核" in related["action_receipt"]["detail"]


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


@pytest.mark.parametrize("scenario", ["inflight", "new_fault", "superseded"])
def test_related_incident_rechecks_execution_before_restart(tmp_path, monkeypatch, scenario):
    store = Store(tmp_path)
    store.register(ApplicationContract.model_validate({
        "app_id": "camera", "components": ["camera"], "recovery_actions": {
            "restart": {"target": "camera", "description": "重启",
                        "command": ["/restart"], "verify": ["/verify"]},
        },
    }))
    store.start_execution("camera", "exec")
    console = store.record_console_error("exec", "error", 0)

    def proposed(incident):
        run_id = store.start_run(incident, "fixture", automatic=True)
        store.finish_run(run_id, report={"status": "proposed", "recommended_action": {
            "kind": "run_action", "action": "restart", "target": "camera",
        }})
        return store.run(run_id)

    commands = []

    def command(argv, timeout):
        commands.append(argv[0])
        if scenario == "inflight" and argv == ["/restart"]:
            execute_action(store, second)
        if len(commands) == 3:  # 新事件的业务复核失败
            if scenario == "superseded":
                store.start_execution("camera", "new")
            return 1
        return 0

    monkeypatch.setattr("robotops.agent.actions._command", command)
    first = proposed(console)
    if scenario != "inflight":
        execute_action(store, first)
    exited = store.record_execution_exit("exec", "camera", 17, 0)
    second = proposed(exited)
    execute_action(store, first if scenario == "inflight" else second)
    assert store.incident(console)["state"] == "RESOLVED"
    receipt = store.incident(exited)["action_receipt"]
    assert receipt["state"] == ("PASSED" if scenario == "new_fault" else "BLOCKED")
    assert commands == {
        "inflight": ["/restart", "/verify"],
        "new_fault": ["/restart", "/verify", "/verify", "/restart", "/verify"],
        "superseded": ["/restart", "/verify", "/verify"],
    }[scenario]


@pytest.mark.parametrize("scenario", ["ready", "missing_device", "invalid_config", "running", "unavailable", "timeout"])
def test_precheck_guards_even_a_valid_restart_proposal(tmp_path, scenario):
    marker = tmp_path / "restarted"
    config = tmp_path / "camera.json"
    config.write_text("{" if scenario == "invalid_config" else '{"fps": 30}')
    check = [sys.executable, "-c", "import json,sys; json.load(open(sys.argv[1]))", str(config)]
    if scenario == "missing_device":
        check = ["/usr/bin/test", "-c", "/dev/robotops-nonexistent-test"]
    elif scenario == "running":
        check = ["/usr/bin/test", "!", "-e", f"/proc/{os.getpid()}"]
    elif scenario == "timeout":
        check = [sys.executable, "-c", "import time; time.sleep(10)"]
    elif scenario == "unavailable":
        check = [str(tmp_path / "uninstalled")]
    store = Store(tmp_path)
    store.register(ApplicationContract.model_validate({
        "app_id": "camera", "components": ["camera"], "recovery_actions": {
            "restart": {"target": "camera", "description": "重启", "precheck": check, "timeout_seconds": 1,
                        "command": ["/usr/bin/touch", str(marker)], "verify": ["/usr/bin/test", "-f", str(marker)]},
        },
    }))
    store.start_execution("camera", "exec")
    (tmp_path / "executions").mkdir(exist_ok=True)
    log = tmp_path / "executions" / "exec.log"
    log.write_text("ERROR camera initialization failed\n")
    incident = store.record_console_error("exec", "ERROR", log.stat().st_size)

    def propose_restart(messages, tools):
        if messages[-1]["role"] != "tool":
            assert "precheck" not in messages[1]["content"]
            name, args = "search_logs", {}
        else:
            evidence = json.loads(messages[-1]["content"])["evidence_id"]
            name = "submit_report"
            args = {"status": "proposed", "summary": "相机初始化报错",
                    "hypotheses": [{"cause": "初始化异常", "assessment": "supported",
                                    "evidence_ids": [evidence]}],
                    "recommended_action": {"kind": "run_action", "action": "restart", "target": "camera",
                                           "reason": "尝试重启", "evidence_ids": [evidence]}}
        return {"message": {"role": "assistant", "tool_calls": [{
            "id": name, "type": "function", "function": {"name": name, "arguments": json.dumps(args)},
        }]}}

    run = investigate_fact(store, Config(data_dir=tmp_path), incident, propose_restart, 4)
    assert run["report"]["recommended_action"]["action"] == "restart"
    visible = ToolGateway(store, None, run["id"]).execute("get_application_contract", {})
    assert visible["data"]["recovery_actions"]["restart"] == {"target": "camera", "description": "重启"}
    result = store.incident(incident)
    ready = scenario == "ready"
    assert marker.exists() == ready
    assert result["state"] == ("RESOLVED" if ready else "NEEDS_HUMAN")
    assert result["action_receipt"]["state"] == ("PASSED" if ready else "BLOCKED")
    if not ready:
        assert "预检" in result["action_receipt"]["detail"]


@pytest.mark.parametrize("argv", [[], ["relative"], ["/bin/test", "bad\0path"]])
def test_invalid_precheck_rejected_at_registration(argv):
    with pytest.raises(ValidationError):
        RecoveryAction(target="camera", description="重启", precheck=argv,
                       command=["/restart"], verify=["/verify"])


def test_worker_reconciles_uncertain_action_without_replaying(tmp_path):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    store.start_execution("camera", "exec")
    incident = store.record_execution_exit("exec", "camera", 17, 0)
    run_id = store.start_run(incident, "fixture", automatic=True)
    store.finish_run(run_id, report={"status": "proposed", "recommended_action": {"kind": "run_action"}})
    with store.connection() as db:
        db.execute("INSERT INTO action_receipts VALUES (?, ?, 'restart','RUNNING','','then')", (incident, run_id))
    store.interrupt_automatic_runs("other")
    assert store.incident(incident)["action_receipt"]["state"] == "RUNNING"
    store.interrupt_automatic_runs("camera")
    result = store.incident(incident)
    assert result["action_receipt"]["state"] == "INTERRUPTED"
    assert result["state"] == "NEEDS_HUMAN" and not store.queued_automatic_incidents("camera")
    assert store.run(run_id)["state"] == "COMPLETED"
    store.interrupt_automatic_runs("camera")
    assert store.incident(incident) == result


def test_supported_diagnosis_can_require_manual_review(tmp_path):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    store.start_execution("camera", "exec")
    incident = store.record_execution_exit("exec", "camera", 17, 0)
    run_id = store.start_run(incident, "fixture", automatic=True)
    store.finish_run(run_id, report={"status": "proposed", "recommended_action": {"kind": "manual_review"}})
    assert store.incident(incident)["state"] == "NEEDS_HUMAN"
    assert store.run(run_id)["report"]["status"] == "proposed"


def test_empty_log_cannot_trigger_action_and_model_can_correct(tmp_path):
    store = Store(tmp_path)
    marker = tmp_path / "executed"
    store.register(ApplicationContract.model_validate({
        "app_id": "camera", "components": ["camera"], "recovery_actions": {
            "restart": {"target": "camera", "description": "重启",
                        "command": ["/usr/bin/touch", str(marker)], "verify": ["/usr/bin/true"]},
        },
    }))
    store.start_execution("camera", "exec")
    (tmp_path / "executions").mkdir(exist_ok=True)
    (tmp_path / "executions" / "exec.log").write_text("ERROR\n")
    incident = store.record_console_error("exec", "ERROR", 6)

    def model(messages, tools):
        if messages[-1]["role"] != "tool":
            tool, args = "search_logs", {"keyword": "not-present"}
        else:
            tool = "submit_report"
            result = json.loads(messages[-1]["content"])
            if result["status"] == "ok":
                assert result["data"]["lines"] == []
                ids = [result["evidence_id"]]
                args = {"status": "proposed", "summary": "推测启动失败",
                        "hypotheses": [{"cause": "启动失败", "assessment": "supported", "evidence_ids": ids}],
                        "recommended_action": {"kind": "run_action", "action": "restart", "target": "camera",
                                               "reason": "测试", "evidence_ids": ids}}
            else:
                assert "live probe" in result["error"]
                args = {"status": "needs_human", "summary": "缺少有效观测",
                        "recommended_action": {"kind": "manual_review", "reason": "核对设备"}}
        return {"message": {"role": "assistant", "tool_calls": [{
            "id": str(len(messages)), "type": "function", "function": {"name": tool, "arguments": json.dumps(args)},
        }]}}

    run = investigate_fact(store, Config(data_dir=tmp_path), incident, model, 5)
    assert run["report"]["summary"] == "缺少有效观测"
    assert not marker.exists() and "action_receipt" not in store.incident(incident)
