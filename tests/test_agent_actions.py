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
    (tmp_path / "executions" / "exec-test.log").write_text("device disconnected\n\n")
    incident_id = store.record_console_error("exec-test", "disconnected", 20)

    # 退出前又写入了其他内容，保留两条独立事件以覆盖恢复层去重。
    exit_id = store.record_execution_exit("exec-test", "camera", 17, 21)
    assert exit_id != incident_id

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
            assert "search_logs" in {tool["function"]["name"] for tool in tools}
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


@pytest.mark.parametrize("scenario, expected", [
    ("lost", "BLOCKED"), ("replaced", "BLOCKED"), ("unknown", "BLOCKED"), ("stale", "BLOCKED"),
    ("probe_ok", "PASSED"), ("probe_bad", "PASSED"),
    ("healthy", "PASSED"), ("reconnect", "PASSED"), ("still_bad", "FAILED"),
])
def test_device_reconnect_checks_business_before_acting(tmp_path, scenario, expected):
    from pathlib import Path

    from robotops.observations import process_info

    store = Store(tmp_path)
    marker = tmp_path / "calls"
    verify = [sys.executable, "-c", "import os,sys; sys.exit(not os.path.exists(sys.argv[1]))", str(marker)]
    probe = scenario.startswith("probe_")
    status = {"probe_ok": 0, "healthy": 0, "unknown": 2, "still_bad": 1}.get(scenario)
    if status is not None:
        verify = [sys.executable, "-c", f"raise SystemExit({status})"]
    store.register(ApplicationContract(
        app_id="camera", components=["camera"], devices={"video": "/dev/null"},
        recovery_actions={"reconnect": RecoveryAction(
            description="测试重连", target="camera", verify=verify, allow_health_check=probe,
            command=[sys.executable, "-c", "import sys; open(sys.argv[1], 'a').write('x')", str(marker)],
        )},
    ))
    store.start_execution("camera", "sensor")
    store.bind_execution_process("sensor", {
        "pid": os.getpid(), "start_ticks": process_info(os.getpid())["start_ticks"],
        "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
    })
    (tmp_path / "executions").mkdir(exist_ok=True)
    (tmp_path / "executions/sensor.log").touch()
    node = os.stat("/dev/null")
    incident = store.record_runtime_event("sensor", 0, {
        "kind": "device_lost" if scenario == "lost" else "device_returned",
        "device": "video", "path": "/dev/null", "symptom": "测试设备变化",
        "inode": node.st_ino + (scenario == "replaced"), "rdev": node.st_rdev,
    })

    if scenario == "stale":
        store.record_runtime_event("sensor", 0, {
            "kind": "device_lost", "device": "video", "path": "/dev/null", "symptom": "设备再次断连",
        })

    def complete(messages, tools):
        if messages[-1]["role"] != "tool":
            assert "search_logs" not in {tool["function"]["name"] for tool in tools}
            calls = [("inspect_devices", {}), ("inspect_execution", {"sample_seconds": 0.1})]
            if probe:
                calls.append(("check_health", {"action": "reconnect"}))
        else:
            results = [json.loads(m["content"]) for m in messages if m["role"] == "tool"]
            devices, execution = results[:2]
            if probe:
                assert [t["function"]["name"] for t in tools] == ["submit_report"]
            assert devices["data"]["devices"]["video"]["character_device"]
            assert execution["data"]["process"]["alive"]
            calls = [("submit_report", {
                "status": "proposed", "summary": "复核重连",
                "hypotheses": [{"cause": "应用进程存活", "assessment": "supported",
                                "evidence_ids": [execution["evidence_id"]]}],
                "recommended_action": {"kind": "run_action", "target": "camera", "action": "reconnect",
                                       "reason": "检查并恢复输出", "evidence_ids": [execution["evidence_id"]]},
            })]
            if probe:
                action = calls[0][1]["recommended_action"]
                action["evidence_ids"].append(results[2]["evidence_id"])
                if scenario == "probe_ok":
                    action.update(kind="none")
                    del action["target"], action["action"]
        return {"message": {"role": "assistant", "tool_calls": [
            {"id": name, "type": "function", "function": {"name": name, "arguments": json.dumps(args)}}
            for name, args in calls
        ]}}

    run = investigate_fact(store, Config(data_dir=tmp_path), incident, complete, 4)
    assert run["state"] == "COMPLETED", run.get("error")
    execute_action(store, run)
    detail = store.incident(incident)
    assert detail["action_receipt"]["state"] == expected
    assert detail["state"] == ("RESOLVED" if expected == "PASSED" else "NEEDS_HUMAN")
    assert (marker.read_text() if marker.exists() else "") == ("x" if scenario in {"reconnect", "still_bad", "probe_bad"} else "")


@pytest.mark.parametrize("scenario, expected", [
    ("healthy", "PASSED"), ("degraded", "BLOCKED"), ("recover", "PASSED"),
    ("resumed", "PASSED"), ("unknown", None),
])
def test_agent_checks_business_health_before_recovery(tmp_path, scenario, expected):
    store = Store(tmp_path)
    output = tmp_path / "output"
    called = tmp_path / "called"
    if scenario in {"healthy", "degraded"}:
        output.touch()
    verify = [sys.executable, "-c", "import os,sys; sys.exit(not os.path.exists(sys.argv[1]))", str(output)]
    if scenario == "unknown":
        verify = [sys.executable, "-c", "raise SystemExit(2)"]
    store.register(ApplicationContract(
        app_id="camera", components=["camera"],
        recovery_actions={"resume": RecoveryAction(
            description="恢复业务输出", target="camera", allow_health_check=True,
            command=["/usr/bin/touch", str(output), str(called)], verify=verify,
        )},
    ))
    store.start_execution("camera", "health")
    incident = store.record_console_error("health", "ERROR", 0)

    def model(messages, tools):
        assert str(tmp_path) not in messages[1]["content"]
        if messages[-1]["role"] != "tool":
            assert "check_health" in {tool["function"]["name"] for tool in tools}
            tool, args = "check_health", {"action": "resume"}
        else:
            result = json.loads(messages[-1]["content"])
            ids = [result["evidence_id"]]
            tool = "submit_report"
            if scenario == "unknown":
                assert result["status"] == "unavailable"
                args = {"status": "needs_human", "summary": "无法复核",
                        "recommended_action": {"kind": "collect_more_evidence", "reason": "检查探针"}}
            else:
                healthy = scenario in {"healthy", "degraded"}
                assert result["data"]["health"] == ("healthy" if healthy else "unhealthy")
                if scenario == "resumed":
                    output.touch()
                if scenario == "degraded":
                    output.unlink()
                args = {"status": "proposed", "summary": "核对业务",
                        "hypotheses": [{"cause": result["data"]["health"], "assessment": "supported",
                                        "evidence_ids": ids}],
                        "recommended_action": {"kind": "none" if healthy else "run_action", "action": "resume",
                                               "target": "camera", "reason": "按探针结果处置", "evidence_ids": ids}}
                if scenario == "degraded":
                    del args["recommended_action"]["action"]
        return {"message": {"role": "assistant", "tool_calls": [{
            "id": tool, "type": "function", "function": {"name": tool, "arguments": json.dumps(args)},
        }]}}

    run = investigate_fact(store, Config(data_dir=tmp_path), incident, model, 4)
    assert run["state"] == "COMPLETED", run["error"]
    detail = store.incident(incident)
    assert detail.get("action_receipt", {}).get("state") == expected
    assert detail["state"] == ("RESOLVED" if expected == "PASSED" else "NEEDS_HUMAN")
    assert called.exists() == (scenario == "recover")


def test_health_probe_requires_explicit_permission_and_rejects_custom_commands(tmp_path):
    store = Store(tmp_path)
    marker = tmp_path / "called"
    store.register(ApplicationContract(
        app_id="camera", components=["camera"],
        recovery_actions={"resume": RecoveryAction(
            description="test", target="camera", command=["/usr/bin/true"],
            verify=["/usr/bin/touch", str(marker)],
        )},
    ))
    store.start_execution("camera", "health")
    incident = store.record_console_error("health", "ERROR", 0)
    gateway = ToolGateway(store, None, store.start_run(incident, "fixture"))
    assert gateway.execute("check_health", {"action": "resume"})["status"] == "unavailable"
    assert gateway.execute("check_health", {"action": "resume", "command": ["other"]})["status"] == "error"
    assert not marker.exists()


def test_health_decision_rejects_stale_probe_and_wrong_target(tmp_path):
    from robotops.agent.client import ModelError
    from robotops.agent.workflow import _validate_report

    store = Store(tmp_path)
    store.start_execution("camera", "sensor")
    incident = store.record_console_error("sensor", "error", 0)
    run = store.start_run(incident, "fixture")
    old = store.save_evidence(run, "check_health", {
        "status": "ok", "data": {"action": "resume", "component": "camera", "health": "unhealthy"},
    })
    report = json.dumps({
        "status": "proposed", "summary": "异常",
        "hypotheses": [{"cause": "异常", "assessment": "supported", "evidence_ids": [old]}],
        "recommended_action": {"kind": "run_action", "action": "resume", "target": "camera",
                               "reason": "恢复", "evidence_ids": [old]},
    })
    for latest in ({}, {"resume": ("new", "healthy")}, {"resume": ("new", "unavailable")},
                   {"another": (old, "unhealthy")}):
        with pytest.raises(ModelError, match="最新"):
            _validate_report(report, store=store, run_id=run, components=["camera"],
                             visible_evidence=None, required_evidence_id=None, health_actions={"resume"},
                             recovery_actions={"resume": "camera"}, health_checks=latest)


def test_reconnect_requires_complete_live_observations():
    from robotops.agent.workflow import _reconnect_ready

    batch = {
        "inspect_devices": {"devices": {"video": {"exists": True}}},
        "inspect_execution": {"process": {"alive": True}},
        "check_health": {"health": "healthy"},
    }
    assert _reconnect_ready("video", batch)
    assert not _reconnect_ready("another", batch)
    for key in batch:
        assert not _reconnect_ready("video", {**batch, key: {}})
    assert not _reconnect_ready("video", {**batch, "check_health": {"health": "unavailable"}})


def test_only_complete_visible_observations_are_reused():
    from robotops.agent.graph import _visible_observations

    messages = [{"role": "assistant", "tool_calls": [
        {"id": "probe", "function": {"name": "check_health"}},
    ]}]
    result = {"evidence_id": "ev-health", "status": "ok", "data": {"health": "healthy"}}
    messages.append({"role": "tool", "tool_call_id": "probe", "content": json.dumps(result)})
    assert _visible_observations(messages) == {"ev-health"}
    messages[-1]["content"] = json.dumps({**result, "view": "window_reference"})
    assert not _visible_observations(messages)
