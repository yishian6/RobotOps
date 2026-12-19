import json
import time

import pytest

from robotops.agent.actions import execute_action
from robotops.agent.workflow import investigate
from robotops.correlation import flow_analysis
from robotops.models import ApplicationContract, IncidentCreate
from robotops.probes import RosProbeObserver
from robotops.storage import Store


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path)
    store.register(ApplicationContract(
        app_id="robot", components=["camera", "vision", "other"],
        dependencies={"vision": ["camera"]},
        topic_publishers={"/image": "camera", "/result": "vision", "/audio": "other"},
        recovery_actions={
            name: {"target": name, "description": name, "command": ["/restart", name],
                   "verify": ["/verify", name], "allow_health_check": True}
            for name in ("camera", "vision")
        },
    ))
    return store


def fact(store, topic, delta=0):
    now = int(time.time() * 1000) - 1000 + delta
    return store.ingest_ros_fact("robot", {
        "source_id": ("a" if topic == "/image" else "b") * 32, "sequence": 1,
        "app_id": "robot", "topic": topic, "kind": "topic_silent", "silent_ms": 2000,
        "observed_at_ms": now, "last_message_at_ms": now - 2000, "threshold_ms": 2000,
    })


def proposed(store, event):
    run = store.start_run(event, "fixture", automatic=True)
    store.finish_run(run, report={"status": "proposed", "recommended_action": {
        "kind": "run_action", "action": "camera", "target": "camera",
    }})
    return store.run(run)


@pytest.mark.parametrize("sent,received,processed,reason", [
    (30, 30, 0, "input_present_output_zero"),
    (0, 0, 0, "source_output_zero"),
    (30, 0, 0, "delivery_or_receive_gap"),
    (None, 0, 0, None),
    (30, 30, None, None),
    (30, 30, 30, None),
])
def test_pipeline_rates(store, sent, received, processed, reason):
    view = flow_analysis(store.contract("robot"), {"rates": {
        "camera": {"sent_hz": sent, "processed_hz": 0},
        "vision": {"sent_hz": 0, "received_hz": received, "processed_hz": processed},
        "other": {"sent_hz": 0},
    }}, "vision")
    assert [r["reason"] for r in view.get("candidates", [])] == ([reason] if reason else [])
    if sent == 0:
        assert view["possibly_affected"] == [{"component": "vision", "silent_upstream": ["camera"]}]


def test_graph_sees_relations_and_measured_breakpoint(store):
    class Observer:
        app_id = "robot"

        def query_metrics(self, sample_seconds):
            return {"rates": {"camera": {"output_hz": 30}, "vision": {"input_hz": 30, "output_hz": 0}}}

    def model(messages, tools):
        if len(messages) == 2:
            view = json.loads(messages[1]["content"])["incident"]["related_incidents"]
            assert view["upstream_candidates"] == ["camera"]
            return {"message": {"role": "assistant", "tool_calls": [{
                "id": "m", "type": "function", "function": {"name": "query_metrics", "arguments": "{}"},
            }]}}
        result = json.loads(messages[-1]["content"])
        assert result["data"]["flow_analysis"]["candidates"][0]["component"] == "vision"
        report = {"status": "proposed", "summary": "vision 有输入但没有输出",
                  "hypotheses": [{"assessment": "supported", "cause": "vision 输出为零",
                                  "evidence_ids": [result["evidence_id"]]}],
                  "recommended_action": {"kind": "none", "reason": "等待复核"}}
        return {"message": {"role": "assistant", "content": json.dumps(report)}}

    for name in ("camera", "vision"):
        event = store.create_incident(IncidentCreate(app_id="robot", component=name, symptom="timeout"))
    run = investigate(store, Observer(), event["id"], model, "fixture", enable_skills=False)
    assert run["state"] == "COMPLETED", run


def test_ros_direct_publishers_only(store, monkeypatch):
    calls = []

    def command(argv, **kwargs):
        calls.append(argv[-1])
        return "average rate: 20" if argv[-1] == "/image" else ""

    monkeypatch.setattr("robotops.probes.run_command", command)
    probe = RosProbeObserver("robot", store.incident(fact(store, "/result")))
    result = probe.sample_chain(store.contract("robot"), 0.2)
    assert sorted(calls) == ["/image", "/result"]
    assert result["average_rate_hz"] is None
    assert result["upstream_outputs"][0]["average_rate_hz"] == 20


def test_previous_action_cannot_restart_twice(store, monkeypatch):
    upstream, downstream = fact(store, "/image"), fact(store, "/result")
    calls = []

    def command(argv, timeout):
        calls.append(argv[0])
        return 1 if argv[0] == "/verify" else 0

    monkeypatch.setattr("robotops.agent.actions._command", command)
    for event in (upstream, downstream):
        execute_action(store, proposed(store, event))
    assert calls == ["/verify", "/restart", "/verify", "/verify"]
    assert store.incident(downstream)["state"] == "NEEDS_HUMAN"


def test_pending_direct_upstream_first(store):
    downstream = fact(store, "/result")
    upstream = fact(store, "/image")
    assert store.queued_automatic_incidents("robot", limit=1) == [upstream]
    proposed(store, upstream)
    assert store.queued_automatic_incidents("robot", limit=1) == [downstream]


def test_new_alarm_after_action_is_not_suppressed(store, monkeypatch):
    calls = []

    def command(argv, timeout):
        calls.append(argv[0])
        return int(argv[0] == "/verify")

    monkeypatch.setattr("robotops.agent.actions._command", command)
    execute_action(store, proposed(store, fact(store, "/image")))
    execute_action(store, proposed(store, fact(store, "/result", delta=2000)))
    assert calls.count("/restart") == 2


def test_running_action_blocks_concurrent_claim(store, monkeypatch):
    upstream = proposed(store, fact(store, "/image"))
    downstream = proposed(store, fact(store, "/result"))
    calls = []

    def command(argv, timeout):
        calls.append(argv[0])
        if len(calls) == 1:
            execute_action(store, downstream)
        return 0

    monkeypatch.setattr("robotops.agent.actions._command", command)
    execute_action(store, upstream)
    assert calls == ["/verify"]
    assert store.incident(downstream["incident_id"])["action_receipt"]["state"] == "BLOCKED"


def test_recheck_cannot_upgrade_to_restart(store, monkeypatch):
    upstream, downstream = fact(store, "/image"), fact(store, "/result")
    results = iter([0, 0, 1])
    calls = []

    def command(argv, timeout):
        calls.append(argv)
        return next(results)

    monkeypatch.setattr("robotops.agent.actions._command", command)
    execute_action(store, proposed(store, upstream))
    run = investigate(store, None, downstream, pytest.fail, "fixture", automatic=True, enable_skills=False)
    assert run["state"] == "COMPLETED"
    execute_action(store, run)
    assert calls == [["/verify", "camera"], ["/verify", "vision"], ["/verify", "vision"]]
    assert store.incident(downstream)["state"] == "NEEDS_HUMAN"


@pytest.mark.parametrize("health", [0, 1, 2])
def test_only_fresh_healthy_downstream_skips_model(store, monkeypatch, health):
    upstream, downstream = fact(store, "/image"), fact(store, "/result")
    calls = []

    def command(argv, timeout):
        calls.append(argv)
        return 0 if argv[1] == "camera" else health

    monkeypatch.setattr("robotops.agent.actions._command", command)
    execute_action(store, proposed(store, upstream))
    model_calls = []

    def model(messages, tools):
        model_calls.append(1)
        incident = json.loads(messages[1]["content"])["incident"]
        report = {"status": "needs_human", "summary": "需复查",
                  "recommended_action": {"kind": "manual_review", "reason": "待查",
                                         "evidence_ids": [incident["ros_fact"]["evidence_id"]]}}
        return {"message": {"role": "assistant", "content": json.dumps(report)}}

    run = investigate(store, None, downstream, model, "fixture", automatic=True, enable_skills=False)
    assert run["state"] == "COMPLETED", run
    execute_action(store, run)
    assert len(model_calls) == (0 if health == 0 else 1)
    assert all(argv[0] == "/verify" for argv in calls)
    assert store.incident(downstream)["state"] == ("RESOLVED" if health == 0 else "NEEDS_HUMAN")
