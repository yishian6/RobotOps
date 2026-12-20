import json
import time
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from robotops.agent.actions import execute_action
from robotops.agent.workflow import investigate
from robotops.api import create_app
from robotops.config import Config
from robotops.correlation import flow_analysis
from robotops.models import ApplicationContract, IncidentCreate
from robotops.probes import RosProbeObserver
from robotops.storage import Store


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path)
    store.register(ApplicationContract(
        app_id="robot", components=["camera", "vision", "planner", "other"],
        dependencies={"vision": ["camera"], "planner": ["vision"]},
        devices={"video": "/dev/video0"}, device_owners={"video": "camera"},
        topic_publishers={"/image": "camera", "/result": "vision", "/audio": "other", "/plan": "planner"},
        recovery_actions={
            name: {"target": name, "description": name, "command": ["/restart", name],
                   "verify": ["/verify", name], "allow_health_check": True}
            for name in ("camera", "vision")
        },
    ))
    return store


def fact(store, topic, *, ms=None, seq=1):
    now = ms if ms is not None else time.time_ns() // 1_000_000 - 1000
    return store.ingest_ros_fact("robot", {
        "source_id": ("a" if topic == "/image" else "b") * 32, "sequence": seq,
        "app_id": "robot", "topic": topic, "kind": "topic_silent", "silent_ms": 2000,
        "observed_at_ms": now, "last_message_at_ms": now - 2000, "threshold_ms": 2000,
    })


def report(store, component, app="robot"):
    return store.create_incident(IncidentCreate(app_id=app, component=component, symptom="timeout"))["id"]


def test_paths_scope_and_no_mutation(store):
    store.register(ApplicationContract.model_validate({**store.contract("robot"), "app_id": "other"}))
    target = report(store, "planner")
    report(store, "camera", "other")
    report(store, "other")
    camera = report(store, "camera")
    before = store.incident(target)
    view = store.incident_relations(target)
    assert view["upstream_candidates"] == ["camera"]
    forward, = view["relations"]
    reverse, = store.incident_relations(camera)["relations"]
    assert forward["incident_id"] == camera and reverse["direction"] == "downstream"
    assert forward["path"] == reverse["path"] == ["camera", "vision", "planner"]
    assert before == store.incident(target)


def test_replay_uses_observation_time_even_when_downstream_alarms_first(store):
    fact(store, "/image", ms=10000)
    camera = fact(store, "/image", ms=60000, seq=2)
    target = fact(store, "/plan", ms=55000)
    assert store.incident_relations(target, 4)["relations"] == []
    hit, = store.incident_relations(target, 5)["relations"]
    assert (hit["incident_id"], hit["delta_ms"]) == (camera, 5000)
    assert store.incident_relations(camera, 5)["relations"][0]["delta_ms"] == -5000


def test_runner_scope(store):
    for execution in ("old", "new"):
        store.start_execution("robot", execution)
        lost = store.record_runtime_event(execution, 0, {
            "kind": "device_lost", "device": "video", "symptom": "lost",
        })
    target = store.record_execution_exit("new", "vision", 1, 0)
    hit, = store.incident_relations(target)["relations"]
    assert (hit["incident_id"], hit["kind"]) == (lost, "device_lost")


def test_missing_and_invalid_mappings(store):
    assert store.incident_relations(report(store, None))["reason"] == "unmapped_incident"
    with pytest.raises(KeyError):
        store.incident_relations("missing")
    with pytest.raises(ValueError):
        report(store, "unknown")
    for field, mapping in (("topic_publishers", {"/image": "unknown"}), ("device_owners", {"bad": "camera"})):
        with pytest.raises(ValueError):
            ApplicationContract.model_validate({**store.contract("robot"), field: mapping})


def test_http_lookup(store):
    with TestClient(create_app(Config(data_dir=store.root))) as client:
        def post(name):
            res = client.post("/incidents", json={"app_id": "robot", "component": name, "symptom": "timeout"})
            assert res.status_code == 201
            return res.json()["id"]

        url = f"/incidents/{post('planner')}/relations"
        camera = post("camera")
        response = client.get(url)
        assert response.status_code == 200
        assert response.json()["relations"][0]["incident_id"] == camera
        assert client.get(url, params={"window_seconds": 301}).status_code == 422
        assert client.get("/incidents/missing/relations").status_code == 404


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

    report(store, "camera")
    run = investigate(store, Observer(), report(store, "vision"), model, "fixture", enable_skills=False)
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


@pytest.fixture
def command(monkeypatch):
    mock = Mock(return_value=0)
    monkeypatch.setattr("robotops.agent.actions._command", mock)
    return mock


@pytest.mark.parametrize("new_alarm", [False, True])
def test_restart_only_for_new_alarm(store, command, new_alarm):
    command.side_effect = lambda argv, timeout: int(argv[0] == "/verify")
    ms = time.time_ns() // 1_000_000 - 1000
    execute_action(store, proposed(store, fact(store, "/image", ms=ms)))
    if new_alarm:
        ms = time.time_ns() // 1_000_000 + 1000
    downstream = fact(store, "/result", ms=ms)
    execute_action(store, proposed(store, downstream))
    calls = [call.args[0][0] for call in command.call_args_list]
    recovery = ["/verify", "/restart", "/verify"]
    assert calls == recovery + (recovery if new_alarm else ["/verify"])
    assert store.incident(downstream)["state"] == "NEEDS_HUMAN"


def test_pending_direct_upstream_first(store):
    downstream = fact(store, "/result")
    upstream = fact(store, "/image")
    assert store.queued_automatic_incidents("robot", limit=1) == [upstream]
    proposed(store, upstream)
    assert store.queued_automatic_incidents("robot", limit=1) == [downstream]


def test_running_action_blocks_concurrent_claim(store, command):
    upstream = proposed(store, fact(store, "/image"))
    downstream = proposed(store, fact(store, "/result"))
    def during_check(argv, timeout):
        execute_action(store, downstream)
        return 0

    command.side_effect = during_check
    execute_action(store, upstream)
    command.assert_called_once()
    assert command.call_args.args[0] == ["/verify", "camera"]
    assert store.incident(downstream["incident_id"])["action_receipt"]["state"] == "BLOCKED"


@pytest.mark.parametrize("health,recheck,expected", [
    (0, 0, "RESOLVED"), (0, 1, "NEEDS_HUMAN"),
    (1, None, "NEEDS_HUMAN"), (2, None, "NEEDS_HUMAN"),
])
def test_only_fresh_healthy_downstream_skips_model(store, command, health, recheck, expected):
    upstream, downstream = fact(store, "/image"), fact(store, "/result")
    command.side_effect = [0, health] + ([] if recheck is None else [recheck])
    execute_action(store, proposed(store, upstream))

    def model(messages, tools):
        incident = json.loads(messages[1]["content"])["incident"]
        report = {"status": "needs_human", "summary": "需复查",
                  "recommended_action": {"kind": "manual_review", "reason": "待查",
                                         "evidence_ids": [incident["ros_fact"]["evidence_id"]]}}
        return {"message": {"role": "assistant", "content": json.dumps(report)}}

    complete = Mock(side_effect=model)
    run = investigate(store, None, downstream, complete, "fixture", automatic=True, enable_skills=False)
    assert run["state"] == "COMPLETED", run
    execute_action(store, run)
    assert complete.call_count == int(health != 0)
    targets = ["camera", "vision"] + ([] if recheck is None else ["vision"])
    assert [call.args[0] for call in command.call_args_list] == [["/verify", name] for name in targets]
    assert store.incident(downstream)["state"] == expected
