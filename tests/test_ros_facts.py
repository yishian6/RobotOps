import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic, sleep

import pytest

from robotops.agent.client import ModelError
from robotops.agent.context import ContextSnapshots
from robotops.agent.workflow import investigate
from robotops.config import Config
from robotops.models import ApplicationContract, IncidentCreate
from robotops.probes import RosProbeObserver
from robotops.retrieval import CaseCreate, CaseLibrary
from robotops.ros_facts import (
    CollectorWatch,
    RosFact,
    RosMonitor,
    investigate_fact,
    replay_facts,
    watch_facts,
)
from robotops.runner import run_application
from robotops.storage import Store
from robotops.tools import ToolGateway


def complete_with_ros_evidence(messages, _tools):
    fact = json.loads(messages[1]["content"])["incident"]["ros_fact"]
    assert fact["topic"] == "/smoke/output"
    summary = {
        "topic_startup_timeout": "No first message since subscribing",
    }.get(fact["kind"], "Topic stopped delivering messages")
    return {"message": {"role": "assistant", "content": json.dumps({
        "status": "needs_human", "summary": summary,
        "hypotheses": [{
            "cause": "Exact cause unknown", "assessment": "unverified",
            "evidence_ids": [fact["evidence_id"]],
        }],
        "recommended_action": {"kind": "manual_review", "reason": "Check the publisher"},
    })}}


class ScriptedClient:
    def __init__(self, _config):
        pass

    complete = staticmethod(complete_with_ros_evidence)


@pytest.fixture
def topic_fact():
    return RosFact.model_validate({
        "source_id": "a" * 32, "app_id": "camera", "topic": "/smoke/output",
        "sequence": 1, "kind": "topic_silent", "observed_at_ms": 1700000003000,
        "last_message_at_ms": 1700000000000, "silent_ms": 3000, "threshold_ms": 2000,
    }).model_dump()


def test_ros_fact_is_dispatched_once_with_original_evidence(tmp_path, topic_fact, monkeypatch):
    monkeypatch.setattr("robotops.agent.workflow.has_knowledge_pages", lambda: True)
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: store.ingest_ros_fact("camera", topic_fact), range(2)))
    incident_id, = [result for result in results if result]
    assert store.ingest_ros_fact("camera", topic_fact) is None

    run = investigate_fact(
        store, Config(data_dir=tmp_path), incident_id, complete_with_ros_evidence, 6,
    )
    assert run["state"] == "COMPLETED"
    assert store.incident(incident_id)["automatic_run_id"] == run["id"]
    evidence_id, = run["report"]["hypotheses"][0]["evidence_ids"]
    assert store.read_evidence(run["id"], evidence_id)["raw"]["data"] == topic_fact
    assert not list((tmp_path / "evidence").iterdir())
    prompt, = (event for event in store.trace(run["id"]) if event["type"] == "prompt")
    assert "## ROS 1 Topic 静默排查" in prompt["messages"][0]["content"]
    assert prompt["skill"]["name"] == "ros1-topic-silence"
    assert len(prompt["skill"]["sha256"]) == 64
    system = prompt["messages"][0]["content"]
    assert "如提供 read_knowledge" in system and "retrieve_cases" not in system
    first = ContextSnapshots(store, run["id"]).get(1)
    assert {tool["function"]["name"] for tool in first["tools"]} == {
        "run_diagnostic", "inspect_system", "inspect_ros_topic", "inspect_process", "query_metrics",
        "get_recent_config_changes",
        "read_knowledge", "draft_case", "read_evidence", "update_working_memory", "submit_report",
    }
    assert "## 先查积累的知识" in first["messages"][0]["content"]
    health = json.loads(first["messages"][1]["content"])["contract"]["health"]
    assert health == {"max_output_silence_seconds": 1.0}
    assert store.contract("camera")["health"]["min_input_hz"] == 5.0

    with store.connection() as db:
        db.execute(
            "UPDATE ros_fact_tasks SET fact=json_set(fact, '$.silent_ms', ?)", (4000,),
        )
    with pytest.raises(ValueError, match="Evidence integrity check failed"):
        store.read_evidence(run["id"], evidence_id)


def test_ros_topic_tool_queries_the_trigger_topic_without_logs(tmp_path, topic_fact, monkeypatch):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    incident_id = store.ingest_ros_fact("camera", topic_fact)
    run_id = store.start_run(incident_id, "fixture", automatic=True)

    def topic_info(argv, *, timeout, **_kwargs):
        assert argv == ["rostopic", "info", "/smoke/output"]
        assert timeout == 3
        return subprocess.CompletedProcess(argv, 0, "Publishers: /camera", "")

    monkeypatch.setattr("robotops.probes.subprocess.run", topic_info)
    result = ToolGateway(store, None, run_id).execute("inspect_ros_topic", {})
    assert result["status"] == "ok"
    assert store.read_evidence(run_id, result["evidence_id"])["raw"]["data"] == {
        "topic": "/smoke/output", "registration": "Publishers: /camera",
    }


def test_topic_skill_matches_stored_facts_and_keeps_the_same_tools(tmp_path, topic_fact, monkeypatch):
    monkeypatch.setattr("robotops.agent.workflow.has_knowledge_pages", lambda: False)
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    prompts = []
    for enabled in (False, True):
        fact = {**topic_fact, "sequence": 1 + enabled}
        incident = store.ingest_ros_fact("camera", fact)
        run = investigate(
            store, None, incident, complete_with_ros_evidence, "fixture",
            automatic=True, enable_skills=enabled,
        )
        assert run["state"] == "COMPLETED"
        prompt, = (event for event in store.trace(run["id"]) if event["type"] == "prompt")
        assert ("skill" in prompt) is enabled
        prompts.append(prompt)
    assert prompts[0]["tools"] == prompts[1]["tools"]
    assert "## ROS 1 Topic 静默排查" not in prompts[0]["messages"][0]["content"]
    assert "## ROS 1 Topic 静默排查" in prompts[1]["messages"][0]["content"]

    manual = store.create_incident(IncidentCreate(app_id="camera", symptom="手工描述 topic_silent"))
    run = investigate(store, None, manual["id"], lambda *_: {
        "message": {"role": "assistant", "content": json.dumps({
            "status": "needs_human", "summary": "需要现场观测。",
            "recommended_action": {"kind": "collect_more_evidence", "reason": "核对消息到达"},
        })},
    }, "fixture")
    assert run["state"] == "COMPLETED"
    prompt, = (event for event in store.trace(run["id"]) if event["type"] == "prompt")
    assert "skill" not in prompt


def write_fact_database(path, topic_fact, sequences, *, legacy=False):
    with closing(sqlite3.connect(path)) as db, db:
        last_message_constraint = "NOT NULL" if legacy else ""
        db.executescript(f"""
            PRAGMA journal_mode=WAL;
            PRAGMA application_id=1380930374;
            CREATE TABLE source(slot INTEGER, id TEXT, app TEXT, topic TEXT);
            CREATE TABLE topic_silences(
                sequence INTEGER PRIMARY KEY AUTOINCREMENT, observed_at_ms INTEGER NOT NULL,
                last_message_at_ms INTEGER {last_message_constraint},
                silent_ms INTEGER NOT NULL, threshold_ms INTEGER NOT NULL
            );
        """)
        db.execute("INSERT INTO source VALUES(1, ?, ?, ?)", (
            topic_fact["source_id"], topic_fact["app_id"], topic_fact["topic"],
        ))
        for sequence in sequences:
            db.execute("INSERT INTO topic_silences VALUES(?, ?, ?, ?, ?)", (
                sequence, topic_fact["observed_at_ms"], topic_fact["last_message_at_ms"],
                topic_fact["silent_ms"], topic_fact["threshold_ms"],
            ))


def test_replay_distinguishes_missing_first_message_from_silence(tmp_path, topic_fact):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    fact_db = tmp_path / "ros-facts.db"
    startup = {**topic_fact, "kind": "topic_startup_timeout", "last_message_at_ms": None}
    assert RosFact.model_validate(startup).model_dump() == startup
    with pytest.raises(ValueError, match="observation kind"):
        RosFact.model_validate({**startup, "last_message_at_ms": topic_fact["last_message_at_ms"]})
    with pytest.raises(ValueError, match="observation kind"):
        RosFact.model_validate({**topic_fact, "last_message_at_ms": None})
    with pytest.raises(ValueError, match="below the configured threshold"):
        RosFact.model_validate({**startup, "silent_ms": 1})
    write_fact_database(fact_db, startup, (1, 2))
    with closing(sqlite3.connect(fact_db)) as db, db:
        db.execute("ALTER TABLE topic_silences ADD COLUMN rate TEXT")
        db.execute("UPDATE topic_silences SET rate='{}' WHERE sequence=1")
    startup["sequence"] = 2
    assert replay_facts(store, "camera", fact_db) == 1
    assert store.ingest_ros_fact("camera", startup) is None
    incident, = store.incidents()
    assert "no first message" in incident["symptom"]
    assert store.incident(incident["id"])["ros_fact"] == startup


def test_monitor_config(tmp_path):
    (tmp_path / "robot.json").write_text(json.dumps({
        "app_id": "robot", "components": ["camera"], "topic_publishers": {"/image": "camera"},
    }))
    path = tmp_path / "monitor.json"
    options = dict(contract="robot.json", socket="facts.sock", facts_db="facts.db",
                   overrides={"/image": {"silence_ms": 4000, "startup_timeout_ms": 3000}})
    path.write_text(json.dumps(options))
    monitor, app = RosMonitor.load(path)
    assert app == "robot" and monitor.socket == tmp_path / "facts.sock"
    assert monitor.collector_args()[5:] == [
        "--heartbeat-ms", "5000", "--topic", "/image", "4000", "--startup-timeout-ms", "3000",
    ]
    for invalid in ({"offline_ms": 5000}, {"overrides": {"/unknown": {}}}, {"heartbeat_ms": 0}):
        path.write_text(json.dumps(options | invalid))
        with pytest.raises(ValueError):
            RosMonitor.load(path)


def test_heartbeat_outage_survives_worker_restart(tmp_path, monkeypatch):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="robot", components=["camera"]))
    now = 0
    monkeypatch.setattr("robotops.ros_facts.monotonic", lambda: now)
    watch = CollectorWatch(store, "robot", 15)
    legacy = CollectorWatch(store, "robot", None)
    now = 14
    watch.update()
    assert not store.incidents()
    now = 15
    legacy.update()
    assert not store.incidents()
    watch.update()
    watch.update()
    restarted = CollectorWatch(store, "robot", 15)
    now = 30
    restarted.update()
    incident, = store.incidents()
    assert incident["state"] == "OPEN" and not store.queued_automatic_incidents("robot")
    restarted.update(received=True)
    assert store.incident(incident["id"])["state"] == "RESOLVED"
    now = 45
    restarted.update()
    assert len(store.incidents()) == 2


def test_shared_database_replays_multiple_topics(tmp_path, topic_fact):
    store = Store(tmp_path)
    store.register(ApplicationContract(
        app_id="camera", components=["camera", "vision"], dependencies={"vision": ["camera"]},
        topic_publishers={"/smoke/output": "vision", "/image": "camera"},
    ))
    path = tmp_path / "shared.db"
    write_fact_database(path, topic_fact, (1, 2, 3))
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("ALTER TABLE topic_silences ADD COLUMN topic TEXT")
        db.execute("UPDATE topic_silences SET topic='/image' WHERE sequence=2")
        db.execute("UPDATE topic_silences SET topic='/smoke/output' WHERE sequence=3")
    # 旧行沿用 source.topic，第三条通知先到，前两条靠同一个回放入口补齐。
    store.ingest_ros_fact("camera", {**topic_fact, "sequence": 3})
    assert replay_facts(store, "camera", path, limit=1) == 1
    assert replay_facts(store, "camera", path) == 1
    assert replay_facts(store, "camera", path) == 0
    rows = [store.incident(i["id"])["ros_fact"] for i in store.incidents()]
    assert {r["sequence"]: r["topic"] for r in rows} == {1: "/smoke/output", 2: "/image", 3: "/smoke/output"}
    first, = store.queued_automatic_incidents("camera", limit=1)
    assert store.incident(first)["ros_fact"]["topic"] == "/image"


def test_worker_replays_missing_facts_and_pending_tasks_after_restart(tmp_path, topic_fact, monkeypatch):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    queued = store.ingest_ros_fact("camera", {**topic_fact, "sequence": 2})
    fact_db = tmp_path / "ros-facts.db"
    write_fact_database(fact_db, topic_fact, (1, 2, 3))
    assert replay_facts(store, "camera", fact_db, limit=1) == 1
    assert len(store.incidents()) == 2

    path = tmp_path / "facts.sock"
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as abandoned:
        abandoned.bind(str(path))
    assert path.is_socket()
    monkeypatch.setattr("robotops.ros_facts.DeepSeekClient", ScriptedClient)
    monkeypatch.setattr("robotops.ros_facts.REPLAY_INTERVAL_SECONDS", 0.05)
    config = Config(data_dir=tmp_path)
    assert watch_facts(config, "camera", path, once=True, max_model_calls=6) == 0
    assert store.incident(queued)["automatic_task_state"] == "COMPLETED"
    pending, last = store.queued_automatic_incidents("camera")
    assert store.incident(pending)["ros_fact"] == topic_fact
    assert watch_facts(config, "camera", path, once=True, max_model_calls=6) == 0
    assert store.incident(pending)["automatic_task_state"] == "COMPLETED"
    assert store.incident(last)["automatic_task_state"] == "QUEUED"
    assert watch_facts(config, "camera", path, once=True, max_model_calls=6) == 0
    assert store.incident(last)["automatic_task_state"] == "COMPLETED"
    assert replay_facts(store, "camera", fact_db) == 0
    assert len(store.incidents()) == 3


@pytest.mark.parametrize("event", ["console_event", "execution_exit"])
def test_worker_investigates_runner_event_without_datagram(tmp_path, monkeypatch, event):
    store = Store(tmp_path)
    command = [sys.executable, "-c", "print('ERROR camera disconnected'); raise SystemExit(17)"]
    if event == "console_event":
        command[-1] = "print('ERROR camera disconnected')"
    options = {"error_patterns": ["ERROR"]} if event == "console_event" else {}
    assert run_application(store, "camera", command, **options) == (0 if options else 17)
    registered, = store.incidents()
    incident_id = registered["id"]
    assert event in store.incident(incident_id)

    class ConsoleClient:
        def __init__(self, _config):
            pass

        def complete(self, messages, tools):
            used = [message for message in messages if message["role"] == "tool"]
            assert "沿当前执行实例排查" in messages[0]["content"]
            if not used:
                assert "inspect_execution" in {tool["function"]["name"] for tool in tools}
                return {"message": {"role": "assistant", "tool_calls": [{
                    "id": "execution", "type": "function",
                    "function": {"name": "inspect_execution", "arguments": "{}"},
                }]}}
            if len(used) == 1:
                data = json.loads(used[0]["content"])["data"]
                assert data["process"]["alive"] is False
                assert data["execution"]["returncode"] == (0 if options else 17)
            else:
                observation = json.loads(messages[-1]["content"])
                assert "ERROR camera disconnected" in json.dumps(observation["data"])
                evidence_id = observation["evidence_id"]
                return {"message": {"role": "assistant", "content": json.dumps({
                    "status": "needs_human", "summary": "连接状态有待验证",
                    "recommended_action": {
                        "kind": "collect_more_evidence", "reason": "检查相机连接",
                        "evidence_ids": [evidence_id],
                    },
                })}}
            assert "search_logs" in {tool["function"]["name"] for tool in tools}
            return {"message": {"role": "assistant", "tool_calls": [{
                "id": "log", "type": "function",
                "function": {"name": "search_logs", "arguments": "{}"},
            }]}}

    monkeypatch.setattr("robotops.ros_facts.DeepSeekClient", ConsoleClient)
    monkeypatch.setattr("robotops.ros_facts.REPLAY_INTERVAL_SECONDS", 0.05)
    assert watch_facts(Config(data_dir=tmp_path), "camera", None, once=True, max_model_calls=6) == 0
    incident = store.incident(incident_id)
    assert incident["state"] == "NEEDS_HUMAN"
    assert incident["automatic_task_state"] == "COMPLETED"
    run = store.run(incident["automatic_run_id"])
    evidence_id, = run["report"]["recommended_action"]["evidence_ids"]
    assert store.read_evidence(run["id"], evidence_id)["tool"] == "search_logs"
    assert store.queued_automatic_incidents("camera") == []


def test_live_worker_picks_up_a_fact_without_a_datagram(tmp_path, topic_fact, monkeypatch):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    path = tmp_path / "facts.sock"
    fact_db = tmp_path / "ros-facts.db"
    monkeypatch.setattr("robotops.ros_facts.DeepSeekClient", ScriptedClient)
    monkeypatch.setattr("robotops.ros_facts.REPLAY_INTERVAL_SECONDS", 0.05)
    with ThreadPoolExecutor(max_workers=1) as receiver:
        task = receiver.submit(
            watch_facts, Config(data_dir=tmp_path), "camera", path, once=True, max_model_calls=6,
        )
        try:
            wait_until(path.is_socket)
            write_fact_database(fact_db, topic_fact, (1,))
            assert task.result(timeout=4) == 0
        finally:
            if not task.done() and path.is_socket():
                with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
                    sender.sendto(json.dumps(topic_fact).encode(), str(path))
    incident, = store.incidents()
    assert store.incident(incident["id"])["automatic_task_state"] == "COMPLETED"


@pytest.mark.parametrize("has_cases, limit, expected_calls, reason", [
    (False, 6, 3, "update_working_memory"),
    (True, 2, 2, "model_call_budget"),
    (True, 6, 3, "update_working_memory"),
])
def test_fallback_report_cites_trigger_observation(
    tmp_path, topic_fact, has_cases, limit, expected_calls, reason, monkeypatch,
):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    monkeypatch.setattr("robotops.agent.workflow.has_knowledge_pages", lambda: False)
    if has_cases:
        CaseLibrary(store).add(CaseCreate(
            app_id="camera", app_version="1", components=["camera"], title="Topic silence", fault_kind="topic_silent",
            symptoms="No output", root_cause="Fixture publisher stopped", resolution="Inspect publisher",
            source_uri="fixture:case", verified_at=datetime.now(timezone.utc),
        ))
    call_count = 0

    def complete(_messages, tools):
        nonlocal call_count
        call_count += 1
        if [tool["function"]["name"] for tool in tools] == ["submit_report"]:
            raise ModelError("Model could not finish the report")
        expected = {
            "run_diagnostic", "inspect_system", "inspect_ros_topic", "inspect_process", "query_metrics",
            "get_recent_config_changes",
            "draft_case", "read_evidence", "update_working_memory", "submit_report",
        }
        if has_cases:
            expected.add("read_knowledge")
        assert {tool["function"]["name"] for tool in tools} == expected
        return {"message": {"role": "assistant", "tool_calls": [{
            "id": f"memory-{call_count}", "type": "function",
            "function": {"name": "update_working_memory", "arguments": '{"phase":"invalid"}'},
        }]}}

    incident_id = store.ingest_ros_fact("camera", topic_fact)
    run = investigate_fact(store, Config(data_dir=tmp_path), incident_id, complete, limit)
    assert run["state"] == "COMPLETED"
    assert run["report"]["status"] == "needs_human"
    assert call_count == expected_calls
    snapshots = ContextSnapshots(store, run["id"])
    assert len(snapshots.list()) == expected_calls
    assert snapshots.get(expected_calls)["manifest"]["report_only"] == reason
    assert snapshots.get(expected_calls)["memory"]["version"] == 0
    evidence_id, = run["report"]["recommended_action"]["evidence_ids"]
    assert store.read_evidence(run["id"], evidence_id)["tool"] == "ros1_topic_observation"


def local_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def wait_until(predicate, timeout=10):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        result = predicate()
        if result:
            return result
        sleep(0.05)
    pytest.fail("Timed out waiting for the ROS 1 fixture")


def stop_process(process):
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGINT)
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=5)


@pytest.mark.skipif(
    not os.environ.get("ROBOTOPS_ROS1_FACTS_BIN"),
    reason="Requires a sourced ROS 1 Noetic environment",
)
def test_live_ros_probes_read_nodes_rate_and_project_logs(tmp_path, monkeypatch):
    """
        真实 Master 上验证命令行探针：节点列表、Topic 速率、项目日志。

        这条测试专门防住"管道缓冲导致采样命令超时拿不到数据"这类只在真机出现的回归。
    """
    port = local_port()
    project = tmp_path / "project"
    (project / "camera" / "logs").mkdir(parents=True)
    (project / "camera" / "logs" / "camera.log").write_text(
        "[INFO] camera: start\n[ERROR] camera: calibration failed\n", encoding="utf-8",
    )
    for name, value in {
        "ROS_MASTER_URI": f"http://127.0.0.1:{port}",
        "ROS_IP": "127.0.0.1",
        "ROS_HOME": str(tmp_path / "ros-home"),
        "ROS_LOG_DIR": str(tmp_path / "ros-logs"),
        "ROBOTOPS_LOG_ROOTS": str(project),
    }.items():
        monkeypatch.setenv(name, value)
    env = {
        **os.environ,
        "ROS_MASTER_URI": f"http://127.0.0.1:{port}",
        "ROS_IP": "127.0.0.1",
        "ROS_HOME": str(tmp_path / "ros-home"),
        "ROS_LOG_DIR": str(tmp_path / "ros-logs"),
    }
    code = """
import time

import rospy
from std_msgs.msg import String

rospy.init_node("robotops_probe_fixture")
pub = rospy.Publisher("/smoke/output", String, queue_size=1)
rate = rospy.Rate(20)
end = time.time() + 30
while time.time() < end and not rospy.is_shutdown():
    pub.publish("frame")
    rate.sleep()
"""
    with ExitStack() as cleanup:
        def launch(command, name):
            output = cleanup.enter_context((tmp_path / (name + ".log")).open("w"))
            process = subprocess.Popen(
                command, env=env, stdout=output, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            cleanup.callback(stop_process, process)
            return process

        launch(["roscore", "-p", str(port)], "roscore")

        def master_ready():
            return subprocess.run(
                ["rosnode", "list"], env=env, capture_output=True, check=False,
            ).returncode == 0

        wait_until(master_ready, timeout=30)
        launch(["/usr/bin/python3", "-c", code], "publisher")

        def publisher_ready():
            listed = subprocess.run(
                ["rosnode", "list"], env=env, capture_output=True, text=True, check=False,
            ).stdout
            return "/robotops_probe_fixture" in listed

        wait_until(publisher_ready, timeout=20)
        sleep(0.5)

        observer = RosProbeObserver("camera", {"ros_fact": {"topic": "/smoke/output"}})
        nodes = observer.inspect_process()["nodes"]
        assert "/robotops_probe_fixture" in nodes

        metrics = observer.query_metrics(1.0)
        assert metrics["source"] == "rostopic hz"
        assert metrics["average_rate_hz"] is not None, metrics["raw"]
        assert 10 <= metrics["average_rate_hz"] <= 30

        logs = observer.search_logs("calibration", 10, None)
        assert logs["source"] == "project_log_files"
        assert any("calibration failed" in row["text"] for row in logs["rows"])

        parameters = observer.get_recent_config_changes()
        assert isinstance(parameters["parameters"], list)


@pytest.mark.skipif(
    not os.environ.get("ROBOTOPS_ROS1_FACTS_BIN"),
    reason="Requires a built collector and a sourced ROS 1 Noetic environment",
)
def test_collector_upgrades_legacy_facts_without_reusing_sequences(tmp_path, topic_fact):
    fact_db = tmp_path / "ros-facts.db"
    write_fact_database(fact_db, topic_fact, (1, 2), legacy=True)
    with closing(sqlite3.connect(fact_db)) as db, db:
        db.execute("DELETE FROM topic_silences WHERE sequence=2")
    subprocess.run(
        [os.environ["ROBOTOPS_ROS1_FACTS_BIN"], "--init-db", str(fact_db)], check=True, timeout=10,
    )
    with closing(sqlite3.connect(fact_db)) as db, db:
        latest, = db.execute("SELECT sequence, last_message_at_ms FROM topic_silences").fetchall()
        assert latest == (1, topic_fact["last_message_at_ms"])
        assert db.execute("SELECT topic FROM topic_silences").fetchone() == (None,)
        new = db.execute(
            "INSERT INTO topic_silences (observed_at_ms, last_message_at_ms, silent_ms, threshold_ms) "
            "VALUES (?, NULL, ?, ?)",
            (topic_fact["observed_at_ms"], topic_fact["silent_ms"], topic_fact["threshold_ms"]),
        )
        assert new.lastrowid == 3


@pytest.mark.skipif(
    not os.environ.get("ROBOTOPS_ROS1_FACTS_BIN"),
    reason="Requires a built collector and a sourced ROS 1 Noetic environment",
)
@pytest.mark.parametrize("scenario", ["default", "first-message-on-time", "startup-timeout"])
def test_live_ros1_dual_database_chain(tmp_path, monkeypatch, capsys, scenario):
    binary = Path(os.environ["ROBOTOPS_ROS1_FACTS_BIN"]).resolve(strict=True)
    fact_db = tmp_path / "ros-facts.db"
    config = Config(data_dir=tmp_path / "platform")
    store = Store(config.data_dir)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    master_port = local_port()
    socket_path = tmp_path / "facts.sock"
    env = {
        name: os.environ[name] for name in (
            "PATH", "LANG", "LC_ALL", "PYTHONPATH", "LD_LIBRARY_PATH", "CMAKE_PREFIX_PATH",
            "ROS_DISTRO", "ROS_VERSION", "ROS_PYTHON_VERSION", "ROS_ETC_DIR", "ROS_ROOT",
            "ROS_PACKAGE_PATH",
        ) if name in os.environ
    }
    env.update(
        ROS_MASTER_URI=f"http://127.0.0.1:{master_port}", ROS_IP="127.0.0.1",
        ROS_HOME=str(tmp_path / "ros-home"), ROS_LOG_DIR=str(tmp_path / "ros-logs"),
    )
    with ExitStack() as cleanup:
        def launch(command, name):
            output = cleanup.enter_context((tmp_path / (name + ".log")).open("w"))
            process = subprocess.Popen(
                command, env=env, stdout=output, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            cleanup.callback(stop_process, process)
            return process

        master = launch(["roscore", "-p", str(master_port)], "roscore")
        monkeypatch.setattr("robotops.ros_facts.DeepSeekClient", ScriptedClient)
        receiver = cleanup.enter_context(ThreadPoolExecutor(max_workers=1))
        task = receiver.submit(watch_facts, config, "camera", socket_path, once=True, max_model_calls=6)
        def release_receiver():
            if task.done() or not socket_path.is_socket():
                return
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
                sender.sendto(json.dumps({
                    "source_id": "b" * 32, "app_id": "camera", "topic": "/smoke/output",
                    "sequence": 1, "kind": "topic_silent", "observed_at_ms": 1700000003000,
                    "last_message_at_ms": 1700000000000, "silent_ms": 3000, "threshold_ms": 2000,
                }).encode(), str(socket_path))

        cleanup.callback(release_receiver)
        wait_until(socket_path.is_socket)
        code = """
import pathlib
import sys
import time

import rospy
from std_msgs.msg import String

root = pathlib.Path(sys.argv[1])
rospy.init_node("robotops_fact_fixture")
pub = rospy.Publisher("/smoke/output", String, queue_size=1, latch=True)
(root / "publisher-ready").touch()
while not rospy.is_shutdown():
    if not (root / "pause").exists():
        pub.publish("fixture output")
        if pub.get_num_connections():
            (root / "ready").touch()
    time.sleep(0.025)
"""
        pause = tmp_path / "pause"
        pause.touch()
        publisher = launch(["/usr/bin/python3", "-c", code, str(tmp_path)], "publisher")
        wait_until((tmp_path / "publisher-ready").exists)
        command = [str(binary), "camera", "/smoke/output", "500", str(socket_path), str(fact_db)]
        if scenario == "first-message-on-time":
            command += ["--startup-timeout-ms", "3000"]
            pause.unlink()
        if scenario == "startup-timeout":
            command += ["--startup-timeout-ms", "700"]
        if scenario == "default":
            contract = tmp_path / "contract.json"
            contract.write_text(json.dumps({
                "app_id": "camera", "topic_publishers": {"/smoke/output": "camera", "/offline": "other"},
            }))
            command[1:3] = ["--config", str(contract)]
            command += ["--topic", "/offline", "900", "--startup-timeout-ms", "4500"]
        collector = launch(command, "collector")

        if scenario == "default":
            sleep(0.6)
            assert not store.incidents()
            pause.unlink()
        if scenario != "startup-timeout":
            wait_until((tmp_path / "ready").exists)
            sleep(0.1)
            assert not store.incidents()
            pause.touch()

        assert task.result(timeout=10) == 0
        assert publisher.poll() is None and collector.poll() is None and master.poll() is None
        run = json.loads(capsys.readouterr().out)
        assert run["state"] == "COMPLETED"
        expected_kind = "topic_startup_timeout" if scenario == "startup-timeout" else "topic_silent"
        prompt, = (event for event in store.trace(run["id"]) if event["type"] == "prompt")
        assert prompt["skill"]["name"] == "ros1-topic-silence"
        evidence_id, = run["report"]["hypotheses"][0]["evidence_ids"]
        observation = store.read_evidence(run["id"], evidence_id)["raw"]["data"]
        assert not (store.root / "evidence" / f"{evidence_id}.json").exists()
        assert not socket_path.exists()
        sleep(0.6)
        assert len(store.incidents()) == 1

        with closing(sqlite3.connect(f"{fact_db.as_uri()}?mode=ro", uri=True)) as database:
            database.row_factory = sqlite3.Row
            source = database.execute("SELECT id, app, topic FROM source").fetchone()
            facts = database.execute("SELECT * FROM topic_silences WHERE topic='/smoke/output'").fetchall()
            fact, = facts
            if scenario == "startup-timeout":
                assert fact["last_message_at_ms"] is None and fact["threshold_ms"] == 700
            else:
                assert fact["last_message_at_ms"] > 0 and fact["threshold_ms"] == 500
            assert observation == {
                **dict(fact), "source_id": source["id"], "app_id": source["app"],
                "kind": expected_kind,
            }
            assert database.execute(
                "SELECT name FROM sqlite_master WHERE name='incidents'",
            ).fetchone() is None
        with store.connection() as database:
            assert database.execute(
                "SELECT name FROM sqlite_master WHERE name='topic_silences'",
            ).fetchone() is None
        if scenario == "default":
            wait_until(lambda: replay_facts(store, "camera", fact_db) == 1)
            pending, = store.queued_automatic_incidents("camera")
            second = store.incident(pending)["ros_fact"]
            assert second["topic"] == "/offline" and second["threshold_ms"] == 4500
            assert second["source_id"] == observation["source_id"] and second["sequence"] == 2

            # Two absent topics expire together. Failing the second INSERT must undo the first.
            batch = tmp_path / "batch.db"
            subprocess.run([str(binary), "--init-db", str(batch)], check=True, env=env, timeout=10)
            with closing(sqlite3.connect(batch)) as db, db:
                db.execute("""CREATE TRIGGER reject_second BEFORE INSERT ON topic_silences
                              WHEN NEW.topic='/b' BEGIN SELECT RAISE(ABORT, 'second insert'); END""")
            failed = launch([str(binary), "camera", "/a", "500", str(socket_path), str(batch),
                             "--startup-timeout-ms", "200", "--topic", "/b", "500"], "rollback")
            assert failed.wait(timeout=10) == 1
            assert "second insert" in (tmp_path / "rollback.log").read_text()
            with closing(sqlite3.connect(batch)) as db:
                assert db.execute("SELECT count(*) FROM topic_silences").fetchone()[0] == 0
        if scenario == "startup-timeout":
            pause.unlink()
            wait_until((tmp_path / "ready").exists)
            sleep(0.1)
            pause.touch()
            wait_until(lambda: replay_facts(store, "camera", fact_db) == 1)
            pending, = store.queued_automatic_incidents("camera")
            later = store.incident(pending)["ros_fact"]
            assert later["sequence"] == 2 and later["kind"] == "topic_silent"


@pytest.mark.skipif(
    not os.environ.get("ROBOTOPS_ROS1_FACTS_BIN"),
    reason="Requires a sourced ROS 1 Noetic environment",
)
@pytest.mark.parametrize("scenario", [
    "process-only", "retry-fails", "continuous", "intermittent", "latched-only", "wrong-topic",
    "operator-stop",
])
def test_live_ros1_required_node_exit_restarts_the_same_launch_once(tmp_path, scenario):
    package = tmp_path / "robotops_restart_fixture"
    package.mkdir()
    (package / "package.xml").write_text(
        '<package format="2"><name>robotops_restart_fixture</name><version>0.0.0</version>'
        '<description>RobotOps fixture</description><maintainer email="test@example.com">Test</maintainer>'
        '<license>MIT</license></package>'
    )
    node = package / "fixture.py"
    node.write_text(f"""#!/usr/bin/python3
from pathlib import Path
import sys
from time import monotonic, sleep

import rospy
from std_msgs.msg import String

scenario = {scenario!r}
marker = Path(sys.argv[1])
if scenario == "retry-fails" or not marker.exists():
    marker.touch()
    print("first launch fails", flush=True)
    sys.exit(17)

rospy.init_node("fixture")
topic = "/m4/other" if scenario == "wrong-topic" else "/m4/output"
publisher = rospy.Publisher(topic, String, queue_size=1, latch=scenario == "latched-only")
if scenario == "latched-only":
    publisher.publish("old")
    rospy.spin()
start = monotonic()
while not rospy.is_shutdown():
    if scenario in ("continuous", "wrong-topic", "operator-stop") or (
        scenario == "intermittent" and (monotonic() - start) % 1.0 < 0.2
    ):
        publisher.publish("fresh")
    sleep(0.025)
""")
    node.chmod(0o700)
    launch = package / "fixture.launch"
    launch.write_text(
        '<launch><node pkg="robotops_restart_fixture" type="fixture.py" name="fixture" '
        f'required="true" args="{tmp_path / "ran-once"}" /></launch>'
    )
    port = local_port()
    store = Store(tmp_path / "data")
    store.register(ApplicationContract(
        app_id="fixture", components=["process"], health={"max_output_silence_seconds": 0.4},
    ))
    verify = [] if scenario == "process-only" else [
        "--verify-topic", "/m4/output", "--ros-facts-bin", os.environ["ROBOTOPS_ROS1_FACTS_BIN"],
    ]
    env = {
        **os.environ, "ROBOTOPS_DATA_DIR": str(store.root), "ROS_IP": "127.0.0.1",
        "ROS_MASTER_URI": f"http://127.0.0.1:{port}", "ROS_HOME": str(tmp_path / "ros-home"),
        "ROS_LOG_DIR": str(tmp_path / "ros-logs"),
        "ROS_PACKAGE_PATH": os.pathsep.join((str(tmp_path), os.environ.get("ROS_PACKAGE_PATH", ""))),
    }
    env.pop("DEEPSEEK_API_KEY", None)
    env.pop("ROS_HOSTNAME", None)
    with ExitStack() as cleanup:
        for name, command in (
            ("roscore", ["roscore", "-p", str(port)]),
            ("runner", [
                sys.executable, "-m", "robotops.cli", "run", "--restart-on-exit", *verify, "fixture",
                "--", "roslaunch", "--wait", "--screen", str(launch),
            ]),
        ):
            log = cleanup.enter_context((tmp_path / f"{name}.log").open("w"))
            process = subprocess.Popen(
                command, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
            )
            cleanup.callback(stop_process, process)

        def receipt():
            assert process.poll() is None, (tmp_path / "runner.log").read_text()
            for row in store.incidents():
                event = store.incident(row["id"])
                if event.get("launch_restart", {}).get("state") == "STABLE":
                    return event
            return None

        if scenario == "retry-fails":
            assert process.wait(timeout=25) == 17, (tmp_path / "runner.log").read_text()
            events = [store.incident(row["id"]) for row in store.incidents()]
            original, = [event for event in events if "launch_restart" in event]
            assert original["state"] == "OPEN"
            assert original["launch_restart"]["state"] == "FAILED"
            acceptance = original["launch_restart"]["topic_acceptance"]
            assert acceptance["state"] == "FAILED"
            assert acceptance["reason"] == "launch_not_stable"
            assert len(events) == 2
        else:
            event = wait_until(receipt, timeout=25)
            assert event["state"] == "OPEN"
            assert event["execution_exit"]["exit_code"] == 17
            assert event["launch_restart"]["execution_id"] != event["execution_exit"]["execution_id"]
            assert any("first launch fails" in line for line in store.execution_logs(event["id"])["lines"])
            if scenario == "process-only":
                assert "topic_acceptance" not in event["launch_restart"]
            else:
                def completed():
                    acceptance = store.incident(event["id"])["launch_restart"]["topic_acceptance"]
                    return acceptance if acceptance["state"] != "PENDING" else None

                if scenario == "operator-stop":
                    assert event["launch_restart"]["topic_acceptance"]["state"] == "PENDING"
                    stop_process(process)
                acceptance = wait_until(completed, timeout=20)
                assert acceptance["topic"] == "/m4/output"
                assert acceptance["max_gap_ms"] == 400
                assert acceptance["checked_at"]
                if scenario == "operator-stop":
                    assert acceptance["state"] == "INTERRUPTED"
                    assert acceptance["reason"] == "operator_stop"
                else:
                    observation = acceptance["observation"]
                    if scenario == "continuous":
                        assert acceptance["state"] == "PASSED"
                        assert observation["publisher"] == "/fixture"
                        assert observation["window_messages"] > 1
                        assert observation["window_elapsed_ms"] >= acceptance["window_ms"]
                        assert observation["window_max_gap_ms"] <= acceptance["max_gap_ms"]
                    else:
                        assert acceptance["state"] == "FAILED"
                        if scenario == "intermittent":
                            assert acceptance["reason"] == "window_not_met"
                            assert observation["messages_observed"] > 1
                            assert observation["window_elapsed_ms"] < acceptance["window_ms"]
                        else:
                            assert acceptance["reason"] == "no_fresh_messages"
                            assert observation["messages_observed"] == 0
                current = store.incident(event["id"])
                assert current["launch_restart"]["state"] == "STABLE"
                assert current["state"] == ("RESOLVED" if scenario == "continuous" else "OPEN")
            stop_process(process)
            assert len(store.incidents()) == 1
        with store.connection() as db:
            assert db.execute("SELECT count(*) FROM executions").fetchone()[0] == 2
