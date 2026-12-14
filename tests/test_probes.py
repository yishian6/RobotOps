"""
    命令行探针：执行约束、输出截断、采样解析，以及工具网关的接线。
"""

import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest

from robotops.models import ApplicationContract
from robotops.observations import ObservationUnavailable
from robotops.probes import (
    RosProbeObserver,
    discover_log_files,
    parse_average_rate,
    probe_observer,
    run_command,
)
from robotops.ros_facts import RosFact
from robotops.storage import Store
from robotops.tools import ToolGateway


def test_run_command_truncates_output():
    output = run_command([sys.executable, "-c", "print('x' * 100)"], max_bytes=10)
    assert output == "x" * 10


def test_run_command_reports_a_missing_binary():
    with pytest.raises(ObservationUnavailable, match="command not found"):
        run_command(["robotops-test-missing-binary"])


def test_run_command_can_return_partial_output_after_timeout():
    output = run_command(
        [sys.executable, "-c",
         "import time; print('average rate: 4.5', flush=True); time.sleep(5)"],
        timeout=0.5, allow_partial=True,
    )
    assert parse_average_rate(output) == 4.5


def test_run_command_reports_a_timeout_without_partial_output():
    with pytest.raises(ObservationUnavailable, match="timed out"):
        run_command([sys.executable, "-c", "import time; time.sleep(5)"], timeout=0.2)


@pytest.fixture
def topic_fact():
    return RosFact.model_validate({
        "source_id": "a" * 32, "app_id": "camera", "topic": "/smoke/output",
        "sequence": 1, "kind": "topic_silent", "observed_at_ms": 1700000003000,
        "last_message_at_ms": 1700000000000, "silent_ms": 3000, "threshold_ms": 2000,
    }).model_dump()


def _completed(argv, stdout):
    return subprocess.CompletedProcess(argv, 0, stdout, "")


def test_ros_probe_observer_reads_nodes_rate_parameters_and_project_logs(
    monkeypatch, tmp_path, topic_fact,
):
    project = tmp_path / "project"
    (project / "camera" / "logs").mkdir(parents=True)
    (project / "camera" / "logs" / "camera.log").write_text(
        "[INFO] camera: warmup done\n[ERROR] camera: calibration failed\n", encoding="utf-8",
    )
    (project / "camera" / "node_modules").mkdir()
    (project / "camera" / "node_modules" / "skip.log").write_text("[ERROR] ignored\n", encoding="utf-8")
    monkeypatch.setenv("ROBOTOPS_LOG_ROOTS", str(project))
    calls = []

    def fake_run(argv, **_kwargs):
        calls.append(argv)
        if argv[:2] == ["rosnode", "list"]:
            return _completed(argv, "/camera_node\n/robot_state_publisher\n")
        if argv[:2] == ["rostopic", "hz"]:
            return _completed(argv, "average rate: 19.9\n")
        if argv[:2] == ["rosparam", "list"]:
            return _completed(argv, "/camera/fps\n/robot_description\n")
        raise AssertionError(f"unexpected command: {argv}")

    monkeypatch.setattr("robotops.probes.subprocess.run", fake_run)
    observer = RosProbeObserver("camera", {"ros_fact": {"topic": "/smoke/output"}})

    assert observer.inspect_process()["nodes"] == ["/camera_node", "/robot_state_publisher"]
    metrics = observer.query_metrics(0.2)
    assert metrics["topic"] == "/smoke/output"
    assert metrics["average_rate_hz"] == 19.9
    parameters = observer.get_recent_config_changes()
    assert parameters["parameters"] == ["/camera/fps", "/robot_description"]

    logs = observer.search_logs("calibration", 10, None)
    assert logs["source"] == "project_log_files"
    assert logs["roots"] == [str(project / "camera")]
    assert logs["files_scanned"] == 1
    assert [row["text"] for row in logs["rows"]] == ["[ERROR] camera: calibration failed"]
    assert logs["rows"][0]["file"].endswith("logs/camera.log")
    assert logs["since_applied"] is False
    assert all(argv[0] != "tail" for argv in calls)


def test_log_discovery_skips_build_directories_and_applies_since(tmp_path):
    project = tmp_path / "project"
    (project / "build").mkdir(parents=True)
    (project / "build" / "old.log").write_text("calibration failed\n", encoding="utf-8")
    (project / "camera.log").write_text("calibration failed\n", encoding="utf-8")

    visible = discover_log_files([project], None)
    assert [path.name for path in visible] == ["camera.log"]

    future = datetime.now(timezone.utc) + timedelta(hours=1)
    assert discover_log_files([project], future) == []


def test_search_logs_does_not_fall_back_to_global_logs(monkeypatch, tmp_path):
    monkeypatch.setenv("ROBOTOPS_LOG_ROOTS", str(tmp_path))
    other = tmp_path / "other"
    other.mkdir()
    (other / "camera.log").write_text("calibration failed")
    observer = RosProbeObserver("camera", {"ros_fact": {"topic": "/smoke/output"}})
    with pytest.raises(ObservationUnavailable, match="No log directory"):
        observer.search_logs("calibration", 10, None)
    (tmp_path / "camera").mkdir()
    (tmp_path / "camera" / "linked.log").symlink_to(other / "camera.log")
    assert observer.search_logs("calibration", 10, None)["rows"] == []


def test_query_metrics_marks_a_missing_rate_as_unknown(monkeypatch):
    def fake_run(argv, **_kwargs):
        assert argv[:3] == ["rostopic", "hz", "/smoke/output"]
        return _completed(argv, "subscribed to [/smoke/output]\nno new messages\n")

    monkeypatch.setattr("robotops.probes.subprocess.run", fake_run)
    observer = RosProbeObserver("camera", {"ros_fact": {"topic": "/smoke/output"}})
    metrics = observer.query_metrics(0.2)
    assert metrics["average_rate_hz"] is None
    assert "不等于速率为 0" in metrics["note"]


def test_ros_probe_observer_reads_node_info_and_parameter_values(monkeypatch):
    def fake_run(argv, **_kwargs):
        if argv[:2] == ["rosnode", "info"]:
            assert argv == ["rosnode", "info", "/camera_node"]
            return _completed(argv, "Node [/camera_node]\nPid: 4242\nSubscribers: [/encoder]\n")
        if argv[:2] == ["rosparam", "get"]:
            if argv[2] == "/camera/fps":
                return _completed(argv, "15.0\n")
            return subprocess.CompletedProcess(argv, 1, "", "ERROR: parameter not set")
        raise AssertionError(f"unexpected command: {argv}")

    monkeypatch.setattr("robotops.probes.subprocess.run", fake_run)
    observer = RosProbeObserver("camera", {"ros_fact": {"topic": "/smoke/output"}})
    info = observer.node_info("/camera_node")
    assert info["pid"] == 4242
    assert "Pid: 4242" in info["connections"]
    values = observer.parameter_values(["/camera/fps", "/camera/missing"])
    assert values["values"]["/camera/fps"].strip() == "15.0"
    assert "parameter not set" in values["values"]["/camera/missing"]["error"]


def test_gateway_passes_node_and_parameter_arguments(monkeypatch, tmp_path, topic_fact):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    incident_id = store.ingest_ros_fact("camera", topic_fact)
    run_id = store.start_run(incident_id, "fixture", automatic=True)

    def fake_run(argv, **_kwargs):
        if argv[:2] == ["rosnode", "info"]:
            return _completed(argv, "Node [/camera_node]\nPid: 7\n")
        if argv[:2] == ["rosparam", "get"]:
            return _completed(argv, "20\n")
        return _completed(argv, "")

    monkeypatch.setattr("robotops.probes.subprocess.run", fake_run)
    incident = store.incident(incident_id)
    gateway = ToolGateway(store, probe_observer("camera", incident), run_id)

    process = gateway.execute("inspect_process", {"node": "/camera_node"})
    assert process["status"] == "ok" and process["data"]["pid"] == 7
    params = gateway.execute("get_recent_config_changes", {"names": ["/camera/fps"]})
    assert params["status"] == "ok"
    assert params["data"]["values"]["/camera/fps"].strip() == "20"


def test_probe_observer_requires_a_topic_observation():
    assert probe_observer("camera", {"ros_fact": None}) is None
    assert probe_observer("camera", {}) is None


def test_gateway_runs_ros_probes_and_saves_evidence(monkeypatch, tmp_path, topic_fact):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    incident_id = store.ingest_ros_fact("camera", topic_fact)
    run_id = store.start_run(incident_id, "fixture", automatic=True)

    def fake_run(argv, **_kwargs):
        if argv[:2] == ["rostopic", "hz"]:
            return _completed(argv, "average rate: 12.5\n")
        raise AssertionError(f"unexpected command: {argv}")

    monkeypatch.setattr("robotops.probes.subprocess.run", fake_run)
    incident = store.incident(incident_id)
    gateway = ToolGateway(store, probe_observer("camera", incident), run_id)

    result = gateway.execute("query_metrics", {"sample_seconds": 0.2})
    assert result["status"] == "ok"
    assert result["data"]["average_rate_hz"] == 12.5
    saved = store.read_evidence(run_id, result["evidence_id"])
    assert saved["tool"] == "query_metrics"
    assert saved["raw"]["data"]["topic"] == "/smoke/output"


def test_gateway_reports_unavailable_when_the_command_fails(monkeypatch, tmp_path, topic_fact):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    incident_id = store.ingest_ros_fact("camera", topic_fact)
    run_id = store.start_run(incident_id, "fixture", automatic=True)

    def fake_run(argv, **_kwargs):
        return subprocess.CompletedProcess(argv, 1, "", "ERROR: Unable to communicate with master!")

    monkeypatch.setattr("robotops.probes.subprocess.run", fake_run)
    incident = store.incident(incident_id)
    gateway = ToolGateway(store, probe_observer("camera", incident), run_id)

    result = gateway.execute("inspect_process", {})
    assert result["status"] == "unavailable"
    assert "Unable to communicate" in result["error"]
    assert store.read_evidence(run_id, result["evidence_id"])["raw"]["status"] == "unavailable"
