"""
    覆盖一次命令启动到 Agent 证据的正常入口，全程用本地模型替身。
"""

import json
import os
import subprocess
import sys
from time import monotonic, sleep

from fastapi.testclient import TestClient

from robotops.agent.workflow import investigate
from robotops.api import create_app
from robotops.config import Config
from robotops.observations import process_info
from robotops.runner import MAX_SCAN_LINE_BYTES, ConsoleScanner, normalize_error_patterns
from robotops.storage import Store
from robotops.tools import ToolGateway


def test_process_info_reports_threads_and_open_fds():
    info = process_info(os.getpid())
    assert info["alive"] is True
    assert info["threads"] >= 1
    assert isinstance(info["open_fds"], int)


def test_inspect_execution_samples_the_running_command(tmp_path):
    env = {**os.environ, "ROBOTOPS_DATA_DIR": str(tmp_path)}
    command = [
        sys.executable, "-m", "robotops.cli", "run", "--error-pattern", "ERROR", "camera",
        "--", sys.executable, "-c", "import time; print('ERROR camera'); time.sleep(20)",
    ]
    runner = subprocess.Popen(command, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        store = Store(tmp_path)
        deadline = monotonic() + 8
        while not (incidents := store.incidents()) and monotonic() < deadline:
            sleep(0.05)
        incident, = incidents
        run_id = store.start_run(incident["id"], "fixture")
        gateway = ToolGateway(store, None, run_id)
        result = gateway.execute("inspect_execution", {"sample_seconds": 0.1})
        assert result["status"] == "ok", result
        data = result["data"]
        assert data["process"]["alive"] is True
        assert data["process"]["pid"] != runner.pid
        assert data["activity"]["window_seconds"] >= 0.1
        assert data["activity"]["console_bytes"] == 0
    finally:
        runner.terminate()
        runner.wait(timeout=10)


def test_topic_acceptance_closes_only_the_original_incident(tmp_path):
    store = Store(tmp_path)
    store.start_execution("camera", "old-execution")
    original = store.record_execution_exit("old-execution", "roslaunch", 17, 0)
    other = store.record_execution_exit("old-execution", "another-node", 19, 0)
    store.start_execution(
        "camera", "new-execution", restart_of=original,
        topic_acceptance={"state": "PENDING", "topic": "/camera/output"},
    )
    run = store.start_run(original, "fixture")
    passed = {"state": "PASSED", "topic": "/camera/output"}
    store.finish_topic_acceptance("new-execution", passed)
    assert store.incident(original)["launch_restart"]["topic_acceptance"]["state"] == "PENDING"

    store.finish_launch_restart("new-execution", "STABLE")
    assert store.incident(original)["state"] == "INVESTIGATING"
    store.finish_topic_acceptance("new-execution", passed)
    store.finish_topic_acceptance("new-execution", {"state": "FAILED"})
    event = store.incident(original)
    assert event["state"] == "RESOLVED"
    assert event["launch_restart"]["topic_acceptance"]["state"] == "PASSED"
    assert store.incident(other)["state"] == "OPEN"

    store.finish_run(run, error="A late investigation failed")
    follow_up = store.start_run(original, "fixture")
    assert store.incident(original)["state"] == "RESOLVED"
    store.finish_run(follow_up, report={"status": "proposed"})
    assert store.run(follow_up)["state"] == "COMPLETED"
    assert store.incident(original)["state"] == "RESOLVED"


def test_console_exit_is_available_to_investigation(tmp_path):
    """
        验证终端输出、退出事件和调查报告引用同一次运行，正常退出不新建事件。

        Args:
            tmp_path: 隔离本次运行的 SQLite 和日志目录。

        Returns:
            None: CLI、查询 API 和调查工具共用同一份故障日志。
    """
    env = {**os.environ, "ROBOTOPS_DATA_DIR": str(tmp_path)}
    env.pop("DEEPSEEK_API_KEY", None)
    command = [sys.executable, "-m", "robotops.cli", "run", "my-worker", "--", sys.executable]
    failure = subprocess.run(
        [*command, "-c", 'import sys; print("sensor absent", file=sys.stderr); sys.exit(17)'],
        env=env, capture_output=True, text=True, timeout=10,
    )
    success = subprocess.run(
        [*command, "-c", 'print("next run")'],
        env=env, capture_output=True, text=True, timeout=10,
    )
    assert failure.returncode == 17 and "sensor absent" in failure.stdout
    assert success.returncode == 0 and "next run" in success.stdout
    store = Store(tmp_path)
    event, = store.incidents()
    incident_id = event["id"]
    assert incident_id in failure.stderr

    def complete(messages, _tools):
        """
            先找错误日志，再用这份证据提交结论。

            Args:
                messages: 本轮装配后的真实调查消息。
                _tools: 当前工具定义，此测试只验证输出的完整链路。

            Returns:
                dict: 模型工具调用或结构化报告的替身响应。
        """
        if messages[-1]["role"] != "tool":
            return {"message": {"role": "assistant", "tool_calls": [{
                "id": "log-1", "type": "function",
                "function": {"name": "search_logs", "arguments": '{"keyword":"SENSOR"}'},
            }]}}
        evidence = json.loads(messages[-1]["content"])
        assert evidence["data"]["lines"] == ["sensor absent"]
        return {"message": {"role": "assistant", "content": json.dumps({
            "status": "proposed", "summary": "程序报告传感器不可用",
            "hypotheses": [{
                "cause": "退出前报告 sensor absent", "assessment": "supported",
                "evidence_ids": [evidence["evidence_id"]],
            }],
            "recommended_action": {"kind": "manual_review", "reason": "核对传感器"},
        })}}

    with TestClient(create_app(Config(data_dir=tmp_path))) as client:
        assert client.get(f"/incidents/{incident_id}").json()["execution_exit"]["exit_code"] == 17
        log = client.get(f"/incidents/{incident_id}/logs").json()
        assert log["lines"] == ["sensor absent"]
        run = investigate(client.app.state.store, None, incident_id, complete, "fixture")
        assert run["state"] == "COMPLETED", run
        evidence_id = run["report"]["hypotheses"][0]["evidence_ids"][0]
        original = client.get(f"/runs/{run['id']}/evidence/{evidence_id}").json()
        assert original["raw"]["data"] == log


def test_console_scanner_matches_case_and_partial_lines():
    """
    验证扫描器按行、忽略大小写、跨数据块匹配，同一行只报告一次。

    Returns:
        None: 分块输入、重复命中与未完成末行均符合预期。
    """
    scanner = ConsoleScanner(("calibration failed",))
    first = b"normal output\ncalibra"
    second = b"tion FAILED\ncalibration failed\n"
    assert scanner.feed(first, len(first)) == []
    assert scanner.feed(second, len(first + second)) == [
        ("calibration failed", len(first + b"tion FAILED\n")),
        ("calibration failed", len(first + second)),
    ]
    assert scanner.finish() == []
    assert ConsoleScanner(()).feed(second, len(second)) == []
    assert normalize_error_patterns(["x", "X", "y"]) == ("x", "y")
    tail = ConsoleScanner(("fatal",))
    final_line = b"fatal without newline"
    assert tail.feed(final_line, len(final_line)) == []
    assert tail.finish() == [("fatal", len(final_line))]

    long_line = ConsoleScanner(("标定失败",))
    message = "标定失败\n".encode()
    prefix = b"x" * MAX_SCAN_LINE_BYTES + message[:4]
    assert long_line.feed(prefix, len(prefix)) == []
    assert long_line.feed(message[4:], len(prefix) + len(message) - 4) == [
        ("标定失败", MAX_SCAN_LINE_BYTES + len(message)),
    ]


def test_console_error_creates_one_incident_with_retrievable_log(tmp_path):
    """
    验证命中控制台错误后只建一条事件，日志和 API 都能回查同一执行实例。

    Args:
        tmp_path: 隔离本次命令的 SQLite、证据和日志目录。

    Returns:
        None: 重复错误、正常输出和第二次启动的事件数量符合预期。
    """
    env = {**os.environ, "ROBOTOPS_DATA_DIR": str(tmp_path)}
    env.pop("DEEPSEEK_API_KEY", None)
    command = [
        sys.executable, "-m", "robotops.cli", "run",
        "--error-pattern", "calibration failed", "camera", "--", sys.executable,
    ]
    failing = subprocess.run(
        [*command, "-c", (
            'import sys; sys.stderr.write("normal\\nCalibration FAILED\\n" '
            '"calibration failed again\\n" + "normal output\\n" * 200); '
            'sys.stderr.flush()'
        )],
        env=env, capture_output=True, text=True, timeout=10,
    )
    assert failing.returncode == 0
    store = Store(tmp_path)
    event, = store.incidents()
    incident_id = event["id"]
    assert incident_id in failing.stderr
    assert event["source"] == "detector"
    assert event["state"] == "OPEN"
    assert store.incident(incident_id)["console_event"]["pattern"] == "calibration failed"
    assert store.incident(incident_id)["console_event"]["occurrences"] == 2
    logs = store.execution_logs(incident_id)
    assert logs["pattern"] == "calibration failed"
    assert logs["lines"] == ["normal", "Calibration FAILED"]
    assert "不能用于判断事件后的日志" in logs["note"]
    assert store.incident(incident_id)["console_event"]["log_offset"] == len(
        b"normal\nCalibration FAILED\n"
    )

    def complete(messages, _tools):
        """
            先查控制台错误日志，再基于该证据提交报告。

            Args:
                messages: 本轮装配后的调查消息。
                _tools: 当前工具定义；本测试只验证控制台日志进入证据链。

            Returns:
                dict: 工具调用或结构化报告的替身响应。
        """
        if messages[-1]["role"] != "tool":
            return {"message": {"role": "assistant", "tool_calls": [{
                "id": "log-1", "type": "function",
                "function": {"name": "search_logs", "arguments": '{"keyword":"calibration"}'},
            }]}}
        evidence = json.loads(messages[-1]["content"])
        assert any("calibration" in line.lower() for line in evidence["data"]["lines"])
        return {"message": {"role": "assistant", "content": json.dumps({
            "status": "proposed",
            "summary": "控制台报告校准失败",
            "hypotheses": [{
                "cause": "校准错误已出现在当前执行日志中",
                "assessment": "supported",
                "evidence_ids": [evidence["evidence_id"]],
            }],
            "recommended_action": {"kind": "manual_review", "reason": "检查校准配置"},
        })}}

    with TestClient(create_app(Config(data_dir=tmp_path))) as client:
        detail = client.get(f"/incidents/{incident_id}").json()
        assert detail["console_event"]["pattern"] == "calibration failed"
        assert client.get(f"/incidents/{incident_id}/logs?limit=1").json()["lines"] == [
            "Calibration FAILED",
        ]
        run = investigate(client.app.state.store, None, incident_id, complete, "fixture")
        assert run["state"] == "COMPLETED", run
        evidence_id = run["report"]["hypotheses"][0]["evidence_ids"][0]
        assert client.get(f"/runs/{run['id']}/evidence/{evidence_id}").json()["raw"]["data"][
            "lines"
        ]

    normal = subprocess.run(
        [*command, "-c", 'print("calibration ok")'],
        env=env, capture_output=True, text=True, timeout=10,
    )
    assert normal.returncode == 0
    assert len(store.incidents()) == 1

    second = subprocess.run(
        [*command, "-c", 'print("calibration failed", end="", flush=True)'],
        env=env, capture_output=True, text=True, timeout=10,
    )
    assert second.returncode == 0
    assert len(store.incidents()) == 2
