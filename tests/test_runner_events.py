"""Runner 多次故障、事件关联和旧数据库升级。"""

import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from robotops.storage import Store


def test_console_rearms_after_resolution_and_retains_first_capture(tmp_path):
    store = Store(tmp_path)
    store.start_execution("camera", "exec")
    first = store.record_console_error("exec", "ERROR", 12)
    with ThreadPoolExecutor(max_workers=4) as pool:
        events = list(pool.map(lambda end: store.record_console_error("exec", "ERROR", end), range(13, 21)))
    assert set(events) == {first}
    detail = store.incident(first)["console_event"]
    assert detail["occurrences"] == 9 and detail["latest_offset"] == 20
    assert detail["log_offset"] == 12
    run = store.start_run(first, "fixture", automatic=True)
    store.finish_run(run, report={"status": "proposed"}, recovery_verified=True)
    second = store.record_console_error("exec", "ERROR", 80)
    assert first != second
    assert store.queued_automatic_incidents("camera") == [second]
    assert store.incident(second)["console_event"]["occurrences"] == 1


def test_exit_joins_only_unclaimed_matching_console_event(tmp_path):
    store = Store(tmp_path)
    store.start_execution("camera", "exec")
    first = store.record_console_error("exec", "ERROR", 15)
    assert store.record_execution_exit("exec", "camera", 17, 15) == first
    assert store.queued_automatic_incidents("camera") == [first]
    event = store.incident(first)
    assert event["execution_exit"]["exit_code"] == 17 and event["console_event"]["pattern"] == "ERROR"
    assert store.record_execution_exit("exec", "another", 19, 15) != first
    store.start_execution("camera", "other")
    claimed = store.record_console_error("other", "ERROR", 15)
    store.start_run(claimed, "fixture", automatic=True)
    assert store.record_execution_exit("other", "camera", 17, 15) != claimed


def test_upgrade_old_console_table_preserves_history(tmp_path):
    store = Store(tmp_path)
    store.start_execution("camera", "exec")
    first = store.record_console_error("exec", "ERROR", 12)
    with sqlite3.connect(tmp_path / "runtime.db") as db:
        db.execute("DROP TABLE IF EXISTS runner_events")
        db.execute("CREATE TABLE IF NOT EXISTS console_events (incident_id TEXT PRIMARY KEY, execution_id TEXT, "
                   "pattern TEXT, log_offset INTEGER, UNIQUE(execution_id,pattern))")
        db.execute("INSERT OR IGNORE INTO console_events VALUES (?, 'exec', 'ERROR', 12)", (first,))
    upgraded = Store(tmp_path)
    assert upgraded.incident(first)["console_event"]["occurrences"] == 1
    assert upgraded.record_console_error("exec", "ERROR", 18) == first
    assert Store(tmp_path).incident(first)["console_event"]["occurrences"] == 2


def test_device_watch_only_reports_present_to_missing_transitions(tmp_path):
    from robotops.runner import RuntimeWatch

    node = tmp_path / "video0"
    watch = RuntimeWatch({"devices": {"camera": str(node)}, "health": {"max_output_silence_seconds": 2}}, 0)
    assert watch.poll(0) == []
    for now in (1, 4):
        node.touch()
        returned = watch.poll(now)
        if now == 1:
            assert not returned
        else:
            assert [item["kind"] for item in returned] == ["device_returned"]
            assert returned[0]["inode"] == node.stat().st_ino
        node.unlink()
        event, = watch.poll(now + 1)
        assert event["kind"] == "device_lost" and event["device"] == "camera"
        assert watch.poll(now + 2) == []


def test_progress_stall_rearms_only_after_progress(tmp_path):
    from robotops.runner import RuntimeWatch

    signal = tmp_path / "frame"
    watch = RuntimeWatch({"progress_file": str(signal), "health": {"max_output_silence_seconds": 2}}, 0)
    assert watch.poll(1) == []
    assert watch.poll(2)[0]["kind"] == "progress_stalled"
    assert watch.poll(20) == []
    signal.touch()
    assert watch.poll(21) == []
    assert watch.poll(22) == []
    assert watch.poll(23)[0]["mtime_ns"] == signal.stat().st_mtime_ns


@pytest.mark.parametrize("mode", ["observe", "repair", "resumed", "unverified"])
def test_live_silent_process_triggers_worker_without_logs(tmp_path, monkeypatch, mode):
    import json
    import os
    import subprocess
    import sys
    from time import monotonic, sleep

    from robotops.config import Config
    from robotops.models import ApplicationContract
    from robotops.ros_facts import watch_facts

    store = Store(tmp_path)
    progress = tmp_path / "frame"
    marker = tmp_path / "repaired"
    output = tmp_path / "output"
    action = {
        "description": "恢复测试输出", "target": "camera",
        "command": [sys.executable, "-c", "import pathlib,sys; pathlib.Path(sys.argv[1]).touch()", str(marker)],
        "verify": [sys.executable, "-c", """
import pathlib, sys, time
output = pathlib.Path(sys.argv[1])
before = output.stat().st_mtime_ns if output.exists() else None
for _ in range(20):
    time.sleep(0.05)
    if output.exists() and before is not None and output.stat().st_mtime_ns != before:
        sys.exit(0)
    if output.exists():
        before = output.stat().st_mtime_ns
sys.exit(1)
""", str(output)],
    }
    store.register(ApplicationContract(
        recovery_actions={} if mode == "observe" else {"resume": action},
        app_id="camera", components=["camera"], progress_file=str(progress),
        health={"max_output_silence_seconds": 0.6},
    ))

    class Model:
        def __init__(self, config):
            pass

        def complete(self, messages, tools):
            if messages[-1]["role"] != "tool":
                assert "progress_stalled" in messages[1]["content"]
                assert "inspect_execution" in {tool["function"]["name"] for tool in tools}
                return {"message": {"role": "assistant", "tool_calls": [{
                    "id": "probe", "type": "function",
                    "function": {"name": "inspect_execution", "arguments": '{"sample_seconds":0.1}'},
                }]}}
            observation = json.loads(messages[-1]["content"])
            assert observation["data"]["process"]["alive"] is True
            assert observation["data"]["progress"]["updated_since_event"] is False
            if mode != "observe":
                if mode in ("resumed", "unverified"):
                    # 调查结束到执行动作之间，业务原子替换进度文件，保留相同修改时间。
                    replacement = tmp_path / "next"
                    replacement.touch()
                    stamp = progress.stat().st_mtime_ns
                    os.utime(replacement, ns=(stamp, stamp))
                    replacement.replace(progress)
                    if mode == "resumed":
                        (tmp_path / "resumed").touch()
                evidence = [observation["evidence_id"]]
                report = {
                    "status": "proposed", "summary": "业务进度停滞",
                    "hypotheses": [{"cause": "进程存活但进度停滞", "assessment": "supported", "evidence_ids": evidence}],
                    "recommended_action": {"kind": "run_action", "action": "resume", "target": "camera",
                                           "reason": "恢复输出", "evidence_ids": evidence},
                }
                return {"message": {"role": "assistant", "tool_calls": [{
                    "id": "report", "type": "function",
                    "function": {"name": "submit_report", "arguments": json.dumps(report)},
                }]}}
            return {"message": {"role": "assistant", "content": json.dumps({
                "status": "needs_human", "summary": "业务进度未更新，进程仍在",
                "recommended_action": {"kind": "collect_more_evidence", "reason": "检查输入",
                                       "evidence_ids": [observation["evidence_id"]]},
            })}}

    monkeypatch.setattr("robotops.ros_facts.DeepSeekClient", Model)
    runner = subprocess.Popen([
        sys.executable, "-m", "robotops.cli", "run", "camera", "--", sys.executable, "-c",
        """
import pathlib, sys, time
root = pathlib.Path(sys.argv[1])
frame = root / "frame"
frame.touch()
for _ in range(600):
    time.sleep(0.05)
    if (root / "repaired").exists() or (root / "resumed").exists():
        frame.touch()
        (root / "output").touch()
""", str(tmp_path),
    ], env={**os.environ, "ROBOTOPS_DATA_DIR": str(tmp_path)})
    try:
        deadline = monotonic() + 10
        while not store.incidents() and monotonic() < deadline:
            sleep(0.05)
        event, = store.incidents()
        assert store.incident(event["id"])["runtime_event"]["kind"] == "progress_stalled"
        assert store.execution_logs(event["id"])["lines"] == []
        assert watch_facts(Config(data_dir=tmp_path), "camera", tmp_path / "watch.sock",
                           once=True, max_model_calls=4) == 0
        assert store.incident(event["id"])["automatic_task_state"] == "COMPLETED"
        assert event["id"] not in store.queued_automatic_incidents("camera")
        if mode != "unverified":
            assert len(store.incidents()) == 1
        assert marker.exists() == (mode == "repair")
        if mode != "observe":
            detail = store.incident(event["id"])
            assert detail["state"] == ("NEEDS_HUMAN" if mode == "unverified" else "RESOLVED")
            assert detail["action_receipt"]["state"] == ("BLOCKED" if mode == "unverified" else "PASSED")
    finally:
        runner.terminate()
        runner.wait(timeout=10)
