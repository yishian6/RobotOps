"""ROS 1 真实进程 + 自动调查 + 登记动作与业务验收。"""

import json
import os
import signal
import socket
import subprocess
import sys
import time

import pytest

from robotops.agent.graph import DEFAULT_MAX_MODEL_CALLS
from robotops.config import Config
from robotops.models import ApplicationContract
from robotops.ros_facts import watch_facts
from robotops.storage import Store


@pytest.mark.skipif(os.environ.get("ROS_DISTRO") != "noetic", reason="Requires sourced ROS 1 Noetic")
def test_ros_exit_agent_selects_registered_recovery(tmp_path, monkeypatch):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    for key, value in {
        "ROS_MASTER_URI": f"http://127.0.0.1:{port}", "ROS_IP": "127.0.0.1",
        "ROS_HOME": str(tmp_path / "ros"), "ROS_LOG_DIR": str(tmp_path / "logs"),
        "ROS_PACKAGE_PATH": str(tmp_path) + os.pathsep + os.environ.get("ROS_PACKAGE_PATH", ""),
    }.items():
        monkeypatch.setenv(key, value)
    package = tmp_path / "robotops_recovery_fixture"
    package.mkdir()
    (tmp_path / "logs").mkdir()
    (package / "package.xml").write_text(
        '<package format="2"><name>robotops_recovery_fixture</name><version>0.0.0</version>'
        '<description>test</description><maintainer email="test@example.com">test</maintainer>'
        '<license>MIT</license></package>'
    )
    node = package / "node.py"
    node.write_text("""#!/usr/bin/python3
import pathlib, sys, time
import rospy
from std_msgs.msg import String
flag = pathlib.Path(sys.argv[1])
if not flag.exists():
    flag.touch()
    print('transient startup failure; restart is available', flush=True)
    sys.exit(17)
rospy.init_node('robotops_agent_recovery_fixture')
publisher = rospy.Publisher('/robotops_agent_recovery/output', String, queue_size=1)
while not rospy.is_shutdown():
    publisher.publish('healthy')
    time.sleep(0.05)
""")
    node.chmod(0o700)
    launch = package / "fixture.launch"
    launch.write_text(
        '<launch><node pkg="robotops_recovery_fixture" type="node.py" name="fixture" '
        f'required="true" args="{tmp_path / "first"}" /></launch>'
    )
    start = tmp_path / "restart.py"
    start.write_text(
        "import pathlib, subprocess, sys\n"
        "out = open(sys.argv[2], 'w')\n"
        "p = subprocess.Popen(['/opt/ros/noetic/bin/roslaunch', '--wait', '--screen', sys.argv[1]], "
        "stdout=out, stderr=subprocess.STDOUT, start_new_session=True)\n"
        "pathlib.Path(sys.argv[3]).write_text(str(p.pid))\n"
    )
    verify = tmp_path / "verify.py"
    verify.write_text(
        "import subprocess,sys\n"
        "r=subprocess.run(['/opt/ros/noetic/bin/rostopic','echo','-n','1',"
        "'/robotops_agent_recovery/output'],capture_output=True,text=True,timeout=12)\n"
        "sys.exit(0 if r.returncode == 0 and 'healthy' in r.stdout else 1)\n"
    )
    pid_file = tmp_path / "restarted.pid"
    store = Store(tmp_path / "data")
    monkeypatch.setenv("ROBOTOPS_DATA_DIR", str(store.root))
    store.register(ApplicationContract.model_validate({
        "app_id": "camera", "components": ["camera"], "devices": {"camera": "/dev/null"},
        "recovery_actions": {"restart": {
            "target": "camera", "description": "重启受管 ROS 示例节点并检查恢复输出",
            "command": [sys.executable, str(start), str(launch), str(tmp_path / "restart.log"), str(pid_file)],
            "verify": [sys.executable, str(verify)], "timeout_seconds": 20,
        }},
    }))
    master = subprocess.Popen(["roscore", "-p", str(port)], stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, start_new_session=True)
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if subprocess.run(["rosnode", "list"], capture_output=True).returncode == 0:
                break
            time.sleep(0.2)
        else:
            pytest.fail("ROS master did not start")
        failed = subprocess.run(
            [sys.executable, "-m", "robotops.cli", "run", "camera", "--", "roslaunch", "--wait", "--screen", str(launch)],
            capture_output=True, text=True, timeout=30,
        )
        assert failed.returncode == 17, failed.stderr
        incident_id = next(row["id"] for row in store.incidents() if "execution_exit" in store.incident(row["id"]))

        def complete(messages, _tools):
            if messages[-1]["role"] != "tool":
                return {"message": {"role": "assistant", "tool_calls": [{"id": "log", "type": "function",
                    "function": {"name": "search_logs", "arguments": "{}"}}]}}
            evidence = json.loads(messages[-1]["content"])["evidence_id"]
            report = {"status": "proposed", "summary": "节点启动失败并退出",
                      "hypotheses": [{"cause": "启动日志报告暂时性失败", "assessment": "supported", "evidence_ids": [evidence]}],
                      "recommended_action": {"kind": "run_action", "action": "restart", "target": "camera",
                                             "reason": "尝试登记的重启动作", "evidence_ids": [evidence]}}
            return {"message": {"role": "assistant", "tool_calls": [{"id": "report", "type": "function",
                "function": {"name": "submit_report", "arguments": json.dumps(report)}}]}}

        config = Config(data_dir=store.root)
        if os.environ.get("ROBOTOPS_TEST_LIVE_MODEL"):
            config = Config.load()
        else:
            class FixtureModel:
                def __init__(self, _config):
                    pass

                def complete(self, messages, tools):
                    return complete(messages, tools)

            monkeypatch.setattr("robotops.ros_facts.DeepSeekClient", FixtureModel)
        assert watch_facts(config, "camera", tmp_path / "worker.sock", once=True,
                           max_model_calls=DEFAULT_MAX_MODEL_CALLS) == 0
        run = store.run(store.incident(incident_id)["automatic_run_id"])
        assert run["state"] == "COMPLETED", run
        prompt, = (event for event in store.trace(run["id"]) if event["type"] == "prompt")
        assert prompt["skill"]["name"] == "process-fault"
        incident = store.incident(incident_id)
        assert incident["action_receipt"]["state"] == "PASSED", incident
        assert incident["state"] == "RESOLVED"
    finally:
        if pid_file.exists():
            try:
                os.killpg(int(pid_file.read_text()), signal.SIGTERM)
            except ProcessLookupError:
                pass
        if master.poll() is None:
            os.killpg(master.pid, signal.SIGTERM)
            master.wait(timeout=10)
