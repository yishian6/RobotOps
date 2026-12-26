import os
import subprocess
from unittest.mock import Mock

import pytest

from robotops.diagnostics import FileArgs, _directory, _text_page, inspect_files, read_root
from robotops.models import ApplicationContract
from robotops.observations import ObservationUnavailable
from robotops.probes import RosProbeObserver
from robotops.storage import Store
from robotops.tools import ToolGateway


def test_read_tools(tmp_path, monkeypatch):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="robot", components=["camera"],
                                       topic_publishers={"/image": "camera"}))
    incident = store.ingest_ros_fact("robot", {
        "source_id": "a" * 32, "sequence": 1, "app_id": "robot", "topic": "/result",
        "kind": "topic_silent", "silent_ms": 2000, "observed_at_ms": 3000,
        "last_message_at_ms": 1000, "threshold_ms": 2000,
    })
    run = store.start_run(incident, "fixture", automatic=True)
    gateway = ToolGateway(store, RosProbeObserver("robot", store.incident(incident)), run)
    with monkeypatch.context() as patch:
        command = Mock(return_value=subprocess.CompletedProcess([], 0, "x" * 5000, ""))
        patch.setattr("robotops.probes.subprocess.run", command)
        patch.setattr("robotops.diagnostics.shutil.which", lambda name, path: "/usr/bin/ip" if name == "ip" else None)
        for args in ({"check": "ip link"}, {"check": "links", "args": ["set"]}):
            assert gateway.execute("run_diagnostic", args)["status"] == "error"
        assert gateway.execute("run_diagnostic", {"check": "usb"})["status"] == "unavailable"
        result = gateway.execute("run_diagnostic", {"check": "links"})
        command.assert_called_once()
        assert command.call_args.args[0] == ["/usr/bin/ip", "-s", "link", "show"]
        assert command.call_args.kwargs["timeout"] == 3
        saved = store.read_evidence(run, result["evidence_id"])["raw"]["data"]
        assert saved["partial"] and len(saved["output"]) == 4096
        command.side_effect = subprocess.TimeoutExpired("ip", 3)
        assert gateway.execute("run_diagnostic", {"check": "routes"})["status"] == "unavailable"
    monkeypatch.delenv("ROBOTOPS_READ_ROOT", raising=False)
    assert gateway.execute("inspect_files", {})["status"] == "unavailable"
    monkeypatch.setattr("robotops.diagnostics.shutil.which", lambda name, path: "/usr/bin/" + name)
    monkeypatch.setattr("robotops.diagnostics.run_command", lambda argv, **kw: "GPU 0")
    gpu = gateway.execute("inspect_system", {"category": "gpu"})
    assert store.read_evidence(run, gpu["evidence_id"])["raw"]["data"]["csv"] == "GPU 0"
    monkeypatch.setattr("robotops.tools.run_command", lambda argv, **kw: "/image" if argv[-1] == "list" else argv[-1])
    assert gateway.execute("inspect_ros_topic", {"list_topics": True})["data"] == {"topics": ["/image"], "partial": False}
    assert gateway.execute("inspect_ros_topic", {"topic": "/image"})["data"]["registration"] == "/image"
    assert gateway.execute("inspect_ros_topic", {"topic": "--help"})["status"] == "error"
    monkeypatch.setattr("robotops.probes.run_command", lambda argv, **kw: "average rate: 30.0")
    assert gateway.execute("query_metrics", {"topic": "/image"})["data"]["component"] == "camera"
    assert RosProbeObserver("robot", {"ros_fact": {"topic": "/image"}}).sample_chain(
        store.contract("robot"), 0.2)["component"] == "camera"
    assert gateway.execute("query_metrics", {"topic": "/other"})["status"] == "unavailable"
    monkeypatch.setenv("ROBOTOPS_LOG_ROOTS", str(tmp_path))
    logs = tmp_path / "robot"
    logs.mkdir()
    for name in ("camera.log", "other.log"):
        (logs / name).write_text(name)
    assert gateway.execute("search_logs", {"filename": "camera"})["data"]["files_scanned"] == 1


def test_text_page():
    raw = b"fps: 10\npassword: xyz\nfps: 30"
    assert _text_page(raw, FileArgs())["rows"][1]["text"] == "[redacted]"
    assert _text_page(raw, FileArgs(keyword="fps", limit=1))["next_line"] == 3
    assert _text_page(b"x" * 301, FileArgs())["partial"]


def test_file_scope(tmp_path, monkeypatch):
    monkeypatch.setenv("ROBOTOPS_READ_ROOT", str(tmp_path))
    root = tmp_path / "robot"
    root.mkdir()
    assert read_root("robot") == root
    assert read_root("..") is None and read_root(str(root)) is None
    for name in ("camera.yaml", "secret.txt", ".env", "program.bin"):
        (root / name).touch()
    (root / "copy.yaml").hardlink_to(root / "secret.txt")
    assert _directory(root, 20)["entries"] == ["camera.yaml"]
    for path in ("../app.yaml", "/etc/passwd", "secret.txt", "a/../../app.yaml"):
        with pytest.raises(ObservationUnavailable):
            inspect_files("robot", FileArgs(path=path))


@pytest.mark.skipif(not hasattr(os, "O_PATH"), reason="Linux directory descriptors")
def test_published_files(tmp_path, monkeypatch):
    monkeypatch.setenv("ROBOTOPS_READ_ROOT", str(tmp_path))
    root = tmp_path / "robot"
    root.mkdir()
    (root / "app.yaml").write_text("fps: 10")
    (root / "link").symlink_to(tmp_path)
    (root / "alias.yaml").symlink_to(root / "app.yaml")
    (tmp_path / "outside.yaml").touch()
    (root / "copy.yaml").hardlink_to(tmp_path / "outside.yaml")
    os.mkfifo(root / "pipe.txt")
    assert inspect_files("robot", FileArgs())["entries"] == ["app.yaml"]
    assert inspect_files("robot", FileArgs(path="app.yaml"))["rows"][0]["text"] == "fps: 10"
    for path in ("link/robot/app.yaml", "alias.yaml", "copy.yaml", "pipe.txt"):
        with pytest.raises((ObservationUnavailable, OSError)):
            inspect_files("robot", FileArgs(path=path))
