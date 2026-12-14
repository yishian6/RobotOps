import os

import pytest
from pydantic import ValidationError

from robotops.agent.skills import load_incident_skill
from robotops.models import ApplicationContract, IncidentCreate
from robotops.storage import Store
from robotops.tools import ToolGateway, _device_users


def test_registered_device_probe_is_scoped_and_reports_missing(tmp_path):
    store = Store(tmp_path)
    store.register(ApplicationContract(
        app_id="camera", components=["camera"],
        devices={"known": "/dev/null", "missing": "/dev/robotops-nonexistent-test"},
    ))
    incident = store.create_incident(IncidentCreate(app_id="camera", symptom="设备打开失败"))
    run_id = store.start_run(incident["id"], "fixture")
    gateway = ToolGateway(store, None, run_id)
    assert gateway.execute("inspect_devices", {"path": "/etc/passwd"})["status"] == "error"
    with open("/dev/null", "rb"):
        result = gateway.execute("inspect_devices", {})
        known = result["data"]["devices"]["known"]
        assert known["character_device"] is True
        assert len(known["in_use_by"]) <= 5
        assert any(user["pid"] == os.getpid() for user in _device_users(["/dev/null"], limit=100000)["/dev/null"])
    assert result["data"]["devices"]["missing"]["exists"] is False
    assert "不可见" in result["data"]["note"]
    assert store.read_evidence(run_id, result["evidence_id"])["tool"] == "inspect_devices"
    with pytest.raises(ValidationError):
        ApplicationContract(app_id="camera", components=["camera"], devices={"bad": "/dev/../etc/passwd"})


def test_process_skill_selected_only_for_runner_events():
    assert load_incident_skill({"execution_exit": {}})[1]["name"] == "process-fault"
    assert load_incident_skill({"console_event": {}})[1]["name"] == "process-fault"
    assert load_incident_skill({}) is None


def test_probe_without_configured_devices_is_unavailable(tmp_path):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    incident = store.create_incident(IncidentCreate(app_id="camera", symptom="设备打开失败"))
    run_id = store.start_run(incident["id"], "fixture")
    assert ToolGateway(store, None, run_id).execute("inspect_devices", {})["status"] == "unavailable"
