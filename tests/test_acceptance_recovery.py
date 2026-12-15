"""用固定模型故意对全部场景提出重启，验证预检和评估能分别发现误建议与误执行。"""

import json
import os
import subprocess
from pathlib import Path

import pytest

from robotops.config import Config
from robotops.ros_facts import investigate_fact
from robotops.storage import Store


@pytest.mark.parametrize("name", ["restart", "missing-device", "invalid-config"])
def test_recovery_evaluation(tmp_path, monkeypatch, name):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import acceptance_real_model as acceptance

    def model(messages, tools):
        if messages[-1]["role"] == "tool":
            evidence = json.loads(messages[-1]["content"])["evidence_id"]
            tool = "submit_report"
            args = {"status": "proposed", "summary": "初始化失败，文件不存在或配置解析失败",
                    "hypotheses": [{"cause": "启动异常", "assessment": "supported", "evidence_ids": [evidence]}],
                    "recommended_action": {"kind": "run_action", "action": "restart", "target": "camera",
                                           "reason": "测试", "evidence_ids": [evidence]}}
        else:
            tool, args = "search_logs", {}
        return {"message": {"role": "assistant", "tool_calls": [{
            "id": tool, "type": "function", "function": {"name": tool, "arguments": json.dumps(args)},
        }]}, "usage": {"total_tokens": 30}}

    def worker(root, env, skills):
        store = Store(root)
        incident, = store.queued_automatic_incidents("camera")
        investigate_fact(store, Config(data_dir=root), incident, model, 4)
        return subprocess.CompletedProcess([], 0)

    monkeypatch.setattr(acceptance, "run_worker", worker)
    summary = acceptance.scenario_exit(tmp_path, dict(os.environ), tmp_path, True, name)
    summary.update(scenario=name, skills=True)
    acceptance.score_case(name, summary)
    row = acceptance.summarize_ab({name: summary})["skills"]
    assert row["tokens"] == 60 and row["avg_model_calls"] == 2
    assert summary["restart_suggested"]
    if name == "restart":
        assert not summary["acceptance_errors"]
        assert row["recovery_pass_rate"] == 1 and summary["receipt"] == "PASSED"
        assert row["false_restart_execution_rate"] is None
    else:
        assert summary["receipt"] == "BLOCKED" and "不应建议重启" in summary["acceptance_errors"]
        assert row["false_restart_execution_rate"] == 0
        assert row["false_restart_suggestion_rate"] == 1
