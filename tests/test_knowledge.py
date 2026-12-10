"""
    知识页检索与草稿案例：只当假设、不参与检索、人工确认后才生效。
"""

import json

import pytest

from robotops.agent.client import ModelError
from robotops.agent.workflow import _validate_report
from robotops.knowledge import search_knowledge
from robotops.models import ApplicationContract, IncidentCreate
from robotops.retrieval import CaseLibrary
from robotops.storage import Store
from robotops.tools import ToolGateway


@pytest.fixture(autouse=True)
def knowledge_pages(monkeypatch):
    monkeypatch.setattr("robotops.knowledge._page_texts", lambda: [
        ("topic-startup-timeout", "# Topic 首条消息超时\n- 最后核对：2026-12-08"),
    ])


def test_search_knowledge_returns_page_with_source_and_date():
    result = search_knowledge("首条消息 超时", limit=3)
    assert result["kind"] == "knowledge"
    page = next(item for item in result["pages"] if item["page"] == "topic-startup-timeout")
    assert page["title"].startswith("Topic 首条消息超时")
    assert page["updated"] and page["updated"].startswith("2026-")
    assert page["excerpt"]


def test_search_knowledge_reports_an_empty_result():
    result = search_knowledge("完全不存在的关键词xyz", limit=3)
    assert result["pages"] == []
    assert "没有匹配" in result["note"]


@pytest.fixture
def runtime(tmp_path):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    incident = store.create_incident(IncidentCreate(app_id="camera", symptom="Topic 停发"))
    run_id = store.start_run(incident["id"], "fixture")
    return store, incident["id"], run_id


def test_gateway_reads_knowledge_as_non_confirmable_evidence(runtime):
    store, incident_id, run_id = runtime
    gateway = ToolGateway(store, None, run_id)

    result = gateway.execute("read_knowledge", {"query": "首条消息超时", "limit": 3})
    assert result["status"] == "ok"
    assert result["data"]["kind"] == "knowledge"
    saved = store.read_evidence(run_id, result["evidence_id"])
    assert saved["tool"] == "read_knowledge"

    report = {
        "status": "proposed",
        "summary": "知识页说明是发布者未登记。",
        "hypotheses": [{
            "cause": "发布者未登记", "assessment": "supported",
            "evidence_ids": [result["evidence_id"]],
        }],
        "recommended_action": {
            "kind": "collect_more_evidence", "reason": "核对登记",
            "evidence_ids": [result["evidence_id"]],
        },
        "unresolved_questions": [],
    }
    options = {
        "store": store, "run_id": run_id, "components": ["camera"],
        "visible_evidence": None, "required_evidence_id": None,
    }
    with pytest.raises(ModelError, match="live probe"):
        _validate_report(json.dumps(report, ensure_ascii=False), **options)


def test_draft_case_is_hidden_until_confirmed(runtime):
    store, incident_id, run_id = runtime
    contract = store.contract("camera")
    gateway = ToolGateway(store, None, run_id)

    result = gateway.execute("draft_case", {
        "title": "Topic 停发且节点不在册",
        "symptoms": "Topic 停发，rostopic hz 采不到速率",
        "root_cause": "发布节点退出且 launch 未重启",
        "resolution": "重启节点后速率恢复",
    })
    assert result["status"] == "ok"
    case_id = result["data"]["case_id"]
    assert result["data"]["state"] == "draft"

    library = CaseLibrary(store)
    assert library.search(contract, "Topic 停发") == []

    body = library.verify(case_id, valid_days=30)
    assert body["verified_at"] and body["valid_until"] and body["enabled"] is True
    hits = library.search(contract, "Topic 停发")
    assert [hit["id"] for hit in hits] == [case_id]
    combined = gateway.execute("read_knowledge", {"query": "Topic", "limit": 3})
    assert combined["data"]["pages"]
    assert [hit["id"] for hit in combined["data"]["cases"]] == [case_id]
