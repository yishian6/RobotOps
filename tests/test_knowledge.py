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
    assert not gateway.execute("read_knowledge", {"query": "Topic"})["data"]["cases"]
    combined = gateway.execute("read_knowledge", {"query": "Topic", "include_cases": True})
    assert combined["data"]["pages"]
    assert [hit["id"] for hit in combined["data"]["cases"]] == [case_id]


def test_knowledge_ranks_matched_guidance_before_generic_title(monkeypatch):
    monkeypatch.setattr("robotops.knowledge._page_texts", lambda: [
        ("generic", "# 相机\n检查输入"),
        ("return", "# 相机重新接入\n- **来源**：仅供追溯\n设备返回 device_returned 先检查业务输出"),
    ])
    page, = search_knowledge("相机 device_returned", limit=1)["pages"]
    assert page["page"] == "return"
    assert "先检查业务输出" in page["excerpt"]
    assert not search_knowledge("仅供追溯")["pages"]


def test_returned_device_uses_wiki_then_only_matching_unique_cases(tmp_path, monkeypatch):
    store = Store(tmp_path)
    store.register(ApplicationContract(app_id="camera", components=["camera"]))
    store.start_execution("camera", "fixture")
    incident = store.record_runtime_event("fixture", 0, {
        "kind": "device_returned", "device": "camera", "symptom": "设备重接",
    })
    gateway = ToolGateway(store, None, store.start_run(incident, "fixture"))
    library = CaseLibrary(store)
    monkeypatch.setattr("robotops.knowledge._page_texts", lambda: [
        ("exit", "# 相机\n- **适用事件**：execution_exit\n设备打开失败"),
        ("return", "# 相机\n- **适用事件**：device_returned\n核对设备输出"),
    ])
    for reason in ("通道断开", "通道断开", "连接超时", "供电恢复"):
        result = gateway.execute("draft_case", {
            "title": "相机设备重接", "symptoms": "采集器未出帧", "root_cause": reason, "resolution": "复核输出",
        })
        case = library.verify(result["data"]["case_id"])
        assert case["fault_kind"] == "device_returned"

    from robotops.retrieval import CaseCreate
    for kind in ("execution_exit", None):
        library.add(CaseCreate(
            app_id="camera", app_version="1", components=["camera"], fault_kind=kind,
            title="相机设备重接", symptoms="采集器未出帧", root_cause="错误类型", resolution="不应出现",
            source_uri="fixture:exit", verified_at=case["verified_at"],
        ))

    with monkeypatch.context() as patch:
        patch.setattr(CaseLibrary, "search", lambda *a, **kw: pytest.fail("Wiki 命中不应查案例"))
        result = gateway.execute("read_knowledge", {"query": "相机"})["data"]
        assert [p["page"] for p in result["pages"]] == ["return"]
        assert not result["cases"]
    for query in ({"query": "未出帧"}, {"query": "相机", "include_cases": True, "limit": 10}):
        cases = gateway.execute("read_knowledge", query)["data"]["cases"]
        assert len(cases) == len({row["root_cause"] for row in cases}) == 2
        assert all(row["fault_kind"] == "device_returned" for row in cases)
    assert gateway.execute("read_knowledge", {"query": "相机", "fault_kind": "execution_exit"})["status"] == "error"
