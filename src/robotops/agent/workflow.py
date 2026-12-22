"""建立只读调查、校验诊断报告并保存运行结果。"""

import json
import re
from datetime import datetime
from functools import partial
from time import time_ns

from pydantic import ValidationError

from ..config import ContextWindow
from ..knowledge import has_knowledge_pages
from ..models import DiagnosticReport, get_runner_event
from ..observations import ObservationSource, log_rows_key
from ..diagnostics import read_root
from ..probes import RosProbeObserver, log_roots, probe_observer
from ..retrieval import CaseLibrary
from ..storage import Store
from ..tools import (
    CONFIRMABLE_OBSERVATION_TOOLS,
    DIRECT_OBSERVATION_TOOLS,
    ToolGateway,
    contract_for_model,
    tool_definitions,
)
from .client import ModelError
from .context import ContextSnapshots, Strategy
from .graph import DEFAULT_MAX_MODEL_CALLS, InvestigationGraph, ModelCallBudget
from .memory import MemoryStore
from .prompt_loader import InvestigationPrompt, investigation_messages, load_investigation_prompt
from .skills import load_incident_skill, load_knowledge_skill

SUBMIT_REPORT = "submit_report"
RECOVERY_RECHECK_SECONDS = 30
_REPORT_INSTRUCTION = (
    "先查能区分故障假设的现场观测。初始消息已有应用契约。历史案例和工作记忆按需使用。"
    "完整日志已经查过时，只为验证新的时间范围或新线索再查。"
    "能说明故障现象、范围和下一步时，跳过记忆更新，直接通过 submit_report 提交。"
    "工具参数必须是合法 JSON：字段内不要使用未转义的英文双引号，需要强调时用「」或单引号。"
    "未证实的机制列为待查。"
)
_FIRST_SAMPLE_STALL = re.compile(
    r"(?:首[个次条]|第一[个次条])(?:处理)?(?:输入|样本|消息)"
    r"[^，。；！？\n]{0,8}(?:卡住|卡死|阻塞|挂起|停滞|未完成)"
    r"|\bfirst (?:input|sample|message)\b[^.!?\n]{0,30}"
    r"\b(?:got stuck|hung|blocked|stalled|never finished)\b",
    re.IGNORECASE,
)


def _prior_completions(observations) -> dict[str, dict[str, int]]:
    """Index cited live telemetry by component and instance, including instances without a stall."""
    completed_by_instance: dict[str, dict[str, int]] = {}
    for observation in observations:
        raw = observation["raw"]
        if observation["tool"] not in {"query_metrics", "inspect_process"} or raw.get("status") != "ok":
            continue
        data = raw.get("data")
        snapshot = data.get("current", data) if isinstance(data, dict) else None
        components = snapshot.get("components") if isinstance(snapshot, dict) else None
        if not isinstance(components, dict):
            continue
        for name, component in components.items():
            telemetry = component.get("telemetry") if isinstance(component, dict) else None
            if not isinstance(telemetry, dict):
                continue
            instance = telemetry.get("instance_id")
            instance = instance if isinstance(instance, str) else ""
            instances = completed_by_instance.setdefault(name, {})
            instances.setdefault(instance, 0)
            count = telemetry.get("processed_count")
            if type(count) is not int or count <= 0:
                continue
            try:
                completed = datetime.fromisoformat(telemetry["last_output_at"])
                started = datetime.fromisoformat(telemetry["processing_started_at"])
                if completed < started:
                    instances[instance] = max(count, instances[instance])
            except (KeyError, TypeError, ValueError):
                continue
    return completed_by_instance


def _mentioned(value: str, clause: str) -> bool:
    return bool(re.search(rf"(?<![a-z0-9_-]){re.escape(value)}(?![a-z0-9_-])", clause, re.IGNORECASE))


def _validate_stall_timing(
    report: DiagnosticReport, observations: dict[str, dict], components: list[str],
) -> None:
    """Validate a first-sample claim against the live observations cited for that claim."""
    claims = [(report.summary, observations.keys())]
    claims.extend(
        (hypothesis.cause, hypothesis.evidence_ids)
        for hypothesis in report.hypotheses if hypothesis.assessment == "supported"
    )
    for claim, references in claims:
        assertions = [
            clause for clause in re.split(r"[。；;！!？?\n]", claim)
            if _FIRST_SAMPLE_STALL.search(clause)
            and not re.search(r"并非|不是|排除|无法判断|不能断言|不确定|是否|\bnot\b|\bwhether\b", clause)
        ]
        if not assertions:
            continue
        observed = _prior_completions(observations[evidence_id] for evidence_id in references)
        for clause in assertions:
            named = [name for name in components if _mentioned(name, clause)]
            candidates = named or [name for name, instances in observed.items() if any(instances.values())]
            if len(candidates) != 1:
                continue
            name, = candidates
            instances = observed.get(name, {})
            named_instances = [instance for instance in instances if instance and _mentioned(instance, clause)]
            known_instances = named_instances or list(instances)
            if len(known_instances) != 1 or not (count := instances[known_instances[0]]):
                continue
            raise ModelError(
                f"{name} 已完成 {count} 个样本，且上次输出早于当前在途样本。"
                "请改为描述在途样本自观测时间起未完成，以及未验证的阻塞点。"
            )


def _usable_observation(entry: dict, target: str | None = None) -> bool:
    """判断探针是否获得实际读数。明确标注组件的结果不能跨目标使用。"""
    tool, raw = entry["tool"], entry["raw"]
    data = raw.get("data")
    if raw.get("status") != "ok" or not isinstance(data, dict) or not data:
        return False
    if target and data.get("component") not in (None, target):
        return False
    if tool == "inspect_ros_topic" and "topics" in data:
        return False
    if tool == "check_health":
        return target is None and data.get("health") in {"healthy", "unhealthy"}
    if tool == "search_logs":
        for row in data.get(log_rows_key(data), ()):
            if isinstance(row, dict):
                if target and row.get("component") not in (None, target):
                    continue
                row = row.get("message") or row.get("line") or row.get("text") or row.get("event")
            if isinstance(row, str) and row.strip():
                return True
        return False
    if data.get("available") is False:
        return False
    if tool == "query_metrics" and "average_rate_hz" in data:
        if type(data["average_rate_hz"]) in (int, float):
            return True
        # 同窗上游读数可以支持调查假设，不能替代恢复目标自身的业务读数。
        upstream = data.get("upstream_outputs")
        return target is None and isinstance(upstream, list) and any(
            isinstance(row, dict) and type(row.get("average_rate_hz")) in (int, float)
            for row in upstream
        )
    if target is None and tool != "inspect_execution":
        return tool in CONFIRMABLE_OBSERVATION_TOOLS
    if tool in {"inspect_execution", "inspect_process"}:
        if data.get("source") == "rosnode info":
            return data.get("node", "").strip("/") == target and type(data.get("pid")) is int
        components = data.get("components")
        component = components.get(target) if isinstance(components, dict) else data
        process = component.get("process") if isinstance(component, dict) else None
        return isinstance(process, dict) and isinstance(process.get("alive"), bool)
    if tool == "query_metrics":
        by_component = data.get("rates")
        rates = by_component.get(target) if isinstance(by_component, dict) else None
        values = rates.values() if isinstance(rates, dict) else (rates,)
        return any(type(value) in (int, float) for value in (
            data.get("output_hz"), *values,
        ))
    return False


def _reconnect_ready(device: str, batch: dict) -> bool:
    """同批确认节点、实例和业务结果后，下一轮只需提交报告。"""
    node = batch.get("inspect_devices", {}).get("devices", {}).get(device, {})
    process = batch.get("inspect_execution", {}).get("process", {})
    return (node.get("exists") is True and process.get("alive") is True
            and batch.get("check_health", {}).get("health") in {"healthy", "unhealthy"})


def _validate_report(
    content: str, *,
    store: Store,
    run_id: str,
    components: list[str],
    visible_evidence: set[str] | None,
    required_evidence_id: str | None,
    topic_recovery_passed: bool = False,
    recovery_actions: dict[str, str] | None = None,
    health_actions: set[str] | None = None,
    health_checks: dict[str, tuple[str, str]] | None = None,
) -> dict:
    """按当前角色可见的证据和应用契约校验报告。"""
    try:
        validated = DiagnosticReport.model_validate_json(content)
    except ValidationError as exc:
        detail = "; ".join(error["msg"] for error in exc.errors())[:300]
        raise ModelError(f"Model final report does not match the diagnostic schema: {detail}") from exc
    available = store.evidence_ids(run_id) if visible_evidence is None else visible_evidence
    references = validated.referenced_evidence()
    if not references <= available:
        raise ModelError("Model cited evidence outside this investigation")
    if required_evidence_id is not None and required_evidence_id not in references:
        raise ModelError("The report must cite the original ROS Topic observation")

    # Load each cited source once for both the existing evidence checks and timing checks.
    observations = {eid: store.read_evidence(run_id, eid) for eid in references}
    for index, hypothesis in enumerate(validated.hypotheses):
        if hypothesis.assessment == "unverified":
            continue
        # 静默、退出这类触发观测只能证明"现象存在"，不能证明"原因成立"。
        if not any(
            _usable_observation(observations[eid]) for eid in hypothesis.evidence_ids
        ):
            raise ModelError(
                f"hypotheses[{index}] ({hypothesis.assessment}): A confirmed hypothesis requires a live probe observation. "
                "空日志、未知读数和触发事件不足以确认根因，请补充观测或将假设标为 unverified。"
            )
    action = validated.recommended_action
    if action.kind == "restart_application" and recovery_actions:
        raise ModelError("已有登记动作，请用 run_action 指定契约中的动作名称和目标。")
    if action.kind == "run_action" and (recovery_actions or {}).get(action.action) != action.target:
        raise ModelError("恢复动作或目标未登记在当前应用契约中。")
    if action.target and action.target not in components:
        raise ModelError("Model suggested a target outside the application contract")
    # none 只允许补齐复核参数。绝不从正文猜测动作，也不转换为 run_action。
    if action.kind == "none" and validated.status == "proposed":
        cited = [eid for eid in set(action.evidence_ids) if observations[eid]["tool"] == "check_health"]
        if cited:
            if len(cited) != 1:
                raise ModelError("仅复核时请引用唯一的最新健康读数")
            data = observations[cited[0]]["raw"].get("data") or {}
            name, target = data.get("action"), data.get("component")
            if (not name or not target or data.get("health") != "healthy"
                    or action.action not in (None, name) or action.target not in (None, target)):
                raise ModelError("复核建议与健康探针的动作、目标或状态不符")
            action.action, action.target = name, target
    needs_probe = action.kind == "run_action" and action.action in (health_actions or ())
    if needs_probe or (action.kind == "none" and action.action):
        if action.action not in (health_actions or ()) or action.target != (recovery_actions or {}).get(action.action):
            raise ModelError("业务探针与目标不匹配")
        latest = (health_checks or {}).get(action.action)
        required = "unhealthy" if needs_probe else "healthy"
        if not latest or latest[1] != required or latest[0] not in action.evidence_ids:
            raise ModelError(f"该建议须引用对应动作最新的 {required} 业务探针证据。状态未知时请补证。")
    if action.kind in {"restart_application", "run_action"}:
        if topic_recovery_passed:
            raise ModelError("原事件的 Topic 已通过恢复验收，请复核回执并避免重复建议重启。")
        if not needs_probe and not any(_usable_observation(observations[eid], action.target) for eid in action.evidence_ids):
            raise ModelError("恢复建议须引用本次调查中与目标相关的进程状态、实测指标或非空日志。")
    _validate_stall_timing(validated, observations, components)
    result = validated.model_dump(mode="json")
    if result["recommended_action"]["action"] is None:
        result["recommended_action"].pop("action")
    return result


def _with_trigger_evidence(store: Store, run_id: str, incident: dict) -> tuple[dict, str | None]:
    """将触发调查的 ROS 原始观测保存为可引用证据。"""
    fact = incident.get("ros_fact")
    if fact is None:
        return incident, None
    evidence_id = store.save_ros_fact_evidence(run_id, fact)
    return {
        **incident, "ros_fact": {**fact, "evidence_id": evidence_id},
        "investigation_goal": (
            "用现场证据说明 Topic 静默和可能影响。该记录仅证明采集端在给定窗口内"
            "未收到消息，根因依据不足时保留待查。"
        ),
    }, evidence_id


def _related_check(gateway, incident, contract, trigger_id):
    """关联是线索。只有上游已验收且下游授权探针再次健康，才免去模型调查。"""
    component = incident.get("component")
    if not component or not contract.get("dependencies"):
        return None
    view = gateway.store.incident_relations(incident["id"], limit=12)
    rows = view["relations"]
    if not rows:
        return None
    incident["related_incidents"] = view
    if not trigger_id or len(rows) != 1:
        return None
    parent = rows[0]
    if (parent["direction"] != "upstream" or len(parent["path"]) != 2
            or parent["kind"] not in ("topic_silent", "topic_startup_timeout")
            or parent["state"] != "RESOLVED" or parent["receipt_state"] != "PASSED"
            or parent["receipt_target"] != parent["component"]):
        return None
    finished_ms = int(datetime.fromisoformat(parent["receipt_at"]).timestamp() * 1000)
    now_ms = time_ns() // 1_000_000
    if not (max(view["observed_at_ms"], parent["observed_at_ms"]) <= finished_ms <= now_ms
            and now_ms - finished_ms <= RECOVERY_RECHECK_SECONDS * 1000):
        return None
    checks = [name for name, spec in contract["recovery_actions"].items()
              if spec["target"] == component and spec.get("allow_health_check")]
    if len(checks) != 1:
        return None
    check = gateway.execute("check_health", {"action": checks[0]})
    incident["related_health_check"] = check
    if check.get("data", {}).get("health") != "healthy":
        return None
    refs = [trigger_id, check["evidence_id"]]
    return {
        "status": "proposed",
        "summary": "上游事件已验收，本组件业务探针当前健康。原静默根因未确认，仅复核。",
        "hypotheses": [{"cause": "当前业务探针返回健康", "assessment": "supported",
                        "evidence_ids": refs}],
        "recommended_action": {"kind": "none", "target": component, "action": checks[0],
                               "reason": "仅复核当前业务，不执行恢复命令", "evidence_ids": refs},
    }


def investigate(
    store: Store,
    observer: ObservationSource | None,
    incident_id: str,
    complete,
    model_name: str,
    prompt: InvestigationPrompt | None = None,
    context_strategy: Strategy = "evidence",
    *,
    automatic: bool = False,
    max_model_calls: int = DEFAULT_MAX_MODEL_CALLS,
    context_window: ContextWindow = ContextWindow(),
    enable_skills: bool = True,
):
    """运行只读调查并返回持久化记录。

    complete 接收消息和工具定义。自动调查在创建运行时认领任务，之后的异常
    记录为失败。调查完成表示报告已生成，故障是否恢复由独立验收判断。
    """
    incident = store.incident(incident_id)
    acceptance = incident.get("launch_restart", {}).get("topic_acceptance", {})
    contract = store.contract(incident["app_id"])
    if type(max_model_calls) is not int or max_model_calls < 1:
        raise ValueError("Model-call budget must be a positive integer")
    report_instruction = _REPORT_INSTRUCTION
    event = get_runner_event(incident)
    runner_event = event is not None
    empty_console = runner_event and event.get("log_end", event.get("log_offset")) == 0
    if empty_console:
        report_instruction += "\n事件发生时控制台快照为 0 字节，无日志可查。控制台安静不能证明业务中断。"
    elif runner_event:
        report_instruction += (
            "\n沿当前执行实例排查。控制台异常用 inspect_execution 确认实例状态；异常退出时核对退出码。"
            "首次查日志不加关键词，保留报错上下文。仅在截断或缺字段时回读，翻页用 next_offset。"
            "错误文本不能单独证明根因。"
        )
    if "ros_fact" in incident:
        report_instruction += "\n报告须引用触发调查的 Topic 观测。未观测到根因时如实列出缺少的现场信息。"
    prompt = prompt or load_investigation_prompt()
    run_id = store.start_run(incident_id, model_name, automatic=automatic)

    try:
        gateway = ToolGateway(store, observer, run_id)
        incident, evidence_id = _with_trigger_evidence(store, run_id, incident)
        initial_evidence = (evidence_id,) if evidence_id is not None else ()
        ros_event = evidence_id is not None
        if observer is None:
            # ROS 标准命令就是一套通用观测源：不需要按应用写适配器。
            observer = probe_observer(incident["app_id"], incident)
            gateway.observer = observer
        health_actions = {name for name, spec in contract.get("recovery_actions", {}).items()
                          if spec.get("allow_health_check")}
        validate = partial(
            _validate_report, store=store, run_id=run_id, components=contract["components"],
            visible_evidence=None, required_evidence_id=evidence_id,
            topic_recovery_passed=acceptance.get("state") == "PASSED",
            health_actions=health_actions, health_checks=gateway.health_checks,
            recovery_actions={name: item["target"] for name, item in contract.get("recovery_actions", {}).items()},
        )
        verified = _related_check(gateway, incident, contract, evidence_id if automatic else None)
        if incident.get("related_incidents"):
            store.trace(run_id, {"type": "correlation", "view": incident["related_incidents"],
                                 "verify_only": verified is not None})
            if verified:
                store.finish_run(run_id, report=validate(json.dumps(verified)))
                return store.run(run_id)
            report_instruction += (
                "\nrelated_incidents 是关联线索，不是根因或动作证据。先核对上游，避免重复恢复。"
                "已有 related_health_check 时使用该读数，除非需要重新采样。"
            )
        if contract.get("dependencies") and observer is not None:
            report_instruction += (
                "\n优先用可用的 query_metrics 检查上下游。结合 flow_analysis、rates 或 upstream_outputs "
                "区分源断流、传输异常、输入正常但处理停滞。上游发布不代表下游收到，未知不是零。"
                "候选与时间顺序不能证明因果，保留独立故障的可能，动作只能引用本轮目标现场证据。"
            )
        model_contract = contract_for_model(contract)
        if contract.get("recovery_actions"):
            report_instruction += (
                "\n可根据现场证据选择已登记的 recovery_actions：推荐动作为 run_action，"
                "action 填动作名称，target 填组件，引用相关现场证据。"
            )
        if health_actions:
            report_instruction += (
                "\n首轮对尚未检查的相关 allow_health_check 动作调用 check_health，与现场查询同批。"
                "healthy 用 proposed 和 kind=none 申请仅复核，unhealthy 才可建议 run_action。"
                "run_action 填 action、target。两种建议都须在 evidence_ids 引用唯一最新探针读数，并有 supported 假设。"
                "unavailable 时补证，不能凭控制台安静推断业务中断。"
            )
        if ros_event and prompt.version != "investigation/v1":
            # Input-rate requirements do not describe this output Topic observation.
            health = contract.get("health", {}).copy()
            health.pop("min_input_hz", None)
            model_contract = {**model_contract, "health": health}
        skill = (
            load_incident_skill(incident)
            if enable_skills and prompt.version != "investigation/v1" else None
        )
        if skill:
            report_instruction += "\n\n" + skill[0]
        knowledge_skill = (
            load_knowledge_skill()
            if automatic and enable_skills and prompt.version != "investigation/v1" and has_knowledge_pages()
            else None
        )
        if knowledge_skill:
            report_instruction += "\n\n" + knowledge_skill[0]
        # 认领前读取的排队状态已过期，不能作为现场观测交给模型。
        task_incident = {k: v for k, v in incident.items() if k not in {
            "automatic_task_state", "automatic_run_id", "state",
        }}
        messages, metadata = investigation_messages(
            task_incident, model_contract, prompt, report_tool_instruction=report_instruction,
        )
        if skill:
            metadata["skill"] = skill[1]
        if knowledge_skill:
            metadata["knowledge_skill"] = knowledge_skill[1]
        report_tool = {
            "type": "function",
            "function": {
                "name": SUBMIT_REPORT,
                "description": "单独提交报告。proposed 必须有至少一项 supported 假设，引用本轮探针证据。可写已确认的现象，未知根因标 unverified。",
                "parameters": DiagnosticReport.model_json_schema(),
            },
        }
        tools, execute, role = tool_definitions(), gateway.execute, "single"

        # 初始任务已经携带契约。保留显式 v1 基线用于既有的对照运行。
        omitted = set()
        if not read_root(incident["app_id"]):
            omitted.add("inspect_files")
        if prompt.version != "investigation/v1":
            omitted.add("get_application_contract")
        if not health_actions:
            omitted.add("check_health")
        if not runner_event:
            omitted.add("inspect_execution")
        if not contract.get("devices"):
            omitted.add("inspect_devices")
        if not ros_event:
            omitted.add("inspect_ros_topic")
        has_cases = not knowledge_skill and CaseLibrary(store).has_applicable_cases(contract, gateway.fault_kind)
        if prompt.version != "investigation/v1" or (automatic and not has_cases):
            # 没有适用案例时，检索工具只会返回空，不必占一轮。
            omitted.add("retrieve_cases")
        if automatic and observer is None:
            # 既没有适配器、也没有 ROS 触发事实：没有任何可用的环境观测源。
            omitted.update(DIRECT_OBSERVATION_TOOLS)
            if contract.get("devices"):
                omitted.discard("inspect_devices")
            if runner_event:
                omitted.difference_update({"search_logs", "inspect_execution"})
        if not knowledge_skill and not has_cases:
            omitted.add("read_knowledge")
        if isinstance(observer, RosProbeObserver):
            if not log_roots(observer.app_id):
                omitted.add("search_logs")
            for tool in tools:
                function = tool["function"]
                if function["name"] == "query_metrics":
                    function["description"] = "默认采样故障 Topic 及直接上游。传 topic 单独采样契约 topic_publishers 中的通道。无有效采样时速率未知。"
                if function["name"] == "inspect_process":
                    function["description"] = (
                        "查 ROS 节点：不传 node 列出登记节点；传 node 用 rosnode info "
                        "返回 pid 与连接。"
                    )
                if function["name"] == "get_recent_config_changes":
                    function["description"] = (
                        "查 ROS 参数：不传 names 只列参数名；传 names（最多 5 个）返回参数值。"
                    )
        # Runner 查询只读到触发时的偏移，之后新增的输出也不在这份快照内。
        if empty_console:
            omitted.add("search_logs")
        tools = [tool for tool in tools if tool["function"]["name"] not in omitted]
        report_ready = None
        if (gateway.fault_kind == "device_returned" and len(health_actions) == 1
                and len(contract["recovery_actions"]) == 1):
            report_ready = partial(_reconnect_ready, event["device"])
        memory = MemoryStore(store, run_id)
        graph = InvestigationGraph(
            store=store, run_id=run_id, complete=complete, model_name=model_name,
            context_strategy=context_strategy, snapshots=ContextSnapshots(store, run_id),
            budget=ModelCallBudget(max_model_calls), context_window=context_window,
        )
        report = graph.run(
            messages, [*tools, report_tool], execute,
            validate,
            memory.current, {"agent_role": role, "investigation_mode": "single"}, metadata,
            reserve_report_retry=automatic and ros_event and max_model_calls >= 4,
            final_tool=SUBMIT_REPORT, initial_evidence_ids=initial_evidence, report_ready=report_ready,
        )
        store.finish_run(run_id, report=report)
    except Exception as exc:
        error = (
            (str(exc).strip() or type(exc).__name__)
            if isinstance(exc, ModelError)
            else f"Investigation stopped: {type(exc).__name__}"
        )
        store.trace(run_id, {"type": "error", "error": error})
        store.finish_run(run_id, error=error)
    return store.run(run_id)
