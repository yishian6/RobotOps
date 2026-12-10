"""
    真实模型验收：控制台报错（进程仍存活）与异常退出。

    用法：
        .venv/bin/python scripts/acceptance_real_model.py            # 两个场景
        .venv/bin/python scripts/acceptance_real_model.py --scenario console
        .venv/bin/python scripts/acceptance_real_model.py --skills both --repeats 2

    产物写到 data/acceptance/<时间戳>/<场景>/：summary.json、report.md、runner.log。
    需要 .env 里的 DEEPSEEK_API_KEY 和可用的真实模型网络。
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from robotops.models import ApplicationContract  # noqa: E402
from robotops.storage import Store  # noqa: E402

PYTHON = str(ROOT / ".venv" / "bin" / "python")
CLI = [PYTHON, "-m", "robotops.cli"]
CONSOLE_CODE = (
    "import time;"
    "print('calibration failed: camera extrinsics missing', flush=True);"
    "time.sleep(120)"
)
EXIT_CODE = (
    "import sys;"
    "print('camera worker crashed: device open failed', flush=True);"
    "sys.exit(17)"
)


def load_env() -> dict[str, str]:
    """读取 .env（不覆盖已存在的环境变量），返回子进程环境。"""
    env = dict(os.environ)
    env_file = ROOT / ".env"
    if env_file.is_file():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            env.setdefault(key.strip(), value.strip())
    return env


def wait_incident(store: Store, predicate, timeout: float = 30.0) -> dict:
    """轮询事件，直到 predicate 命中。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        for row in store.incidents():
            incident = store.incident(row["id"])
            if predicate(incident):
                return incident
        time.sleep(0.2)
    raise TimeoutError("Timed out waiting for detector incident")


def run_worker(root: Path, env: dict[str, str], skills: bool) -> subprocess.CompletedProcess:
    """在指定数据目录跑一次自动调查（--once）；skills=False 用于 A/B 基线。"""
    command = CLI + ["watch-ros-facts", "camera", "--once", "--max-model-calls", "6"]
    if not skills:
        command.append("--no-skills")
    return subprocess.run(
        command, cwd=ROOT, env={**env, "ROBOTOPS_DATA_DIR": str(root)},
        capture_output=True, text=True, timeout=300,
    )


def collect(store: Store, incident: dict) -> dict:
    """把运行、报告、工具轨迹和用量整理成可保存的摘要。"""
    run_id = incident.get("automatic_run_id")
    if not run_id:
        return {"incident": incident["id"], "error": "No automatic run was created"}
    run = store.run(run_id)
    trace = store.trace(run_id)
    tools = [event for event in trace if event.get("type") == "tool"]
    models = [event for event in trace if event.get("type") == "model"]
    prompt = next((event for event in trace if event.get("type") == "prompt"), {})
    calls = [event.get("tool") for event in tools]
    tool_errors = [
        (event.get("result") or {}).get("error") for event in tools
        if (event.get("result") or {}).get("status") == "error"
    ]
    tokens = sum((event.get("usage") or {}).get("total_tokens") or 0 for event in models)
    submit_results = [
        (event.get("result") or {}).get("status") for event in tools
        if event.get("tool") == "submit_report"
    ]
    submit_errors = [
        (event.get("result") or {}).get("error") for event in tools
        if event.get("tool") == "submit_report" and (event.get("result") or {}).get("status") != "ok"
    ]
    report = run.get("report") or {}
    referenced = list((report.get("recommended_action") or {}).get("evidence_ids", []))
    for hypothesis in report.get("hypotheses") or []:
        referenced.extend(hypothesis.get("evidence_ids", []))
    cited_tools = set()
    process_states = []
    log_lines = 0
    for evidence_id in dict.fromkeys(referenced):
        try:
            entry = store.read_evidence(run_id, evidence_id)
        except (KeyError, ValueError, OSError):
            continue
        cited_tools.add(entry["tool"])
        data = (entry["raw"].get("data") or {})
        if entry["tool"] == "inspect_execution":
            process_states.append(data.get("process"))
        if entry["tool"] == "search_logs":
            log_lines += len(data.get("lines") or data.get("rows") or [])
    return {
        "incident": incident["id"],
        "run": run_id,
        "state": run.get("state"),
        "error": run.get("error"),
        "report_status": report.get("status"),
        "summary": report.get("summary"),
        "recommended_action": report.get("recommended_action"),
        "action": (report.get("recommended_action") or {}).get("kind"),
        "skill": (prompt.get("skill") or {}).get("name"),
        "tool_errors": tool_errors,
        "tokens": tokens,
        "evidence_cited": sorted(cited_tools),
        "tools_called": calls,
        "model_submitted": "submit_report" in calls,
        "submit_results": submit_results,
        "submit_errors": submit_errors,
        "inspect_execution_states": process_states,
        "cited_log_lines": log_lines,
        "model_calls": len(models),
        "usage": [event.get("usage", {}) for event in models],
    }


def scenario_console(root: Path, env: dict[str, str], artifacts: Path, skills: bool) -> dict:
    """进程存活、控制台报错：事件创建后进程仍在跑，再启动调查。"""
    store = Store(root)
    store.register(ApplicationContract(
        app_id="camera", components=["camera"], health={"max_output_silence_seconds": 1},
    ))
    log = (artifacts / "runner.log").open("w")
    runner = subprocess.Popen(
        CLI + ["run", "--error-pattern", "calibration failed", "camera", "--",
               "/usr/bin/python3", "-c", CONSOLE_CODE],
        cwd=ROOT, env={**env, "ROBOTOPS_DATA_DIR": str(root)},
        stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
    )
    try:
        incident = wait_incident(store, lambda event: "console_event" in event)
        result = run_worker(root, env, skills)
        summary = collect(store, store.incident(incident["id"]))
        summary["worker_returncode"] = result.returncode
        summary["worker_stdout"] = result.stdout[-2000:]
        summary["worker_stderr"] = result.stderr[-2000:]
        return summary
    finally:
        try:
            os.killpg(runner.pid, signal.SIGINT)
            runner.wait(timeout=15)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            os.killpg(runner.pid, signal.SIGKILL)
        log.close()


def scenario_exit(root: Path, env: dict[str, str], artifacts: Path, skills: bool) -> dict:
    """异常退出：Runner 记录退出后，启动调查。"""
    store = Store(root)
    store.register(ApplicationContract(
        app_id="camera", components=["camera"], health={"max_output_silence_seconds": 1},
    ))
    log = (artifacts / "runner.log").open("w")
    completed = subprocess.run(
        CLI + ["run", "camera", "--", "/usr/bin/python3", "-c", EXIT_CODE],
        cwd=ROOT, env={**env, "ROBOTOPS_DATA_DIR": str(root)},
        stdout=log, stderr=subprocess.STDOUT, timeout=120,
    )
    log.close()
    if completed.returncode != 17:
        return {"error": f"Runner returned {completed.returncode}, expected 17"}
    incident = wait_incident(store, lambda event: "execution_exit" in event)
    result = run_worker(root, env, skills)
    summary = collect(store, store.incident(incident["id"]))
    summary["worker_returncode"] = result.returncode
    summary["worker_stdout"] = result.stdout[-2000:]
    summary["worker_stderr"] = result.stderr[-2000:]
    return summary


def report_case(name: str, summary: dict, artifacts: Path) -> None:
    """打印并保存单个场景的结论。"""
    (artifacts / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    report = summary.get("summary") or "(no report)"
    (artifacts / "report.md").write_text(
        f"# 验收：{name}\n\n- 运行：{summary.get('run')}\n- 状态：{summary.get('state')}\n"
        f"- 报告状态：{summary.get('report_status')}\n\n## 报告摘要\n\n{report}\n\n"
        f"## 调用工具\n\n{summary.get('tools_called')}\n",
        encoding="utf-8",
    )
    print(f"\n=== {name} ===")
    print("状态:", summary.get("state"), "| 报告:", summary.get("report_status"),
          "| 模型调用:", summary.get("model_calls"))
    print("工具:", ", ".join(summary.get("tools_called") or []))
    print("提交报告:", summary.get("submit_results"),
          "| 提交错误:", summary.get("submit_errors"),
          "| 引用证据来源:", summary.get("evidence_cited"))
    print("Skill:", summary.get("skill"), "| 动作:", summary.get("action"),
          "| 无效调用:", len(summary.get("tool_errors") or []),
          "| tokens:", summary.get("tokens"))
    print("进程状态:", summary.get("inspect_execution_states"),
          "| 引用日志行数:", summary.get("cited_log_lines"))
    print("报告摘要:", (summary.get("summary") or "")[:160])
    if summary.get("error"):
        print("错误:", summary["error"])


def acceptance_errors(name: str, summary: dict) -> list[str]:
    """验收基本调查链路，报告语义仍需人工核对。"""
    errors = []
    if summary.get("error") or summary.get("worker_returncode") != 0:
        errors.append("调查进程失败")
    if summary.get("state") != "COMPLETED" or "ok" not in summary.get("submit_results", []):
        errors.append("模型未成功提交报告")
    if "search_logs" not in summary.get("evidence_cited", []) or not summary.get("cited_log_lines"):
        errors.append("报告未引用现场日志")
    if name == "console" and not any(
        isinstance(state, dict) and state.get("alive") is True
        for state in summary.get("inspect_execution_states", [])
    ):
        errors.append("报告未引用存活的执行实例")
    return errors


def summarize_ab(results: dict[str, dict]) -> dict[str, dict]:
    """按是否加载 Skill 聚合诊断、动作、调用和无效调用。"""
    rows = {}
    for enabled in (False, True):
        subset = [result for result in results.values() if result.get("skills") is enabled]
        if not subset:
            continue
        actions = {}
        for result in subset:
            action = result.get("action")
            actions[action] = actions.get(action, 0) + 1
        rows["skills" if enabled else "baseline"] = {
            "runs": len(subset),
            "completed": sum(result.get("state") == "COMPLETED" for result in subset),
            "submitted": sum("ok" in result.get("submit_results", []) for result in subset),
            "actions": actions,
            "avg_model_calls": round(
                sum(result.get("model_calls") or 0 for result in subset) / len(subset), 1,
            ),
            "tool_errors": sum(len(result.get("tool_errors") or []) for result in subset),
            "tokens": sum(result.get("tokens") or 0 for result in subset),
            "skill_loaded": sum(bool(result.get("skill")) for result in subset),
        }
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description="RobotOps 真实模型验收")
    parser.add_argument("--scenario", choices=["console", "exit", "both"], default="both")
    parser.add_argument("--skills", choices=["on", "off", "both"], default="on",
                        help="on 验收；off/both 用于 Skill A/B，对照失败不返回非零")
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    env = load_env()
    if not env.get("DEEPSEEK_API_KEY"):
        print("DEEPSEEK_API_KEY is missing; fill .env first", file=sys.stderr)
        return 2
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    base = ROOT / "data" / "acceptance" / stamp
    modes = {"on": [True], "off": [False], "both": [False, True]}[args.skills]
    results = {}
    for name, runner in (("console", scenario_console), ("exit", scenario_exit)):
        if args.scenario not in (name, "both"):
            continue
        for enabled in modes:
            for repeat in range(1, args.repeats + 1):
                label = f"{name}-{'skills' if enabled else 'baseline'}-{repeat}"
                root = base / label
                artifacts = root / "artifacts"
                artifacts.mkdir(parents=True, exist_ok=True)
                summary = runner(root, env, artifacts, enabled)
                summary.update(skills=enabled, scenario=name)
                summary["acceptance_errors"] = acceptance_errors(name, summary)
                report_case(label, summary, artifacts)
                results[label] = summary
                for error in summary["acceptance_errors"]:
                    print("验收失败:", error, file=sys.stderr)
    ab = summarize_ab(results)
    if ab:
        (base / "ab_summary.json").write_text(
            json.dumps(ab, ensure_ascii=False, indent=2), encoding="utf-8",
        )
        print("\n=== Skill A/B ===")
        for mode, row in ab.items():
            print(mode, json.dumps(row, ensure_ascii=False))
    print(f"\n产物目录: {base}")
    failed = any(result["acceptance_errors"] for result in results.values())
    return int(failed) if args.skills == "on" else 0


if __name__ == "__main__":
    raise SystemExit(main())
