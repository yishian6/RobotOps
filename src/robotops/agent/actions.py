"""执行应用登记的固定恢复动作，并保存业务验收结果。"""

import json
import os
import signal
import subprocess

from ..models import ApplicationContract, utc_now
from ..storage import Store


def _command(argv: list[str], timeout: int) -> int:
    env = os.environ.copy()
    env.pop("DEEPSEEK_API_KEY", None)
    process = subprocess.Popen(
        argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        env=env, start_new_session=True,
    )
    try:
        return process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        raise


def execute_action(store: Store, run: dict) -> None:
    """仅自动执行本次已完成调查选择的登记动作，每个事件最多一次。"""
    report = run.get("report") or {}
    action = report.get("recommended_action") or {}
    if run.get("state") != "COMPLETED" or report.get("status") != "proposed" or action.get("kind") != "run_action":
        return
    incident = store.incident(run["incident_id"])
    contract = ApplicationContract.model_validate(store.contract(incident["app_id"]))
    spec = contract.recovery_actions.get(action.get("action"))
    if spec is None or action.get("target") != spec.target:
        return
    # 查询、认领与事件状态判断保持同一事务；不会因 Worker 重启重复执行。
    with store.connection() as db:
        db.execute("BEGIN IMMEDIATE")
        if not db.execute("SELECT 1 FROM incidents WHERE id=? AND state='PROPOSED'", (incident["id"],)).fetchone():
            return
        saved = db.execute(
            "SELECT report FROM runs WHERE id=? AND incident_id=? AND state='COMPLETED'",
            (run["id"], incident["id"]),
        ).fetchone()
        if saved is None or json.loads(saved["report"] or "null") != report:
            return
        inserted = db.execute(
            "INSERT OR IGNORE INTO action_receipts VALUES (?, ?, ?, 'RUNNING', '', ?)",
            (incident["id"], run["id"], action["action"], utc_now()),
        )
        if not inserted.rowcount:
            return
        event = incident.get("console_event") or incident.get("execution_exit")
        if event and db.execute(
            "SELECT 1 FROM executions newer JOIN executions original ON original.id=? "
            "WHERE newer.app_id=original.app_id AND newer.rowid>original.rowid LIMIT 1",
            (event["execution_id"],),
        ).fetchone():
            db.execute(
                "UPDATE action_receipts SET state='BLOCKED', detail=?, updated_at=? WHERE incident_id=?",
                ("应用已有更新的执行实例", utc_now(), incident["id"]),
            )
            db.execute("UPDATE incidents SET state='NEEDS_HUMAN' WHERE id=? AND state='PROPOSED'", (incident["id"],))
            return
    try:
        status = _command(spec.command, spec.timeout_seconds)
        verified = status == 0 and _command(spec.verify, spec.timeout_seconds) == 0
        state = "PASSED" if verified else "FAILED"
        detail = "业务验收通过" if verified else "动作或验收命令返回非零状态"
    except (OSError, subprocess.TimeoutExpired) as exc:
        state, detail = "FAILED", f"执行或验收失败：{type(exc).__name__}"
    with store.connection() as db:
        db.execute(
            "UPDATE action_receipts SET state=?, detail=?, updated_at=? WHERE incident_id=? AND state='RUNNING'",
            (state, detail, utc_now(), incident["id"]),
        )
        db.execute(
            "UPDATE incidents SET state=? WHERE id=? AND state='PROPOSED'",
            ("RESOLVED" if state == "PASSED" else "NEEDS_HUMAN", incident["id"]),
        )
