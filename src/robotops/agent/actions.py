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


def _superseded(db, execution: str) -> bool:
    return db.execute(
        "SELECT 1 FROM executions newer JOIN executions original ON original.id=? "
        "WHERE newer.app_id=original.app_id AND newer.rowid>original.rowid LIMIT 1",
        (execution,),
    ).fetchone() is not None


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
        previous = None
        blocked = None
        if event:
            execution = event["execution_id"]
            if _superseded(db, execution):
                blocked = "应用已有更新的执行实例"
            # 同一次执行可先报控制台异常再退出。认领事务内检查，事务外执行探针。
            previous = db.execute(
                """SELECT a.state, a.updated_at FROM action_receipts a
                   JOIN runs r ON r.id=a.run_id
                   WHERE a.incident_id!=? AND a.action=? AND a.state IN ('RUNNING','PASSED','FAILED','INTERRUPTED')
                     AND json_extract(r.report,'$.recommended_action.target')=?
                     AND a.incident_id IN (
                         SELECT incident_id FROM console_events WHERE execution_id=?
                         UNION ALL SELECT incident_id FROM execution_exits WHERE execution_id=?
                     )
                   ORDER BY a.state='RUNNING' DESC, a.updated_at DESC LIMIT 1""",
                (incident["id"], action["action"], spec.target, execution, execution),
            ).fetchone()
            if previous and previous["state"] == "RUNNING":
                blocked = "同一实例的恢复动作仍在执行"
        if blocked:
            db.execute(
                "UPDATE action_receipts SET state='BLOCKED', detail=?, updated_at=? WHERE incident_id=?",
                (blocked, utc_now(), incident["id"]),
            )
            db.execute("UPDATE incidents SET state='NEEDS_HUMAN' WHERE id=? AND state='PROPOSED'", (incident["id"],))
            return
    stage = "业务复核"
    try:
        verified = previous and _command(spec.verify, spec.timeout_seconds) == 0
        related = previous and incident["created_at"] <= previous["updated_at"]
        if not verified and not related and spec.precheck:
            stage = "恢复预检"
            status = _command(spec.precheck, spec.timeout_seconds)
            if status:
                blocked = f"恢复预检退出码 {status}，未执行动作"
        # 探针可能耗时数秒，不能把旧故障的命令应用到这期间启动的新实例。
        if event and (previous or spec.precheck):
            with store.connection() as db:
                if _superseded(db, execution):
                    blocked = "检查期间应用已有更新的执行实例"
        if blocked:
            state, detail = "BLOCKED", blocked
        elif verified:
            state, detail = "PASSED", "同一实例已恢复，业务复核通过，未重复执行"
        elif related:
            state, detail = "FAILED", "关联事件复核失败，未重复执行"
        else:
            for stage, argv in (("恢复动作", spec.command), ("业务验收", spec.verify)):
                status = _command(argv, spec.timeout_seconds)
                if status:
                    state, detail = "FAILED", f"{stage}退出码 {status}"
                    break
            else:
                state, detail = "PASSED", "业务验收通过"
    except (OSError, subprocess.TimeoutExpired) as exc:
        state = "BLOCKED" if stage == "恢复预检" else "FAILED"
        detail = f"{stage}失败：{type(exc).__name__}"
    with store.connection() as db:
        db.execute(
            "UPDATE action_receipts SET state=?, detail=?, updated_at=? WHERE incident_id=? AND state='RUNNING'",
            (state, detail, utc_now(), incident["id"]),
        )
        db.execute(
            "UPDATE incidents SET state=? WHERE id=? AND state='PROPOSED'",
            ("RESOLVED" if state == "PASSED" else "NEEDS_HUMAN", incident["id"]),
        )
