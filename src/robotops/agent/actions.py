"""执行应用登记的固定恢复动作，并保存业务验收结果。"""

import json
import os
import signal
import stat
import subprocess
from datetime import datetime

from ..models import ApplicationContract, RecoveryAction, utc_now
from ..observations import ObservationUnavailable, inspect_progress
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


def check_health(spec: RecoveryAction) -> bool:
    """仅运行应用明确允许调查阶段调用的只读验收程序。"""
    if not spec.allow_health_check:
        raise ObservationUnavailable("未授权调查阶段探测")
    try:
        status = _command(spec.verify, spec.timeout_seconds)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ObservationUnavailable(f"业务探针无法完成：{type(exc).__name__}") from exc
    if status not in (0, 1):
        raise ObservationUnavailable(f"业务状态未知，探针返回 {status}")
    return status == 0


def _superseded(db, execution: str) -> bool:
    return db.execute(
        "SELECT 1 FROM executions newer JOIN executions original ON original.id=? "
        "WHERE newer.app_id=original.app_id AND newer.rowid>original.rowid LIMIT 1",
        (execution,),
    ).fetchone() is not None


def _device_block(event: dict, contract: ApplicationContract) -> str | None:
    path = contract.devices.get(event["device"])
    if not path or path != event["path"]:
        return "设备登记已变化"
    try:
        info = os.stat(path)
    except OSError:
        return "设备已消失或无法访问"
    if not (stat.S_ISCHR(info.st_mode) or stat.S_ISBLK(info.st_mode)):
        return "登记路径不是设备节点"
    if (info.st_ino, info.st_rdev) != (event["inode"], event["rdev"]):
        return "设备节点已更换"
    return None


def _target_receipt(db, incident_id, action, execution):
    """运行中的动作跨时间窗互斥。已结束的动作只复核同一窗口内的旧告警。"""
    running = db.execute(
        """SELECT 1 FROM action_receipts a
           JOIN incidents i ON i.id=a.incident_id
           JOIN runs r ON r.id=a.run_id
           LEFT JOIN execution_exits x ON x.incident_id=i.id
           LEFT JOIN runner_events e ON e.incident_id=i.id
           WHERE a.state='RUNNING' AND a.action=? AND i.id!=?
             AND i.app_id=(SELECT app_id FROM incidents WHERE id=?)
             AND (? IS NULL OR coalesce(x.execution_id,e.execution_id,?)=?)
             AND json_extract(r.report,'$.recommended_action.target')=? LIMIT 1""",
        (action["action"], incident_id, incident_id, execution, execution, execution, action["target"]),
    ).fetchone()
    if running:
        return "RUNNING"
    # 两侧均有实例 ID 时，execute_action 已按实例检查完整历史。
    prior = db.execute(
        """SELECT s.observed_at_ms, a.updated_at FROM incident_signals s
           JOIN incident_signals p ON p.app_id=s.app_id
             AND p.observed_at_ms BETWEEN s.observed_at_ms-30000 AND s.observed_at_ms+30000
           JOIN action_receipts a ON a.incident_id=p.incident_id
           JOIN runs r ON r.id=a.run_id
           WHERE s.incident_id=? AND a.action=? AND a.state IN ('PASSED','FAILED','INTERRUPTED')
             AND (s.execution_id IS NULL OR p.execution_id IS NULL)
             AND json_extract(r.report,'$.recommended_action.target')=?
           ORDER BY a.updated_at DESC LIMIT 1""",
        (incident_id, action["action"], action["target"]),
    ).fetchone()
    if prior:
        finished = datetime.fromisoformat(prior["updated_at"])
        if prior["observed_at_ms"] <= int(finished.timestamp() * 1000):
            return "FINISHED"
    return None


def execute_action(store: Store, run: dict) -> None:
    """仅自动执行本次已完成调查选择的登记动作，每个事件最多一次。"""
    report = run.get("report") or {}
    action = report.get("recommended_action") or {}
    verify_only = action.get("kind") == "none" and bool(action.get("action"))
    if run.get("state") != "COMPLETED" or report.get("status") != "proposed":
        return
    if not verify_only and action.get("kind") != "run_action":
        return
    incident_id = run["incident_id"]
    # 在同一认领事务内核对报告、事件状态和当前动作授权。
    with store.connection() as db:
        db.execute("BEGIN IMMEDIATE")
        saved = db.execute(
            """SELECT r.report, i.created_at, a.contract, e.observation, coalesce(x.execution_id, e.execution_id) AS execution_id
               FROM runs r JOIN incidents i ON i.id=r.incident_id JOIN applications a ON a.app_id=i.app_id
               LEFT JOIN execution_exits x ON x.incident_id=i.id
               LEFT JOIN runner_events e ON e.incident_id=i.id
               WHERE r.id=? AND i.id=? AND r.state='COMPLETED' AND i.state='PROPOSED'""",
            (run["id"], incident_id),
        ).fetchone()
        if saved is None or json.loads(saved["report"] or "null") != report:
            return
        contract = ApplicationContract.model_validate_json(saved["contract"])
        spec = contract.recovery_actions.get(action.get("action"))
        if spec is None or action.get("target") != spec.target:
            return
        if verify_only and not spec.allow_health_check:
            return
        inserted = db.execute(
            "INSERT OR IGNORE INTO action_receipts VALUES (?, ?, ?, 'RUNNING', '', ?)",
            (incident_id, run["id"], action["action"], utc_now()),
        )
        if not inserted.rowcount:
            return
        execution = saved["execution_id"]
        previous = None
        blocked = None
        if execution:
            if _superseded(db, execution):
                blocked = "应用已有更新的执行实例"
            # 同一次执行可先报控制台异常再退出。认领事务内检查，事务外执行探针。
            previous = db.execute(
                """SELECT a.state, a.updated_at FROM action_receipts a
                   JOIN runs r ON r.id=a.run_id
                   WHERE a.incident_id!=? AND a.action=? AND a.state IN ('RUNNING','PASSED','FAILED','INTERRUPTED')
                     AND json_extract(r.report,'$.recommended_action.target')=?
                     AND a.incident_id IN (
                         SELECT incident_id FROM runner_events WHERE execution_id=?
                         UNION ALL SELECT incident_id FROM execution_exits WHERE execution_id=?
                     )
                   ORDER BY a.state='RUNNING' DESC, a.updated_at DESC LIMIT 1""",
                (incident_id, action["action"], spec.target, execution, execution),
            ).fetchone()
            if previous and previous["state"] == "RUNNING":
                blocked = "同一实例的恢复动作仍在执行"
        linked = None if blocked else _target_receipt(db, incident_id, action, execution)
        if linked == "RUNNING":
            blocked = "其他事件正在执行同一目标动作"
        elif linked and not spec.allow_health_check:
            blocked = "其他事件已认领同一目标动作，未授权业务复核，不重复执行"
        if blocked:
            _finish_action(db, incident_id, "BLOCKED", blocked)
            return
    event = json.loads(saved["observation"] or "{}")
    returned = event.get("kind") == "device_returned"
    stage = "业务复核"
    try:
        if event.get("kind") == "device_lost":
            blocked = "断连事件不执行动作，等待设备重新接入后复查"
        elif returned:
            blocked = _device_block(event, contract)
        verified = False
        if not blocked and (previous or returned or spec.allow_health_check):
            status = _command(spec.verify, spec.timeout_seconds)
            verified = status == 0
            if verify_only and not verified:
                blocked = "业务复核未通过，仅验收的报告不能执行恢复动作"
            elif (returned or spec.allow_health_check) and status not in (0, 1):
                blocked = f"业务复核异常退出 {status}，未执行动作"
        related = linked or (previous and saved["created_at"] <= previous["updated_at"])
        if not (blocked or verified or related) and spec.precheck:
            stage = "恢复预检"
            status = _command(spec.precheck, spec.timeout_seconds)
            if status:
                blocked = f"恢复预检退出码 {status}，未执行动作"
        check_progress = not (blocked or verified or related) and event.get("kind") == "progress_stalled"
        if check_progress:
            stage = "恢复预检"
            if not contract.progress_file:
                blocked = "未登记进度文件，无法复核停滞"
            elif inspect_progress(contract.progress_file, event)["updated_since_event"]:
                stage = "业务复核"
                verified = _command(spec.verify, spec.timeout_seconds) == 0
                if not verified:
                    blocked = "进度已变化但业务复核未通过，未执行旧事件动作"
        # 探针可能耗时数秒，不能把旧故障的命令应用到这期间启动的新实例。
        if execution and (previous or returned or spec.allow_health_check or spec.precheck or check_progress):
            with store.connection() as db:
                if _superseded(db, execution):
                    blocked = "检查期间应用已有更新的执行实例"
                elif returned and db.execute(
                    """SELECT 1 FROM runner_events
                       WHERE execution_id=? AND rowid>(SELECT rowid FROM runner_events WHERE incident_id=?)
                         AND json_extract(observation, '$.device')=? LIMIT 1""",
                    (execution, incident_id, event["device"]),
                ).fetchone():
                    blocked = "同一设备已有更新的断连或接入记录"
        if returned and not blocked:
            blocked = _device_block(event, contract)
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
        _finish_action(db, incident_id, state, detail)


def _finish_action(db, incident_id: str, state: str, detail: str) -> None:
    updated = db.execute(
        "UPDATE action_receipts SET state=?, detail=?, updated_at=? WHERE incident_id=? AND state='RUNNING'",
        (state, detail, utc_now(), incident_id),
    )
    if updated.rowcount:
        db.execute(
            "UPDATE incidents SET state=? WHERE id=? AND state='PROPOSED'",
            ("RESOLVED" if state == "PASSED" else "NEEDS_HUMAN", incident_id),
        )
