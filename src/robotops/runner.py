"""
    将前台命令的终端输出和故障事实接进应用、事件和证据链路。
"""

import json
import math
import os
import selectors
import shlex
import shutil
import signal
import socket
import subprocess
import sys
from collections.abc import Iterable, Iterator
from contextlib import ExitStack
from pathlib import Path
from time import monotonic
from uuid import uuid4

from pydantic import TypeAdapter

from .models import HealthContract, RosTopic
from .observations import process_info
from .storage import Store

LAUNCH_STABILITY_SECONDS = 5
MIN_TOPIC_WINDOW_MS = 5000
MAX_ERROR_PATTERNS = 5
MAX_ERROR_PATTERN_LENGTH = 200
MAX_SCAN_LINE_BYTES = 16 * 1024


def normalize_error_patterns(patterns: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    """
        校验并去重控制台错误规则。

        Args:
            patterns: 操作员通过 --error-pattern 提供的字面量；不按正则解释。

        Returns:
            tuple[str, ...]: 去重后的原始规则，匹配时统一忽略大小写。

        Raises:
            ValueError: 规则为空、过长或超过数量上限。
    """
    normalized, seen = [], set()
    for pattern in patterns:
        if not isinstance(pattern, str):
            raise ValueError("Console error patterns must be strings")
        value = pattern.strip()
        if not value or len(value) > MAX_ERROR_PATTERN_LENGTH or "\n" in value or "\r" in value:
            raise ValueError(
                f"Console error pattern must be 1-{MAX_ERROR_PATTERN_LENGTH} characters on one line"
            )
        folded = value.casefold()
        if folded in seen:
            continue
        seen.add(folded)
        normalized.append(value)
    if len(normalized) > MAX_ERROR_PATTERNS:
        raise ValueError(f"At most {MAX_ERROR_PATTERNS} console error patterns are supported")
    return tuple(normalized)


class ConsoleScanner:
    """
        按行扫描合并后的标准输出，返回命中的错误规则。

        同一行的同一规则只报告一次；规则按字面量、忽略大小写匹配。
        超长行分段扫描，保留可能与下一段一起命中的末尾字节。
    """

    def __init__(self, patterns: tuple[str, ...]):
        self._patterns = tuple((pattern, pattern.casefold()) for pattern in patterns)
        self._matched: set[str] = set()
        self._buffer = b""
        # 每个折叠后的字符最多对应四个 UTF-8 字节，另留三个字节给不完整的字符。
        self._overlap = 4 * max((len(folded) for _, folded in self._patterns), default=0) + 3
        self._end = 0

    def feed(self, data: bytes, end: int) -> list[tuple[str, int]]:
        """返回新命中的规则及对应日志片段的结束字节位置。"""
        if not self._patterns:
            return []
        offset = end - len(data) - len(self._buffer)
        *lines, self._buffer = (self._buffer + data).split(b"\n")
        self._end = end
        matches: list[tuple[str, int]] = []
        for line in lines:
            offset += len(line) + 1
            matches.extend((pattern, offset) for pattern in self._scan(line))
            self._matched.clear()
        if len(self._buffer) > MAX_SCAN_LINE_BYTES:
            matches.extend((pattern, end) for pattern in self._scan(self._buffer))
            self._buffer = self._buffer[-self._overlap:]
        return matches

    def finish(self) -> list[tuple[str, int]]:
        """处理没有换行符的最后一行。"""
        matches = [(pattern, self._end) for pattern in self._scan(self._buffer)]
        self._buffer = b""
        return matches

    def _scan(self, raw: bytes) -> Iterator[str]:
        line = raw.decode("utf-8", errors="replace").casefold()
        for pattern, folded in self._patterns:
            if pattern not in self._matched and folded in line:
                self._matched.add(pattern)
                yield pattern


class RuntimeWatch:
    """仅监测登记设备的消失和显式业务进度信号，不根据控制台安静推断死锁。"""

    def __init__(self, contract: dict, now: float):
        self.devices = {name: Path(path) for name, path in contract.get("devices", {}).items()}
        self.present: dict[str, bool] = {}
        self.progress = Path(contract["progress_file"]) if contract.get("progress_file") else None
        self.timeout = contract["health"]["max_output_silence_seconds"]
        self.last_change = self.next_check = now
        self.stamp = None
        self.stalled = False

    def poll(self, now: float) -> list[dict]:
        if now < self.next_check:
            return []
        self.next_check = now + min(1.0, self.timeout / 2)
        events = []
        for name, path in self.devices.items():
            try:
                info = path.stat()
            except FileNotFoundError:
                if self.present.get(name):
                    self.present[name] = False
                    events.append({"kind": "device_lost", "device": name, "path": str(path),
                                   "symptom": f"设备节点消失：{name}"})
            except OSError:
                continue  # 访问失败无法确认设备是否已拔出。
            else:
                # 只有确认过断连才复查。首次发现节点属于正常启动。
                if self.present.get(name) is False:
                    events.append({"kind": "device_returned", "device": name, "path": str(path),
                                   "inode": info.st_ino, "rdev": info.st_rdev,
                                   "symptom": f"设备节点重新出现，待复核业务：{name}"})
                self.present[name] = True
        if self.progress:
            try:
                info = self.progress.stat()
            except FileNotFoundError:
                self.stamp = None
            except OSError:
                return events
            else:
                stamp = (info.st_ino, info.st_mtime_ns)
                if self.stamp != stamp:
                    self.stamp = stamp
                    self.last_change = now
                    self.stalled = False
            if not self.stalled and now - self.last_change >= self.timeout:
                self.stalled = True
                events.append({"kind": "progress_stalled", "threshold_seconds": self.timeout,
                               "silent_seconds": round(now - self.last_change, 3),
                               "inode": self.stamp[0] if self.stamp else None,
                               "mtime_ns": self.stamp[1] if self.stamp else None,
                               "symptom": f"业务进度超过 {self.timeout:g} 秒未更新"})
        return events


def _topic_check(store: Store, app_id: str, topic: str, path: Path | None) -> tuple[str, dict]:
    topic = TypeAdapter(RosTopic).validate_python(topic)
    binary = shutil.which(str(path.resolve()) if path else "robotops_ros1_facts")
    if binary is None:
        raise ValueError("Build robotops_ros1_facts and provide --ros-facts-bin or add it to PATH")
    try:
        silence_seconds = store.contract(app_id)["health"]["max_output_silence_seconds"]
    except KeyError:
        silence_seconds = HealthContract().max_output_silence_seconds
    if not 0 < silence_seconds <= 86400:
        raise ValueError("Topic verification requires an output silence limit of at most 86400 seconds")
    max_gap_ms = math.ceil(silence_seconds * 1000)
    window_ms = max(MIN_TOPIC_WINDOW_MS, 3 * max_gap_ms)
    return binary, {
        "topic": topic, "max_gap_ms": max_gap_ms, "window_ms": window_ms,
        "timeout_ms": 2 * window_ms, "state": "PENDING",
    }


def _stop_topic_probe(probe: subprocess.Popen) -> None:
    # Let roscpp unregister its subscription before resorting to a forced stop.
    probe.send_signal(signal.SIGINT)
    try:
        probe.wait(timeout=1)
    except subprocess.TimeoutExpired:
        probe.kill()
        probe.wait()


def _poll_topic_probe(probe: subprocess.Popen, deadline: float) -> dict | None:
    status = probe.poll()
    if status is None:
        if monotonic() < deadline:
            return None
        _stop_topic_probe(probe)
        return {"state": "UNAVAILABLE", "reason": "probe_deadline_exceeded"}

    if status in (0, 3):
        with probe.stdout as output:
            lines = (output.read() or b"").splitlines()
        try:
            observation = json.loads(lines[-1])
        except (IndexError, ValueError):
            observation = None
        if isinstance(observation, dict) and "messages_observed" in observation:
            if status == 0:
                return {"state": "PASSED", "observation": observation}
            reason = "window_not_met" if observation["messages_observed"] else "no_fresh_messages"
            return {"state": "FAILED", "reason": reason, "observation": observation}
    return {"state": "UNAVAILABLE", "reason": "probe_failed"}


def _roslaunch_command(argv: list[str], event_fd: int) -> list[str]:
    """
        使用 ROS 自己的 Python 启动带退出监听器的 roslaunch 适配器。

        Args:
            argv: 用户原来的 roslaunch 命令和参数。
            event_fd: 只传给本次适配器的事件套接字。

        Returns:
            list[str]: 可以直接执行的 argv，保留原有包名、launch 路径和参数。
    """
    executable = shutil.which(argv[0])
    if executable is None:
        raise FileNotFoundError(f"{argv[0]}: please source the ROS 1 environment")
    # Noetic 的 Python 与 RobotOps 虚拟环境可以不同。沿用原 roslaunch 入口的解释器。
    with Path(executable).open("rb") as script:
        header = script.readline(512).decode(errors="replace").strip()
    interpreter = shlex.split(header[2:]) if header.startswith("#!") else []
    if not interpreter or not Path(interpreter[-1]).name.startswith("python"):
        raise OSError(f"{executable}: expected a ROS 1 Python roslaunch executable")
    adapter = Path(__file__).with_name("roslaunch_adapter.py")
    return [*interpreter, "-u", str(adapter), str(event_fd), *argv[1:]]


def _drain_output(
    stream, selector: selectors.BaseSelector, log, scanner: ConsoleScanner,
) -> Iterator[tuple[str, int]]:
    """输出同步写入原始日志和终端，按读取块交付命中位置。"""
    # 限制一次读取的批次大小，让高频业务输出也能让出处理退出事件和信号的机会。
    for _ in range(32):
        try:
            data = os.read(stream.fileno(), 16384)
        except BlockingIOError:
            break
        if not data:
            selector.unregister(stream)
            yield from scanner.finish()
            break
        log.write(data)
        yield from scanner.feed(data, log.tell())
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()


def run_application(
    store: Store, app_id: str, argv: list[str], *, restart_on_exit: bool = False,
    verify_topic: str | None = None, ros_facts_bin: Path | None = None,
    error_patterns: tuple[str, ...] | list[str] = (),
) -> int:
    """
        一次命令完成登记、前台运行、输出保存和异常退出入库。

        Args:
            store: 运行与 API 共用的本地存储。
            app_id: 操作员指定的应用标识。
            argv: 要执行的程序及参数，直接传给子进程。
            restart_on_exit: 允许同一 ROS 1 launch 在异常退出后重启一次。
            verify_topic: 重启后需要验收的完整输出 Topic 名。
            ros_facts_bin: 可选的 C++ 验收程序路径。
            error_patterns: 控制台错误字面量；命中后为本次执行创建事件。

        Returns:
            int: 启动命令的 shell 退出状态，信号退出使用 128 加信号编号。
    """
    if restart_on_exit and (Path(argv[0]).name != "roslaunch" or "-" in argv[1:]):
        raise ValueError("--restart-on-exit requires a roslaunch command with a launch file")
    if verify_topic is not None and not restart_on_exit:
        raise ValueError("--verify-topic requires --restart-on-exit")
    if ros_facts_bin is not None and verify_topic is None:
        raise ValueError("--ros-facts-bin requires --verify-topic")
    if restart_on_exit:
        try:
            registered = store.contract(app_id)
        except KeyError:
            registered = {}
        if registered.get("recovery_actions"):
            raise ValueError("Agent recovery actions cannot be combined with --restart-on-exit")
    patterns = normalize_error_patterns(error_patterns)
    topic_check = _topic_check(store, app_id, verify_topic, ros_facts_bin) if verify_topic is not None else None
    status, failure = _run_once(store, app_id, argv, error_patterns=patterns)
    if restart_on_exit and failure is not None:
        incident_id, _ = failure
        print(f"[robotops] restarting {app_id} once for {incident_id}", file=sys.stderr, flush=True)
        status, failure = _run_once(
            store, app_id, argv, restart_of=incident_id, topic_check=topic_check,
            error_patterns=patterns,
        )
    if not status and failure is not None:
        status = failure[1]
    return 128 - status if status < 0 else status


def _run_once(
    store: Store, app_id: str, argv: list[str], *, restart_of: str | None = None,
    topic_check: tuple[str, dict] | None = None, error_patterns: tuple[str, ...] = (),
) -> tuple[int, tuple[str, int] | None]:
    execution_id = f"exec-{uuid4().hex}"
    log_dir = store.root / "executions"
    log_dir.mkdir(mode=0o700, exist_ok=True)
    log_path = log_dir / f"{execution_id}.log"
    binary, acceptance = topic_check if topic_check else (None, None)
    store.start_execution(app_id, execution_id, restart_of=restart_of, topic_acceptance=acceptance)
    scanner = ConsoleScanner(error_patterns)
    contract = store.contract(app_id)
    watch = RuntimeWatch(contract, monotonic()) if contract.get("devices") or contract.get("progress_file") else None
    if watch:
        watch.poll(monotonic())
    process_name = Path(argv[0]).name
    stop_signal: int | None = None
    process = None
    required_failure = None
    launch_check = None
    verified = False
    topic_probe = None

    def finish_topic(result):
        nonlocal acceptance
        store.finish_topic_acceptance(execution_id, {**acceptance, **result})
        print(
            f"[robotops] Topic {acceptance['topic']} acceptance: {result['state']}",
            file=sys.stderr, flush=True,
        )
        acceptance = None

    def finish_recovery(interrupted=False):
        if restart_of is None:
            return
        state = "INTERRUPTED" if interrupted else "FAILED"
        if not verified:
            store.finish_launch_restart(execution_id, state)
        if acceptance is not None:
            if interrupted:
                reason = "operator_stop"
            else:
                reason = "launch_exited_during_observation" if verified else "launch_not_stable"
            finish_topic({"state": state, "reason": reason})

    def stop(signum, _frame):
        """把终止信号转给本次启动的进程组。"""
        nonlocal stop_signal
        forwarded = signal.SIGTERM if stop_signal is not None and signum == signal.SIGINT else signum
        stop_signal = signum
        if process is not None and process.poll() is None:
            try:
                os.killpg(process.pid, forwarded)
            except ProcessLookupError:
                # 进程可能恰好在轮询与发信号之间退出，清理由主循环统一完成。
                pass

    with ExitStack() as resources:
        log = resources.enter_context(log_path.open("xb", buffering=0))

        def record_exit(name, code):
            incident_id = store.record_execution_exit(execution_id, name, code, log.tell())
            print(f"[robotops] {name} exited ({code}), incident {incident_id}", file=sys.stderr, flush=True)
            return incident_id

        def record_console(matches: Iterable[tuple[str, int]]):
            groups = {}
            for pattern, offset in matches:
                first, count, _ = groups.get(pattern, (offset, 0, offset))
                groups[pattern] = first, count + 1, offset
            for pattern, (first, count, latest) in groups.items():
                incident_id = store.record_console_error(
                    execution_id, pattern, first, count=count, latest=latest,
                )
                print(
                    f"[robotops] console error {pattern!r}, incident {incident_id}",
                    file=sys.stderr, flush=True,
                )

        selector = resources.enter_context(selectors.DefaultSelector())
        receiver = sender = None
        try:
            if process_name == "roslaunch":
                receiver, sender = socket.socketpair(type=socket.SOCK_DGRAM)
                resources.enter_context(receiver)
                resources.enter_context(sender)
                receiver.setblocking(False)
                selector.register(receiver, selectors.EVENT_READ)
                argv = _roslaunch_command(argv, sender.fileno())
            # 前台终端的信号由 RobotOps 转发一次。独立进程组也便于清理普通命令的子进程。
            for signum in (signal.SIGINT, signal.SIGTERM):
                previous = signal.signal(signum, stop)
                resources.callback(signal.signal, signum, previous)
            env = os.environ.copy()
            # ROS 工具会把运行环境写进原生日志，平台的模型凭据属于 API 进程。
            env.pop("DEEPSEEK_API_KEY", None)
            # Python 在管道模式默认缓存 stdout，使用行式日志的普通 Python 应用也应当及时可见。
            env.setdefault("PYTHONUNBUFFERED", "1")
            process = subprocess.Popen(
                argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env,
                start_new_session=True, pass_fds=(sender.fileno(),) if sender else (),
            )
        except OSError as exc:
            status = 127 if isinstance(exc, FileNotFoundError) else 126
            message = f"[robotops] {process_name}: {exc}"
            log.write((message + "\n").encode())
            print(message, file=sys.stderr, flush=True)
            record_exit(process_name, status)
            store.finish_execution(execution_id, status)
            finish_recovery()
            return status, None
        if sender is not None:
            sender.close()
        if stop_signal is not None:
            pending_signal, stop_signal = stop_signal, None
            stop(pending_signal, None)
        try:
            stream = resources.enter_context(process.stdout)
            try:
                ticks = process_info(process.pid).get("start_ticks")
                boot_id = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            except OSError:
                ticks = None
            if ticks is not None:
                store.bind_execution_process(execution_id, {
                    "pid": process.pid, "start_ticks": ticks, "boot_id": boot_id,
                })
            os.set_blocking(stream.fileno(), False)
            selector.register(stream, selectors.EVENT_READ)
            while True:
                returncode = process.poll()
                if watch and returncode is None and stop_signal is None:
                    for observation in watch.poll(monotonic()):
                        incident_id = store.record_runtime_event(execution_id, log.tell(), observation)
                        print(f"[robotops] {observation['symptom']}, incident {incident_id}", file=sys.stderr, flush=True)
                ready = selector.select(timeout=0.1 if returncode is None else 0)
                if not ready and returncode is not None:
                    break
                readable = {key.fileobj for key, _ in ready}
                # 优先保存终端数据，ROS 退出回调单独到达时也尽量先读到崩溃前已刷新的错误行。
                if stream in readable:
                    record_console(_drain_output(stream, selector, log, scanner))
                if receiver in readable:
                    for _ in range(32):
                        try:
                            event = json.loads(receiver.recv(8192))
                        except BlockingIOError:
                            break
                        if event["type"] == "started":
                            if restart_of is not None and not verified:
                                launch_check = (monotonic() + LAUNCH_STABILITY_SECONDS, event["master_uri"])
                            continue
                        # Noetic 回调排除由 launcher 正常关停时停止的节点。
                        incident_id = record_exit(event["name"], event["code"])
                        if event["required"]:
                            required_failure = (incident_id, event["code"])
                if returncode is not None and receiver is None:
                    # 普通程序可能把输出描述符留给后台后代，不等它们关闭才交还终端。
                    break
                if (
                    (launch_check is None and topic_probe is None) or stop_signal is not None
                    or required_failure is not None or process.poll() is not None
                ):
                    continue
                if launch_check is not None and monotonic() >= launch_check[0]:
                    _, master_uri = launch_check
                    launch_check = None
                    store.finish_launch_restart(execution_id, "STABLE")
                    verified = True
                    if acceptance is not None:
                        args = [str(acceptance[key]) for key in ("max_gap_ms", "window_ms", "timeout_ms")]
                        try:
                            probe = subprocess.Popen(
                                [binary, "--verify-topic", acceptance["topic"], *args],
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=log,
                                env={**env, "ROS_MASTER_URI": master_uri}, start_new_session=True,
                            )
                        except OSError:
                            finish_topic({"state": "UNAVAILABLE", "reason": "probe_start_failed"})
                        else:
                            resources.enter_context(probe.stdout)
                            topic_probe = (probe, monotonic() + acceptance["timeout_ms"] / 1000 + 2)
                            os.set_blocking(probe.stdout.fileno(), False)
                    # 重新检查 launch 和操作员信号，再读取探针结果。
                    continue
                if topic_probe is not None and (result := _poll_topic_probe(*topic_probe)) is not None:
                    finish_topic(result)
                    topic_probe = None
            record_console(scanner.finish())
        finally:
            operator_stopped = stop_signal is not None
            if topic_probe is not None:
                _stop_topic_probe(topic_probe[0])
            if process.poll() is None:
                stop(signal.SIGTERM, None)
                try:
                    process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    # 输出写入或数据存储异常时也要回收本次启动，先给 ROS 正常关停的时间。
                    process.kill()
            returncode = process.wait()
            store.finish_execution(execution_id, returncode)
            finish_recovery(interrupted=operator_stopped)

        if stop_signal is not None:
            return returncode, None
        if returncode:
            launch_failure = (record_exit(process_name, returncode), returncode)
            return returncode, required_failure or launch_failure
        if required_failure is not None:
            return returncode, required_failure
        return (1 if restart_of is not None and not verified else 0), None
