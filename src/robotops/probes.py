"""
    用受限的外部命令获取现场观测。

    ROS 1 的标准工具（`rosnode`、`rostopic`、`rosparam`）对任何应用都成立，
    因此不需要为每个应用手写观测适配器：这里把命令执行统一成一个入口，
    负责参数、超时、输出上限和错误归一化，结果再由工具网关保存为证据。
"""

from __future__ import annotations

import os
import re
import stat
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .observations import ObservationSource, ObservationUnavailable

# 单次命令最多回传多少字节；超出的部分不进入证据，避免一条命令撑爆上下文。
MAX_OUTPUT_BYTES = 4096
DEFAULT_TIMEOUT_SECONDS = 3.0
MAX_PARAMETERS = 200
_RATE = re.compile(r"average rate:\s*([0-9]+(?:\.[0-9]+)?)")

# 日志发现：只看这几类后缀，跳过依赖和构建目录，最多看 20 个文件。
LOG_SUFFIXES = (".log", ".out", ".err", ".txt", ".log.1", ".log.2")
MAX_LOG_FILES = 20
MAX_LOG_DEPTH = 4
MAX_SEARCH_BYTES = 512 * 1024
MAX_LINE_CHARS = 500
SKIP_DIRS = {
    ".git", ".hg", ".svn", "node_modules", "__pycache__", ".venv", "venv",
    "site-packages", ".cache", ".mypy_cache", ".pytest_cache", "dist", "build",
}


def run_command(
    argv: list[str], *, timeout: float = DEFAULT_TIMEOUT_SECONDS,
    max_bytes: int = MAX_OUTPUT_BYTES, allow_partial: bool = False,
) -> str:
    """
        执行一条白名单命令并返回截断后的标准输出。

        Args:
            argv: 命令及参数，直接交给子进程，不经过 shell，因此不能拼接管道或重定向。
            timeout: 超时秒数；超时会终止子进程。
            max_bytes: 输出截断上限，单位字节。
            allow_partial: 为 True 时，超时仍返回已经采集到的部分输出（用于周期性采样命令）。

        Returns:
            str: 标准输出；标准错误只用于错误说明。

        Raises:
            ObservationUnavailable: 命令不存在、超时（且不允许部分输出）或返回非零。
        """
    # 子进程若也是 Python（rostopic/rosnode 都是），管道下默认块缓冲，
    # 超时被终止前不会写出任何内容；强制行缓冲才能拿到部分输出。
    env = {**os.environ, "PYTHONUNBUFFERED": "1"}
    try:
        completed = subprocess.run(
            argv, capture_output=True, text=True, errors="replace",
            timeout=timeout, check=False, env=env,
        )
    except FileNotFoundError as exc:
        raise ObservationUnavailable(f"command not found: {argv[0]}") from exc
    except subprocess.TimeoutExpired as exc:
        if allow_partial and exc.stdout:
            output = exc.stdout.decode(errors="replace") if isinstance(exc.stdout, bytes) else exc.stdout
            return output[:max_bytes]
        raise ObservationUnavailable(f"command timed out: {argv[0]}") from exc
    if completed.returncode:
        reason = (completed.stderr or completed.stdout or "").strip()[:1024]
        raise ObservationUnavailable(reason or f"command failed: {argv[0]}")
    return completed.stdout[:max_bytes]


def parse_average_rate(text: str) -> float | None:
    """从 `rostopic hz` 的累计输出里取最后一次平均速率；没有采样结果时返回 None。"""
    matches = _RATE.findall(text)
    return float(matches[-1]) if matches else None


class RosProbeObserver:
    """
        用 ROS 1 标准命令实现只读观测，服务任何应用，不需要按应用写适配器。

        默认采样触发 Topic 及直接上游，也可单独采样契约登记的 Topic。
        命令都经 `run_command` 执行：无 shell、有超时、有输出上限。
    """

    def __init__(self, app_id: str, incident: dict):
        """
            绑定当前事件的应用与触发 Topic。

            Args:
                app_id: 事件所属应用。
                incident: 已包含 `ros_fact` 的事件记录。

            Returns:
                None: 只保存应用标识和 Topic；不启动、不修改任何进程。
        """
        self.app_id = app_id
        topic = (incident.get("ros_fact") or {}).get("topic")
        if not topic:
            raise ValueError("ROS probe observer requires a Topic observation")
        self.topic = topic

    def inspect_process(self) -> dict:
        """列出当前 ROS Master 上登记的节点，用于确认某个节点是否还在。"""
        nodes = run_command(["rosnode", "list"]).split()
        return {"source": "rosnode list", "topic": self.topic, "nodes": nodes, "count": len(nodes)}

    def query_metrics(self, sample_seconds: float) -> dict:
        """
        用 `rostopic hz` 在触发 Topic 上采样，得到实际到达速率。

        命令本身是周期性的，到达采样窗口后主动超时并保留已经输出的部分。
        """
        return self._sample_rate(self.topic, sample_seconds)

    @staticmethod
    def _sample_rate(topic: str, sample_seconds: float) -> dict:
        window = max(0.1, float(sample_seconds))
        # 不加 -w：固定窗口会在低频 Topic 上一直等不够条数，2 秒内算不出速率。
        text = run_command(
            ["rostopic", "hz", topic],
            timeout=window + 1.0, allow_partial=True,
        )
        rate = parse_average_rate(text)
        result = {
            "source": "rostopic hz",
            "topic": topic,
            "window_seconds": window,
            "average_rate_hz": rate,
            "raw": text,
        }
        if rate is None:
            # 没采样到平均速率不等于速率为 0；可能是采样期内没有消息。
            result["note"] = "采样窗口内没有收到足够消息，无法计算平均速率；这不等于速率为 0。"
        return result

    def sample_chain(self, contract: dict, seconds: float, topic: str | None = None) -> dict:
        """仅采样登记的直接上游输出，不把发布速率当作下游接收速率。"""
        publishers = contract.get("topic_publishers", {})
        if topic and topic != self.topic:
            if topic not in publishers:
                raise ObservationUnavailable("Sampling requires a registered Topic")
            return {**self._sample_rate(topic, seconds), "component": publishers[topic]}
        component = publishers.get(self.topic)
        parents = contract.get("dependencies", {}).get(component, [])
        topics = sorted(t for t, owner in publishers.items() if owner in parents)
        if not topics:
            current = self.query_metrics(seconds)
            if component:
                current["component"] = component
            return current

        def sample(topic):
            try:
                return self._sample_rate(topic, seconds)
            except ObservationUnavailable as exc:
                return {"topic": topic, "average_rate_hz": None, "error": str(exc)}

        with ThreadPoolExecutor(max_workers=5) as pool:
            current, *others = pool.map(sample, [self.topic, *topics[:4]])
        current["component"] = component
        current["upstream_outputs"] = [
            {"component": publishers[row["topic"]], **row} for row in others
        ]
        current["omitted_topics"] = len(topics) - len(others)
        return current

    def search_logs(self, keyword: str, limit: int, since, filename: str = "") -> dict:
        """Search only the configured directory for this application."""
        roots = log_roots(self.app_id)
        if not roots:
            raise ObservationUnavailable("No log directory configured for this application")
        files = discover_log_files(roots, since, filename)
        scanned = 0
        needle = keyword.casefold()
        rows: list[dict] = []
        for path in files:
            scanned += 1
            rows.extend(_search_log_file(path, needle, limit - len(rows)))
            if len(rows) >= limit:
                break
        return {
            "source": "project_log_files",
            "roots": [str(root) for root in roots],
            "files_scanned": scanned,
            "rows": rows,
            # A bounded tail and file count never establish full history coverage.
            "truncated": True,
            "since_applied": since is not None,
        }

    def node_info(self, node: str) -> dict:
        """
        用 `rosnode info` 检查指定节点的存活与连接。

        Args:
            node: 形如 `/camera_node` 的 ROS 节点名，由模型从登记信息里选。

        Returns:
            dict: 原始输出与解析出的 pid；解析不到时 pid 为 None。
        """
        text = run_command(["rosnode", "info", node])
        match = re.search(r"Pid:\s*(\d+)", text)
        return {
            "source": "rosnode info",
            "node": node,
            "pid": int(match.group(1)) if match else None,
            "connections": text,
        }

    def parameter_values(self, names: list[str]) -> dict:
        """
        按参数名读取 `rosparam get` 的值；单条失败只记录该参数的错误。

        Args:
            names: 参数全名列表，最多 5 个，由工具 Schema 限制。

        Returns:
            dict: 每个参数的值文本或错误说明。
        """
        values: dict[str, object] = {}
        for name in names:
            try:
                values[name] = run_command(["rosparam", "get", name], max_bytes=2048)
            except ObservationUnavailable as exc:
                values[name] = {"error": str(exc)}
        return {"source": "rosparam get", "values": values}

    def get_recent_config_changes(self) -> dict:
        """列出 ROS 参数服务器上的参数名；只读，且不构造历史 diff。"""
        names = run_command(["rosparam", "list"]).splitlines()
        names = [name.strip() for name in names if name.strip()]
        return {
            "source": "rosparam list",
            "parameters": names[:MAX_PARAMETERS],
            "truncated": len(names) > MAX_PARAMETERS,
        }


def log_roots(app_id: str) -> list[Path]:
    """Use named application subdirectories under operator-configured roots."""
    roots = []
    for part in os.environ.get("ROBOTOPS_LOG_ROOTS", "").split(os.pathsep):
        if part.strip():
            root = Path(part).expanduser() / app_id
            if root.is_dir() and not root.is_symlink():
                roots.append(root)
    return roots


def discover_log_files(roots: list[Path], since=None, filename: str = "") -> list[Path]:
    """
        在根目录下挑选最近的日志文件。

        规则：只认固定后缀；跳过隐藏目录、依赖和构建目录；最多下钻 4 层；
        按修改时间从新到旧取前 20 个。`since` 只按文件修改时间粗筛。

        Args:
            roots: 搜索根目录。
            since: 可选时间下界，早于它的文件不参与搜索。

        Returns:
            list[Path]: 按修改时间倒序排列的日志文件。
        """
    found: list[tuple[float, Path]] = []
    for root in roots:
        if not root.is_dir():
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            current = Path(dirpath)
            if len(current.relative_to(root).parts) >= MAX_LOG_DEPTH:
                dirnames[:] = []
            dirnames[:] = [
                name for name in dirnames
                if name not in SKIP_DIRS and not name.startswith(".")
            ]
            for name in filenames:
                if not name.endswith(LOG_SUFFIXES) or filename.casefold() not in name.casefold():
                    continue
                path = current / name
                try:
                    entry = path.lstat()
                except OSError:
                    continue
                if not stat.S_ISREG(entry.st_mode) or entry.st_size == 0:
                    continue
                if since is not None and entry.st_mtime < since.timestamp():
                    continue
                found.append((entry.st_mtime, path))
    found.sort(key=lambda item: item[0], reverse=True)
    return [path for _, path in found[:MAX_LOG_FILES]]


def _search_log_file(path: Path, needle: str, take: int) -> list[dict]:
    """读取单个日志文件末尾片段并返回匹配行；行号是片段内的相对行号。"""
    if take <= 0:
        return []
    try:
        size = path.stat().st_size
        with path.open("rb") as log:
            log.seek(max(0, size - MAX_SEARCH_BYTES))
            text = log.read(MAX_SEARCH_BYTES).decode("utf-8", errors="replace")
    except OSError:
        return []
    rows = []
    for index, line in enumerate(text.splitlines(), 1):
        if not line.strip() or (needle and needle not in line.casefold()):
            continue
        rows.append({"file": str(path), "line": index, "text": line[:MAX_LINE_CHARS]})
        if len(rows) >= take:
            break
    return rows


def probe_observer(app_id: str, incident: dict) -> ObservationSource | None:
    """事件带 ROS 触发事实时返回命令行探针，否则返回 None（没有可用观测源）。"""
    if not (incident.get("ros_fact") or {}).get("topic"):
        return None
    return RosProbeObserver(app_id, incident)
