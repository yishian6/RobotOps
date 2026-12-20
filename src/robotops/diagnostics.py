"""Linux Worker 的只读诊断。文件仅来自运维人员单独发布的应用目录。"""
import os
import re
import shutil
import stat
from itertools import islice
from pathlib import Path
from typing import Literal

from pydantic import Field

from .models import Model
from .observations import ObservationUnavailable
from .probes import MAX_OUTPUT_BYTES, run_command


# 诊断计划只选择检查项，不拼接模型提供的命令、选项或路径。
_CHECKS = {
    "links": ("ip", "-s", "link", "show"),
    "addresses": ("ip", "-brief", "address", "show"),
    "routes": ("ip", "route", "show"),
    "sockets": ("ss", "-s"),
    "usb": ("lsusb", "-t"),
    "pci": ("lspci", "-nnk"),
    "disks": ("lsblk", "-o", "NAME,TYPE,SIZE,RO,STATE"),
    "inodes": ("df", "-i", "/"),
    "vmstat": ("vmstat", "1", "2"),
}


class DiagnosticArgs(Model):
    check: Literal[*_CHECKS]


def run_diagnostic(check: str) -> dict:
    output, partial = _command(*_CHECKS[check])
    return {"check": check, "source": " ".join(_CHECKS[check]), "output": output, "partial": partial}


def _command(name: str, *options: str) -> tuple[str, bool]:
    binary = shutil.which(name, path="/usr/sbin:/usr/bin:/sbin:/bin")
    if not binary:
        raise ObservationUnavailable(f"Missing diagnostic utility: {name}")
    # 多取一个字符，区分恰好填满和截断的结果。
    output = run_command([binary, *options], max_bytes=MAX_OUTPUT_BYTES + 1)
    return output[:MAX_OUTPUT_BYTES], len(output) > MAX_OUTPUT_BYTES


class SystemArgs(Model):
    category: Literal["overview", "gpu", "network", "temperature"] = "overview"


def inspect_system(category: str) -> dict:
    if category == "gpu":
        csv, partial = _command("nvidia-smi", "--query-gpu=index,utilization.gpu,memory.used,memory.total,temperature.gpu",
                          "--format=csv")
        return {"source": "nvidia-smi", "csv": csv, "partial": partial}
    if category == "network":
        return {"source": "/proc/net/dev", "counters": Path("/proc/net/dev").read_text()[:4096]}
    if category == "temperature":
        zones = {}
        for zone in islice(Path("/sys/class/thermal").glob("thermal_zone*"), 16):
            try:
                zones[zone.name] = int((zone / "temp").read_text()) / 1000
            except (ValueError, OSError):
                continue
        if not zones:
            raise ObservationUnavailable("No readable thermal zones")
        return {"source": "thermal_zone", "celsius": zones}
    memory = {}
    for row in Path("/proc/meminfo").read_text().splitlines():
        name, value = row.split(":", 1)
        if name in {"MemTotal", "MemAvailable", "SwapTotal", "SwapFree"}:
            memory[name] = int(value.split()[0])
    return {"source": "worker", "cpu_count": os.cpu_count(), "load_1_5_15": os.getloadavg(),
            "memory_kib": memory, "root_disk_bytes": shutil.disk_usage("/")._asdict()}


_FILE_LIMIT = 256 * 1024


class FileArgs(Model):
    path: str = Field(default="", max_length=256, pattern=r"^[^\x00]*$")
    start_line: int = Field(default=1, ge=1, le=_FILE_LIMIT)
    limit: int = Field(default=20, ge=1, le=50)
    keyword: str = Field(default="", max_length=120)


def read_root(app_id: str) -> Path | None:
    root = Path(os.getenv("ROBOTOPS_READ_ROOT", ""))
    folder = root / app_id
    if (root.is_absolute() and not root.is_symlink()
            and re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", app_id)
            and not folder.is_symlink() and folder.is_dir()):
        return folder
    return None


_PRIVATE = re.compile(r"secret|password|passwd|credential|token|private|api[_-]?key|authorization|bearer ", re.I)
_TEXT = {".yaml", ".yml", ".json", ".toml", ".ini", ".launch", ".xml", ".txt", ".md",
         ".py", ".cpp", ".h", ".hpp", ".log"}


def _allowed(name: str) -> bool:
    return not name.startswith(".") and not _PRIVATE.search(name)


def inspect_files(app_id: str, args: FileArgs) -> dict:
    root = read_root(app_id)
    path = Path(args.path)
    if not root or path.is_absolute() or len(path.parts) > 8 or not all(map(_allowed, path.parts)):
        raise ObservationUnavailable("Path outside published scope")
    # O_PATH 只取句柄，核对类型后通过同一 inode 读取，避免打开设备或管道。
    flags = os.O_PATH | os.O_NOFOLLOW
    fd = os.open(root, flags | os.O_DIRECTORY)
    try:
        for index, part in enumerate(path.parts):
            mode = flags if index == len(path.parts) - 1 else flags | os.O_DIRECTORY
            child = os.open(part, mode, dir_fd=fd)
            os.close(fd)
            fd = child
        info = os.fstat(fd)
        pinned = Path(f"/proc/self/fd/{fd}")
        if stat.S_ISDIR(info.st_mode):
            return {"path": str(path), **_directory(pinned, args.limit)}
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or path.suffix not in _TEXT:
            raise ObservationUnavailable("Only published text files are readable")
        with pinned.open("rb") as stream:
            return {"path": str(path), **_text_page(stream.read(_FILE_LIMIT + 1), args)}
    finally:
        os.close(fd)


def _directory(folder: Path, limit: int) -> dict:
    entries = []
    with os.scandir(folder) as stream:
        for index, entry in enumerate(stream):
            if index == 200 or len(entries) == limit:
                return {"entries": entries, "partial": True}
            if not _allowed(entry.name):
                continue
            if entry.is_dir(follow_symlinks=False):
                entries.append(entry.name + "/")
            elif Path(entry.name).suffix in _TEXT:
                try:
                    info = os.lstat(entry.path)
                except FileNotFoundError:
                    continue
                if stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    entries.append(entry.name)
    return {"entries": entries, "partial": False}


def _text_page(raw: bytes, args: FileArgs) -> dict:
    if b"\0" in raw or b"PRIVATE KEY" in raw:
        raise ObservationUnavailable("Binary or private key material")
    lines = raw[:_FILE_LIMIT].decode(errors="replace").splitlines()
    rows = []
    partial = len(raw) > _FILE_LIMIT
    needle = args.keyword.casefold()
    for n, line in enumerate(lines, 1):
        if n < args.start_line:
            continue
        text = "[redacted]" if _PRIVATE.search(line) else line
        if needle not in text.casefold():
            continue
        if len(rows) == args.limit:
            return {"rows": rows, "next_line": n, "partial": True}
        partial |= len(text) > 300
        rows.append({"line": n, "text": text[:300]})
    return {"rows": rows, "partial": partial}
