"""Import ROS observations and dispatch read-only investigations."""

import errno
import json
import socket
import sqlite3
import stat
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from time import monotonic
from typing import Literal

from pydantic import Field, TypeAdapter, model_validator

from .agent.client import DeepSeekClient
from .agent.prompt_loader import load_investigation_prompt
from .agent.workflow import investigate
from .config import Config
from .models import ApplicationContract, Identifier, Model, RosTopic
from .storage import ConflictError, Store

REPLAY_BATCH_SIZE = 32
REPLAY_INTERVAL_SECONDS = 1.0


class TopicTiming(Model):
    silence_ms: int | None = Field(default=None, ge=100, le=86400000)
    startup_timeout_ms: int | None = Field(default=None, ge=100, le=86400000)


class RosMonitor(Model):
    """Shared deployment settings. Resolve paths relative to this file, not the launch directory."""
    contract: Path
    socket: Path
    facts_db: Path
    silence_ms: int = Field(default=2000, ge=100, le=86400000)
    startup_timeout_ms: int | None = Field(default=None, ge=100, le=86400000)
    heartbeat_ms: int = Field(default=5000, ge=100, le=86400000)
    offline_ms: int = Field(default=15000, ge=300, le=259200000)
    overrides: dict[RosTopic, TopicTiming] = Field(default_factory=dict)

    @classmethod
    def load(cls, path: Path):
        settings = cls.model_validate_json(path.read_bytes(), strict=True)
        for field in ("contract", "socket", "facts_db"):
            setattr(settings, field, (path.resolve().parent / getattr(settings, field)).absolute())
        contract = ApplicationContract.model_validate_json(settings.contract.read_bytes())
        if not contract.topic_publishers or settings.overrides.keys() - contract.topic_publishers.keys():
            raise ValueError("Expected registered topics in topic_publishers")
        if settings.offline_ms < 2 * settings.heartbeat_ms:
            raise ValueError("offline_ms must span at least two heartbeat intervals")
        if settings.socket == settings.facts_db:
            raise ValueError("Socket and facts database must have different paths")
        return settings, contract.app_id

    def collector_args(self) -> list[str]:
        args = ["--config", str(self.contract), str(self.silence_ms), str(self.socket), str(self.facts_db)]
        if self.startup_timeout_ms:
            args.extend(["--startup-timeout-ms", str(self.startup_timeout_ms)])
        args.extend(["--heartbeat-ms", str(self.heartbeat_ms)])
        for topic, spec in self.overrides.items():
            args.extend(["--topic", topic, str(spec.silence_ms or self.silence_ms)])
            if spec.startup_timeout_ms:
                args.extend(["--startup-timeout-ms", str(spec.startup_timeout_ms)])
        return args


class Heartbeat(Model):
    kind: Literal["collector_heartbeat"]
    app_id: Identifier


class CollectorWatch:
    def __init__(self, store: Store, app_id: str, timeout: float | None):
        self.store, self.app_id = store, app_id
        self.timeout = timeout or 15
        # Legacy listeners also accept Runner events alone. Arm them on the first heartbeat.
        self.last = monotonic() if timeout else None
        self.offline = None

    def update(self, received: bool = False):
        now = monotonic()
        if received:
            self.last = now
        elif self.last is None or now - self.last < self.timeout:
            return
        offline = not received
        if offline != self.offline:
            self.store.collector_offline(self.app_id, offline)
            self.offline = offline
            print(f"ROS collector {self.app_id}: {'heartbeat timeout' if offline else 'online'}",
                  file=sys.stderr, flush=True)


class FactSource(Model):
    source_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    app_id: Identifier
    topic: RosTopic


class TopicFact(Model):
    sequence: int = Field(gt=0, le=2**63 - 1, strict=True)
    kind: Literal["topic_silent", "topic_startup_timeout"]
    observed_at_ms: int = Field(gt=0, le=253402300799000, strict=True)
    last_message_at_ms: int | None = Field(gt=0, le=253402300799000, strict=True)
    silent_ms: int = Field(gt=0, strict=True)
    threshold_ms: int = Field(gt=0, strict=True)

    @model_validator(mode="after")
    def check_silence(self):
        if (self.last_message_at_ms is None) != (self.kind == "topic_startup_timeout"):
            raise ValueError("The observation kind and last message timestamp must agree")
        if self.silent_ms < self.threshold_ms:
            raise ValueError("Silence is below the configured threshold")
        return self


class RosFact(FactSource, TopicFact):
    """One compact observation per datagram."""


def replay_facts(store: Store, app_id: str, path: Path, *, limit: int = REPLAY_BATCH_SIZE) -> int:
    """Import one batch of missing observations from the read-only collector database."""
    if not path.exists():
        return 0
    # The collector can keep writing with WAL enabled. The durable task key also covers
    # facts seen both by the startup query and a datagram queued during startup.
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        application_id, has_schema = db.execute(
            "SELECT application_id, EXISTS(SELECT 1 FROM sqlite_master) FROM pragma_application_id"
        ).fetchone()
        if application_id == 0 and not has_schema:
            # A collector that just opened a new database has not committed its schema yet.
            return 0
        if application_id != 0x524F5346:
            raise ValueError(f"Not a RobotOps ROS facts database: {path}")
        source = db.execute(
            "SELECT id AS source_id, app AS app_id, topic FROM source WHERE slot=1"
        ).fetchone()
        if source is None:
            return 0
        source = FactSource.model_validate(dict(source))
        if source.app_id != app_id:
            raise ValueError("ROS facts database belongs to a different application")
        db.execute(
            "ATTACH DATABASE ? AS platform",
            ((store.root / "runtime.db").as_uri() + "?mode=ro",),
        )
        # Earlier collectors could also store a retired observation in this table.
        columns = {row["name"] for row in db.execute("PRAGMA table_info(topic_silences)")}
        silence_only = "f.rate IS NULL AND " if "rate" in columns else ""
        # Upgraded databases retain source.topic for records written before multi-topic collection.
        topic = "COALESCE(f.topic, ?)" if "topic" in columns else "?"
        missing = db.execute(
            f"SELECT {topic} AS topic, f.sequence, f.observed_at_ms, f.last_message_at_ms, f.silent_ms, f.threshold_ms "
            f"FROM topic_silences f WHERE {silence_only}NOT EXISTS ("
            "SELECT 1 FROM platform.ros_fact_tasks t WHERE t.source_id=? AND t.sequence=f.sequence"
            ") ORDER BY f.sequence LIMIT ?",
            (source.topic, source.source_id, limit),
        ).fetchall()
    source_fields = source.model_dump()
    imported = 0
    for row in missing:
        kind = "topic_startup_timeout" if row["last_message_at_ms"] is None else "topic_silent"
        fact = RosFact.model_validate({**source_fields, **dict(row), "kind": kind})
        imported += store.ingest_ros_fact(app_id, fact.model_dump()) is not None
    return imported


def bind_fact_socket(listener: socket.socket, path: Path) -> None:
    try:
        listener.bind(str(path))
    except OSError as exc:
        if exc.errno != errno.EADDRINUSE:
            raise
        existing = path.lstat()
        if not stat.S_ISSOCK(existing.st_mode):
            raise
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as probe:
            try:
                probe.connect(str(path))
            except ConnectionRefusedError:
                current = path.lstat()
                if (current.st_dev, current.st_ino) != (existing.st_dev, existing.st_ino):
                    raise exc
                path.unlink()
                listener.bind(str(path))
            else:
                raise exc


def investigate_fact(
    store: Store, config: Config, incident_id: str, complete, max_model_calls: int,
    *, enable_skills: bool = True,
) -> dict | None:
    prompt = load_investigation_prompt(config.prompt_version, config.prompts_dir)
    try:
        result = investigate(
            store, None, incident_id, complete, config.model, prompt,
            config.context_strategy, automatic=True, max_model_calls=max_model_calls,
            context_window=config.context_window, enable_skills=enable_skills,
        )
        from .agent.actions import execute_action

        execute_action(store, result)
        return result
    except ConflictError:
        # The queued event was already claimed or is no longer eligible.
        return None


def watch_facts(
    config: Config, app_id: str, socket_path: Path | None, *, once: bool, max_model_calls: int,
    facts_db: Path | None = None, enable_skills: bool = True, offline_seconds: float | None = None,
) -> int:
    """Receive live observations while a single background worker handles investigations."""
    import fcntl

    store = Store(config.data_dir, redis_cache_url=config.redis_cache_url)
    store.contract(app_id)
    path = socket_path or store.root / f"{app_id}-ros-facts.sock"
    facts_path = facts_db or store.root / "ros-facts.db"
    model = None

    def complete(messages, tools):
        nonlocal model
        if model is None:
            model = DeepSeekClient(config)
        return model.complete(messages, tools)

    def run_and_print(incident_id):
        try:
            result = investigate_fact(
                store, config, incident_id, complete, max_model_calls,
                enable_skills=enable_skills,
            )
        except (OSError, ValueError) as exc:
            print(f"ROS 1 investigation unavailable: {exc}", file=sys.stderr)
            return False
        if result is not None:
            print(json.dumps(result, ensure_ascii=False), flush=True)
        return result is not None

    with (store.root / f".ros-facts-{app_id}.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as listener:
            bind_fact_socket(listener, path)
            try:
                path.chmod(0o600)
                store.interrupt_automatic_runs(app_id)
                heartbeat = CollectorWatch(store, app_id, offline_seconds)
                messages = TypeAdapter(RosFact | Heartbeat)
                listener.settimeout(min(REPLAY_INTERVAL_SECONDS, heartbeat.timeout / 3))
                with ThreadPoolExecutor(max_workers=2) as worker:
                    active = None
                    replay = None
                    replay_at = retry_at = 0.0
                    while True:
                        heartbeat.update()
                        if active is not None and active.done():
                            handled = active.result()
                            if once:
                                return 0 if handled else 1
                            if not handled:
                                retry_at = monotonic() + REPLAY_INTERVAL_SECONDS
                            active = None
                        if replay is not None and replay.done():
                            imported = replay.result()
                            replay = None
                            replay_at = monotonic() + REPLAY_INTERVAL_SECONDS
                            if imported:
                                print(f"ROS 1 replay: imported={imported}", file=sys.stderr, flush=True)
                        if replay is None and monotonic() >= replay_at:
                            replay = worker.submit(
                                replay_facts, store, app_id, facts_path, limit=REPLAY_BATCH_SIZE,
                            )
                        # Keep at most one investigation in memory. Never push the entire backlog
                        # into an executor queue or wait for it before listening for datagrams.
                        if active is None and monotonic() >= retry_at:
                            queued = store.queued_automatic_incidents(app_id, limit=1)
                            if queued:
                                active = worker.submit(run_and_print, queued[0])
                        try:
                            payload = listener.recv(4097)
                        except TimeoutError:
                            continue
                        try:
                            if len(payload) > 4096:
                                raise ValueError("ROS fact exceeded 4 KiB")
                            fact = messages.validate_json(payload)
                            if fact.app_id != app_id:
                                raise ValueError("ROS fact belongs to a different application")
                        except ValueError as exc:
                            print(f"Invalid ROS 1 observation: {exc}", file=sys.stderr)
                            continue
                        if isinstance(fact, Heartbeat):
                            heartbeat.update(received=True)
                        else:
                            store.ingest_ros_fact(app_id, fact.model_dump())
            finally:
                path.unlink(missing_ok=True)
