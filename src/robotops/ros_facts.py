"""Import ROS observations and dispatch read-only investigations."""

import errno
import fcntl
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

from pydantic import Field, model_validator

from .agent.client import DeepSeekClient
from .agent.prompt_loader import load_investigation_prompt
from .agent.workflow import investigate
from .config import Config
from .models import Identifier, Model, RosTopic
from .storage import ConflictError, Store

REPLAY_BATCH_SIZE = 32
REPLAY_INTERVAL_SECONDS = 1.0


class FactSource(Model):
    source_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    app_id: Identifier
    topic: RosTopic


class TopicRate(Model):
    samples: int = Field(ge=2, strict=True)
    window_ms: int = Field(ge=5000, strict=True)
    minimum_hz: float = Field(gt=0, le=1000, allow_inf_nan=False)


class TopicFact(Model):
    sequence: int = Field(gt=0, le=2**63 - 1, strict=True)
    kind: Literal["topic_silent", "topic_startup_timeout", "topic_low_rate"]
    observed_at_ms: int = Field(gt=0, le=253402300799000, strict=True)
    last_message_at_ms: int | None = Field(gt=0, le=253402300799000, strict=True)
    silent_ms: int = Field(ge=0, strict=True)
    threshold_ms: int = Field(gt=0, strict=True)

    rate: TopicRate | None = None

    @model_validator(mode="after")
    def check_silence(self):
        if (self.last_message_at_ms is None) != (self.kind == "topic_startup_timeout"):
            raise ValueError("The observation kind and last message timestamp must agree")
        if self.kind == "topic_low_rate":
            if (
                self.rate is None or self.silent_ms >= self.threshold_ms
                or self.rate.samples * 1000 >= self.rate.minimum_hz * self.rate.window_ms
            ):
                raise ValueError("Invalid low-rate observation")
            return self
        if self.rate is not None or self.silent_ms < self.threshold_ms:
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
        missing = db.execute(
            "SELECT f.* FROM topic_silences f WHERE NOT EXISTS ("
            "SELECT 1 FROM platform.ros_fact_tasks t WHERE t.source_id=? AND t.sequence=f.sequence"
            ") ORDER BY f.sequence LIMIT ?",
            (source.source_id, limit),
        ).fetchall()
    source_fields = source.model_dump()
    imported = 0
    for row in missing:
        fields = dict(row)
        rate = fields.pop("rate", None)
        if rate is not None:
            fields["rate"] = json.loads(rate)
            kind = "topic_low_rate"
        else:
            kind = "topic_startup_timeout" if fields["last_message_at_ms"] is None else "topic_silent"
        fact = RosFact.model_validate({**source_fields, **fields, "kind": kind})
        imported += store.ingest_ros_fact(app_id, fact.model_dump(exclude_unset=True)) is not None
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
) -> dict | None:
    prompt = load_investigation_prompt(config.prompt_version, config.prompts_dir)
    try:
        return investigate(
            store, None, incident_id, complete, config.model, prompt,
            config.context_strategy, automatic=True, max_model_calls=max_model_calls,
            context_window=config.context_window,
        )
    except ConflictError:
        # The queued event was already claimed or is no longer eligible.
        return None


def watch_facts(
    config: Config, app_id: str, socket_path: Path | None, *, once: bool, max_model_calls: int,
    facts_db: Path | None = None,
) -> int:
    """Receive live observations while a single background worker handles investigations."""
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
            result = investigate_fact(store, config, incident_id, complete, max_model_calls)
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
                listener.settimeout(REPLAY_INTERVAL_SECONDS)
                with ThreadPoolExecutor(max_workers=2) as worker:
                    active = None
                    replay = None
                    replay_at = retry_at = 0.0
                    while True:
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
                            fact = RosFact.model_validate_json(payload)
                            if fact.app_id != app_id:
                                raise ValueError("ROS fact belongs to a different application")
                        except ValueError as exc:
                            print(f"Invalid ROS 1 observation: {exc}", file=sys.stderr)
                            continue
                        store.ingest_ros_fact(app_id, fact.model_dump(exclude_unset=True))
            finally:
                path.unlink(missing_ok=True)
