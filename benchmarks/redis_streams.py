"""Local isolated Redis Streams handoff experiment; does not run models or recovery actions.

SQLite timing starts after source facts are inserted; Streams timing includes publishing,
group creation, consuming and acknowledging. The timings are not an equivalent-load benchmark.
"""

import json
import sqlite3
import tempfile
import time
import uuid
from pathlib import Path

import redis

from robotops.models import ApplicationContract
from robotops.ros_facts import replay_facts
from robotops.storage import Store


def facts(count):
    return [{"source_id": "a" * 32, "app_id": "camera", "topic": "/trial/output",
             "sequence": i, "kind": "topic_silent", "observed_at_ms": 1700000003000,
             "last_message_at_ms": 1700000000000, "silent_ms": 3000, "threshold_ms": 2000}
            for i in range(1, count + 1)]


def main():
    client = redis.Redis(socket_connect_timeout=2, socket_timeout=2, decode_responses=True)
    key = "robotops:trial:" + uuid.uuid4().hex
    items = facts(100)
    with tempfile.TemporaryDirectory(prefix="robotops-stream-") as temp:
        root = Path(temp)
        fact_db = root / "facts.db"
        with sqlite3.connect(fact_db) as db:
            db.executescript("PRAGMA application_id=1380930374; CREATE TABLE source(slot INTEGER, id TEXT, app TEXT, topic TEXT); CREATE TABLE topic_silences(sequence INTEGER, observed_at_ms INTEGER, last_message_at_ms INTEGER, silent_ms INTEGER, threshold_ms INTEGER);")
            db.execute("INSERT INTO source VALUES (1, ?, 'camera', '/trial/output')", ("a" * 32,))
            db.executemany("INSERT INTO topic_silences VALUES (:sequence, :observed_at_ms, :last_message_at_ms, :silent_ms, :threshold_ms)", items)
        baseline = Store(root / "baseline")
        baseline.register(ApplicationContract(app_id="camera", components=["camera"]))
        start = time.monotonic()
        while replay_facts(baseline, "camera", fact_db):
            pass
        sqlite_seconds = time.monotonic() - start
        stream_store = Store(root / "stream")
        stream_store.register(ApplicationContract(app_id="camera", components=["camera"]))
        try:
            start = time.monotonic()
            for item in items:
                client.xadd(key, {"fact": json.dumps(item)})
            client.xgroup_create(key, "trial", id="0")
            first = client.xreadgroup("trial", "failed", {key: ">"}, count=1)[0][1][0]
            # Simulate a crash after durable insertion but before ACK.
            stream_store.ingest_ros_fact("camera", json.loads(first[1]["fact"]))
            claimed = client.xclaim(key, "trial", "replacement", 0, [first[0]])[0]
            duplicate = stream_store.ingest_ros_fact("camera", json.loads(claimed[1]["fact"])) is None
            client.xack(key, "trial", claimed[0])
            while True:
                batch = client.xreadgroup("trial", "replacement", {key: ">"}, count=32)
                if not batch:
                    break
                for message_id, fields in batch[0][1]:
                    stream_store.ingest_ros_fact("camera", json.loads(fields["fact"]))
                    client.xack(key, "trial", message_id)
            stream_seconds = time.monotonic() - start
            print(json.dumps({"events": len(items), "baseline_imported": len(baseline.incidents()),
                "stream_imported": len(stream_store.incidents()), "duplicate_suppressed": duplicate,
                "pending": client.xpending(key, "trial")["pending"],
                "sqlite_seconds": round(sqlite_seconds, 3), "stream_seconds": round(stream_seconds, 3)}))
        finally:
            client.delete(key)


if __name__ == "__main__":
    main()
