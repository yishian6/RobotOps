import tempfile
import unittest
from pathlib import Path

from robotops.models import ApplicationContract, IncidentCreate
from robotops.storage import Store


class CorrelationTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.store = Store(Path(root.name))
        self.contract = ApplicationContract(
            app_id="robot", components=["camera", "vision", "planner", "audio"],
            dependencies={"planner": ["vision"], "vision": ["camera"]},
            devices={"video": "/dev/video0"}, device_owners={"video": "camera"},
            topic_publishers={"/image": "camera", "/plan": "planner"},
        )
        self.store.register(self.contract)

    def report(self, component, app="robot"):
        return self.store.create_incident(IncidentCreate(
            app_id=app, component=component, symptom="output unavailable",
        ))["id"]

    def test_paths_scope_and_no_mutation(self):
        self.store.register(self.contract.model_copy(update={"app_id": "other"}))
        target = self.report("planner")
        self.report("camera", "other")
        self.report("audio")
        camera = self.report("camera")
        before = self.store.incident(target)
        view = self.store.incident_relations(target)
        self.assertEqual(view["upstream_candidates"], ["camera"])
        self.assertEqual([r["incident_id"] for r in view["relations"]], [camera])
        path = ["camera", "vision", "planner"]
        self.assertEqual(view["relations"][0]["path"], path)
        reverse, = self.store.incident_relations(camera)["relations"]
        self.assertEqual(reverse["direction"], "downstream")
        self.assertEqual(reverse["path"], path)
        self.assertEqual(before, self.store.incident(target))

    def test_replay_uses_observation_time_even_when_downstream_alarms_first(self):
        def ingest(seq, topic, ms):
            return self.store.ingest_ros_fact("robot", {
                "source_id": ("a" if topic == "/image" else "b") * 32, "sequence": seq,
                "topic": topic, "kind": "topic_silent", "silent_ms": 2000,
                "observed_at_ms": ms, "last_message_at_ms": ms-2000, "threshold_ms": 2000,
            })
        ingest(1, "/image", 10000)
        camera = ingest(2, "/image", 60000)
        target = ingest(1, "/plan", 55000)
        self.assertEqual(self.store.incident_relations(target, 4)["relations"], [])
        hit, = self.store.incident_relations(target, 5)["relations"]
        self.assertEqual((hit["incident_id"], hit["delta_ms"]), (camera, 5000))
        self.assertEqual(self.store.incident_relations(camera, 5)["relations"][0]["delta_ms"], -5000)

    def test_runner_scope(self):
        for execution in ("old", "new"):
            self.store.start_execution("robot", execution)
            lost = self.store.record_runtime_event(execution, 0, {
                "kind": "device_lost", "device": "video", "symptom": "lost",
            })
        target = self.store.record_execution_exit("new", "vision", 1, 0)
        hit, = self.store.incident_relations(target)["relations"]
        self.assertEqual((hit["incident_id"], hit["kind"]), (lost, "device_lost"))

    def test_missing_and_invalid_mappings(self):
        self.assertEqual(self.store.incident_relations(self.report(None))["reason"], "unmapped_incident")
        with self.assertRaises(KeyError):
            self.store.incident_relations("missing")
        with self.assertRaises(ValueError):
            self.report("unknown")
        for field, mapping in (("topic_publishers", {"/image": "unknown"}),
                               ("device_owners", {"unknown": "camera"})):
            with self.assertRaises(ValueError):
                ApplicationContract.model_validate({**self.contract.model_dump(), field: mapping})

    def test_http_lookup(self):
        from fastapi.testclient import TestClient

        from robotops.api import create_app
        from robotops.config import Config

        config = Config(data_dir=self.store.root, prompts_dir=Path(__file__).resolve().parents[1] / "config/prompts")
        with TestClient(create_app(config)) as client:
            def report(component):
                response = client.post("/incidents", json={
                    "app_id": "robot", "component": component, "symptom": "no output",
                })
                self.assertEqual(response.status_code, 201)
                return response.json()["id"]

            target = report("planner")
            camera = report("camera")
            url = f"/incidents/{target}/relations"
            response = client.get(url)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["relations"][0]["incident_id"], camera)
            self.assertEqual(client.get(url, params={"window_seconds": 301}).status_code, 422)
            self.assertEqual(client.get("/incidents/missing/relations").status_code, 404)
