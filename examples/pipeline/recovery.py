"""Automatic inspection and bounded recovery of the owned UDP demonstration."""

from robotops.models import IncidentCreate
from robotops.observations import ObservationUnavailable


def monitor(runtime, observer, store, stop):
    last_fault = None
    attempted_runtime = None
    while not stop.wait(0.2):
        try:
            sample = observer.query_metrics(1)
        except ObservationUnavailable:
            last_fault = None
            continue
        current = sample["current"]
        runtime_id = current["runtime_id"]
        processor = current["components"]["processor"]
        telemetry = processor["telemetry"]
        rates = sample["rates"]
        input_hz = rates["producer"]["sent_hz"]
        output_hz = rates["processor"]["processed_hz"]
        if not processor["process"]["alive"]:
            fault = "processor_exited"
        elif input_hz == 0:
            fault = "upstream_silent"
        elif output_hz == 0 and telemetry["processing_age_ms"] >= 1000:
            fault = "processor_stalled"
        else:
            last_fault = None
            continue
        key = runtime_id, fault
        if key == last_fault or stop.is_set():
            continue
        last_fault = key
        incident = store.create_incident(IncidentCreate(app_id="pipeline", symptom=fault, source="detector"))
        run_id = store.start_run(incident["id"], "pipeline-watchdog")
        receipt = {
            "runtime_id": runtime_id, "fault": fault, "instance_id": telemetry["instance_id"],
            "input_hz": input_hz, "output_hz": output_hz,
            "in_flight_ms": telemetry["processing_age_ms"],
            "state": "not_attempted",
        }
        if attempted_runtime != runtime_id and fault != "upstream_silent":
            attempted_runtime = runtime_id
            try:
                if runtime.restart_processor(runtime_id, telemetry["instance_id"]):
                    receipt["state"] = "failed"
                    resumed = observer.query_metrics(1)
                    replacement = resumed["current"]["components"]["processor"]
                    receipt["replacement_instance_id"] = replacement["telemetry"]["instance_id"]
                    receipt["verified_output_hz"] = resumed["rates"]["processor"]["processed_hz"]
                    if (
                        resumed["runtime_id"] == runtime_id and replacement["process"]["alive"]
                        and receipt["replacement_instance_id"] != receipt["instance_id"]
                        and receipt["verified_output_hz"] > 0
                    ):
                        receipt["state"] = "passed"
            except (ObservationUnavailable, OSError) as exc:
                receipt.update(state="failed", error=str(exc))
        passed = receipt["state"] == "passed"
        evidence_id = store.save_evidence(run_id, "pipeline_recovery", {
            "status": "ok", "observed_at": sample["window_end"], "data": receipt,
        })
        summary = f"{fault}: {receipt['state']}"
        store.finish_run(run_id, report={
            "status": "proposed",
            "summary": summary,
            "hypotheses": [{"cause": fault, "assessment": "supported", "evidence_ids": [evidence_id]}],
            "recommended_action": {
                "kind": "none" if passed else "collect_more_evidence",
                "reason": summary, "evidence_ids": [evidence_id],
            },
            "unresolved_questions": [],
        }, recovery_verified=passed)
