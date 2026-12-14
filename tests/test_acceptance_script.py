import runpy
from pathlib import Path

acceptance_errors = runpy.run_path(
    str(Path(__file__).resolve().parents[1] / "scripts" / "acceptance_real_model.py")
)["acceptance_errors"]


def test_acceptance_rejects_fallback_and_missing_evidence():
    assert acceptance_errors("console", {"worker_returncode": 0, "state": "COMPLETED"})
    valid = {
        "worker_returncode": 0,
        "state": "COMPLETED",
        "submit_results": ["ok"],
        "evidence_cited": ["search_logs", "inspect_execution"],
        "cited_log_lines": 1,
        "inspect_execution_states": [{"alive": True}],
    }
    assert not acceptance_errors("console", valid)
    assert acceptance_errors("console", {**valid, "submit_results": []})
