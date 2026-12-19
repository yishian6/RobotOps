"""Select bundled diagnostic instructions from verified event metadata."""

import hashlib
from importlib.resources import files

from ..models import get_runner_event


def load_incident_skill(incident: dict) -> tuple[str, dict[str, str]] | None:
    """Load a playbook matching the observed event."""
    fact = incident.get("ros_fact")
    if fact and fact.get("kind") in {"topic_silent", "topic_startup_timeout"}:
        name = "ros1-topic-silence"
    elif get_runner_event(incident) is not None:
        name = "process-fault"
    else:
        return None
    raw = files("robotops.resources").joinpath("skills", name, "SKILL.md").read_bytes()
    _, _, body = raw.decode("utf-8").split("---\n", 2)
    return body.strip(), {"name": name, "sha256": hashlib.sha256(raw).hexdigest()}


def load_knowledge_skill() -> tuple[str, dict[str, str]] | None:
    """加载项目知识页的使用规则；随包缺少该技能时返回 None。"""
    try:
        raw = files("robotops.resources").joinpath("skills", "knowledge", "SKILL.md").read_bytes()
    except (FileNotFoundError, OSError):
        return None
    _, _, body = raw.decode("utf-8").split("---\n", 2)
    return body.strip(), {"name": "knowledge", "sha256": hashlib.sha256(raw).hexdigest()}
