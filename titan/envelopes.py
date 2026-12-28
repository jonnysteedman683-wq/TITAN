from __future__ import annotations

import hashlib
import json
import time
import uuid
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any


SUPPORTED_SCHEMA_VERSION = "1.0"
LEGACY_SCHEMA_VERSIONS = frozenset({"0.9"})


class SchemaVersionError(ValueError):
    pass


class EventType(str, Enum):
    TASK_SUBMITTED = "task.submitted"
    TASK_ASSIGNED = "task.assigned"
    TASK_COMPLETED = "task.completed"
    TASK_FAILED = "task.failed"
    TASK_RETRY_SCHEDULED = "task.retry_scheduled"
    TASK_DEAD_LETTERED = "task.dead_lettered"
    TASK_ESCALATED = "task.escalated"
    TASK_REPLAYED = "task.replayed"
    TASK_DELEGATED = "task.delegated"
    TOOL_CALLED = "tool.called"
    TELEMETRY = "agent.telemetry"
    HEARTBEAT = "agent.heartbeat"


def derive_event_id(source_event_id: str, purpose: str) -> str:
    return hashlib.sha256(
        f"{source_event_id}:{purpose}".encode("utf-8")
    ).hexdigest()


def migrate_redis_fields(fields: dict[str, str]) -> dict[str, str]:
    migrated = dict(fields)
    version = migrated.get("schema_version", "0.9")
    if version not in LEGACY_SCHEMA_VERSIONS | {SUPPORTED_SCHEMA_VERSION}:
        raise SchemaVersionError(f"Unsupported schema version: {version}")
    migrated["schema_version"] = SUPPORTED_SCHEMA_VERSION
    payload = json.loads(migrated["payload"])
    if not isinstance(payload, dict):
        raise ValueError("Event payload must be a JSON object")
    migrated["payload"] = json.dumps(payload, separators=(",", ":"))
    return migrated


@dataclass(slots=True)
class EventEnvelope:
    event_type: EventType
    sender: str
    payload: dict[str, Any]
    correlation_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    event_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    timestamp: float = field(default_factory=time.time)
    schema_version: str = SUPPORTED_SCHEMA_VERSION

    def to_redis_fields(self) -> dict[str, str]:
        return {
            "event_id": self.event_id,
            "correlation_id": self.correlation_id,
            "event_type": self.event_type.value,
            "sender": self.sender,
            "timestamp": str(self.timestamp),
            "schema_version": self.schema_version,
            "payload": json.dumps(self.payload, separators=(",", ":")),
        }

    @classmethod
    def from_redis_fields(cls, fields: dict[str, str]) -> EventEnvelope:
        migrated = migrate_redis_fields(fields)
        return cls(
            event_id=migrated["event_id"],
            correlation_id=migrated["correlation_id"],
            event_type=EventType(migrated["event_type"]),
            sender=migrated["sender"],
            timestamp=float(migrated["timestamp"]),
            schema_version=migrated["schema_version"],
            payload=json.loads(migrated["payload"]),
        )

    def to_json(self) -> str:
        data = asdict(self)
        data["event_type"] = self.event_type.value
        return json.dumps(data, separators=(",", ":"))


def event_attempt(envelope: EventEnvelope) -> int:
    try:
        return max(0, int(envelope.payload.get("attempt", 0)))
    except (TypeError, ValueError):
        return 0


def event_run_id(envelope: EventEnvelope) -> str:
    return str(envelope.payload.get("run_id") or envelope.event_id)


def derive_result_event_id(envelope: EventEnvelope) -> str:
    return derive_event_id(
        event_run_id(envelope), f"result:{event_attempt(envelope)}"
    )


@dataclass(slots=True)
class TaskSpec:
    goal: str
    sender: str = "api-client"
    metadata: dict[str, Any] = field(default_factory=dict)
    correlation_id: str = field(default_factory=lambda: uuid.uuid4().hex)

    def to_envelope(self) -> EventEnvelope:
        payload: dict[str, Any] = {"goal": self.goal}
        if self.metadata:
            payload["metadata"] = self.metadata
        return EventEnvelope(
            event_type=EventType.TASK_SUBMITTED,
            sender=self.sender,
            payload=payload,
            correlation_id=self.correlation_id,
        )
