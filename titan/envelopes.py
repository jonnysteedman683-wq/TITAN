from __future__ import annotations

import hashlib
import json
import time
import uuid
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any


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


@dataclass(slots=True)
class EventEnvelope:
    event_type: EventType
    sender: str
    payload: dict[str, Any]
    correlation_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    event_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    timestamp: float = field(default_factory=time.time)
    schema_version: str = "1.0"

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
        return cls(
            event_id=fields["event_id"],
            correlation_id=fields["correlation_id"],
            event_type=EventType(fields["event_type"]),
            sender=fields["sender"],
            timestamp=float(fields["timestamp"]),
            schema_version=fields.get("schema_version", "1.0"),
            payload=json.loads(fields["payload"]),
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
