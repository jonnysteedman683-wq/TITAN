import json

from titan.envelopes import (
    EventEnvelope,
    EventType,
    TaskSpec,
    derive_event_id,
)


def test_redis_fields_round_trip() -> None:
    envelope = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test-client",
        payload={"goal": "inspect the ledger"},
        correlation_id="correlation-1",
        event_id="event-1",
        timestamp=123.5,
    )

    restored = EventEnvelope.from_redis_fields(envelope.to_redis_fields())

    assert restored == envelope
    assert restored.to_redis_fields() == envelope.to_redis_fields()


def test_json_uses_event_type_value() -> None:
    envelope = EventEnvelope(
        event_type=EventType.HEARTBEAT,
        sender="worker-1",
        payload={"status": "alive"},
    )

    payload = json.loads(envelope.to_json())

    assert payload["event_type"] == "agent.heartbeat"
    assert payload["correlation_id"] == envelope.correlation_id


def test_task_spec_builds_submission_envelope() -> None:
    spec = TaskSpec(
        goal="test goal",
        sender="test-client",
        metadata={"priority": 1},
        correlation_id="correlation-test",
    )

    envelope = spec.to_envelope()

    assert envelope.event_type == EventType.TASK_SUBMITTED
    assert envelope.correlation_id == "correlation-test"
    assert envelope.payload == {
        "goal": "test goal",
        "metadata": {"priority": 1},
    }


def test_derive_event_id_is_deterministic_and_purpose_specific() -> None:
    assert derive_event_id("source-event", "result") == derive_event_id(
        "source-event", "result"
    )
    assert derive_event_id("source-event", "result") != derive_event_id(
        "source-event", "assigned"
    )
