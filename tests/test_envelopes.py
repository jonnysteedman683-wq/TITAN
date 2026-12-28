import json

import pytest

from titan.envelopes import (
    EventEnvelope,
    EventType,
    SchemaVersionError,
    TaskSpec,
    derive_event_id,
    derive_result_event_id,
    event_run_id,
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


def test_result_identity_is_stable_across_delivery_and_attempt_aware() -> None:
    envelope = EventEnvelope(
        event_type=EventType.TASK_ASSIGNED,
        sender="test",
        payload={"run_id": "run-1", "attempt": 0},
        event_id="delivery-0",
    )
    first = derive_result_event_id(envelope)

    envelope.event_id = "delivery-1"
    assert event_run_id(envelope) == "run-1"
    assert derive_result_event_id(envelope) == first

    envelope.payload["attempt"] = 1
    assert derive_result_event_id(envelope) != first


def make_event_fields() -> dict[str, str]:
    return EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test",
        payload={"goal": "schema test"},
    ).to_redis_fields()


def test_legacy_and_missing_schema_versions_migrate_to_current() -> None:
    legacy = make_event_fields()
    legacy["schema_version"] = "0.9"
    missing = make_event_fields()
    missing.pop("schema_version")

    assert EventEnvelope.from_redis_fields(legacy).schema_version == "1.0"
    assert EventEnvelope.from_redis_fields(missing).schema_version == "1.0"


def test_unsupported_schema_version_is_rejected() -> None:
    fields = make_event_fields()
    fields["schema_version"] = "2.0"

    with pytest.raises(SchemaVersionError, match="Unsupported schema version"):
        EventEnvelope.from_redis_fields(fields)


def test_event_payload_must_be_an_object() -> None:
    fields = make_event_fields()
    fields["payload"] = "[]"

    with pytest.raises(ValueError, match="JSON object"):
        EventEnvelope.from_redis_fields(fields)
