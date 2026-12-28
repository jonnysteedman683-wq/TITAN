from fastapi.testclient import TestClient

import pytest

from titan.envelopes import EventEnvelope, EventType
from titan.gateway import create_gateway_app

AUTH = {"Authorization": "Bearer test-token-32bytes-secur3"}


class FakeAdminClient:
    def __init__(self) -> None:
        self.states = {}
        self.dlq_entries = []
        self.deleted_keys = []
        self.deleted_entries = []

    async def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.states.get(key, {}))

    async def ping(self) -> bool:
        return True

    async def xinfo_groups(self, stream: str) -> list[dict[str, object]]:
        return [{"name": "workers", "lag": 3}]

    async def xlen(self, stream: str) -> int:
        return 2

    async def xrevrange(self, stream: str, count: int):
        assert stream == "titan:dlq"
        return list(reversed(self.dlq_entries))[:count]

    async def xrange(self, stream: str, min: str, max: str, count: int):
        assert stream == "titan:dlq"
        return [
            (entry_id, fields)
            for entry_id, fields in self.dlq_entries
            if entry_id == min and entry_id == max
        ][:count]

    async def delete(self, key: str) -> None:
        self.deleted_keys.append(key)

    async def xdel(self, stream: str, entry_id: str) -> None:
        assert stream == "titan:dlq"
        self.deleted_entries.append(entry_id)
        self.dlq_entries = [
            (candidate, fields)
            for candidate, fields in self.dlq_entries
            if candidate != entry_id
        ]


class FakeAdminLedger:
    def __init__(self) -> None:
        self.client = FakeAdminClient()
        self.published = []
        self.dedup = {}

    async def connect(self) -> None:
        pass

    async def close(self) -> None:
        pass

    async def publish(self, stream: str, envelope: EventEnvelope) -> str:
        self.published.append((stream, envelope))
        return "9-0"

    async def publish_once(
        self, stream: str, envelope: EventEnvelope
    ) -> str:
        key = (stream, envelope.event_id)
        if key in self.dedup:
            return self.dedup[key]
        entry_id = await self.publish(stream, envelope)
        self.dedup[key] = entry_id
        return entry_id


class FakeAdminTelemetry:
    async def connect_subscriber(self, topic_prefix: str) -> None:
        pass

    async def listen(self):
        if False:
            yield "", ""

    async def close(self) -> None:
        pass


def make_client(monkeypatch) -> tuple[TestClient, FakeAdminLedger]:
    monkeypatch.setenv("TITAN_API_TOKEN", "test-token-32bytes-secur3")
    ledger = FakeAdminLedger()
    app = create_gateway_app(ledger, FakeAdminTelemetry())
    return TestClient(app), ledger


def make_dlq_entry() -> tuple[EventEnvelope, tuple[str, dict[str, str]]]:
    original = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test-client",
        payload={
            "goal": "retry this task",
            "attempt": 2,
            "run_id": "old-run",
        },
        correlation_id="correlation-replay",
    )
    dead_letter = EventEnvelope(
        event_type=EventType.TASK_DEAD_LETTERED,
        sender="reaper-test",
        payload={"original_event": original.to_redis_fields()},
        correlation_id=original.correlation_id,
    )
    return original, ("5-0", dead_letter.to_redis_fields())


def test_task_status_requires_auth_and_returns_state(monkeypatch) -> None:
    client, ledger = make_client(monkeypatch)
    ledger.client.states["titan:task_state:correlation-test"] = {
        "status": "completed"
    }

    with client:
        unauthorized = client.get("/tasks/correlation-test")
        missing = client.get("/tasks/missing", headers=AUTH)
        found = client.get("/tasks/correlation-test", headers=AUTH)

    assert unauthorized.status_code == 401
    assert missing.status_code == 404
    assert found.status_code == 200
    assert found.json() == {
        "correlation_id": "correlation-test",
        "state": {"status": "completed"},
    }


def test_list_dlq_requires_auth_and_honors_count(monkeypatch) -> None:
    client, ledger = make_client(monkeypatch)
    ledger.client.dlq_entries = [
        ("4-0", {"event_id": "older"}),
        ("5-0", {"event_id": "newer"}),
    ]

    with client:
        unauthorized = client.get("/dlq")
        response = client.get("/dlq?count=1", headers=AUTH)

    assert unauthorized.status_code == 401
    assert response.status_code == 200
    assert response.json()["count"] == 1
    assert response.json()["items"][0]["entry_id"] == "5-0"


def test_replay_dlq_entry_republishes_and_cleans_state(monkeypatch) -> None:
    client, ledger = make_client(monkeypatch)
    original, entry = make_dlq_entry()
    ledger.client.dlq_entries = [entry]

    with client:
        unauthorized = client.post("/dlq/replay/5-0")
        response = client.post("/dlq/replay/5-0", headers=AUTH)

    assert unauthorized.status_code == 401
    assert response.status_code == 200
    assert response.json() == {
        "replayed_correlation_id": original.correlation_id,
        "new_stream_entry_id": "9-0",
        "removed_dlq_entry_id": "5-0",
    }
    assert ledger.published[0][0] == "titan:tasks:incoming"
    assert ledger.published[0][1].correlation_id == original.correlation_id
    assert ledger.published[0][1].event_id != original.event_id
    assert ledger.published[0][1].payload["run_id"] != "old-run"
    assert "attempt" not in ledger.published[0][1].payload
    assert ledger.client.deleted_keys == [
        "titan:retries:correlation-replay"
    ]
    assert ledger.client.deleted_entries == ["5-0"]
    assert ledger.client.dlq_entries == []
    audit = next(
        envelope
        for stream, envelope in ledger.published
        if stream == "titan:audit"
    )
    assert audit.event_type == EventType.TASK_REPLAYED
    assert audit.payload["original_dlq_entry_id"] == "5-0"


def test_replay_rejects_entry_without_original_event(monkeypatch) -> None:
    client, ledger = make_client(monkeypatch)
    dead_letter = EventEnvelope(
        event_type=EventType.TASK_DEAD_LETTERED,
        sender="reaper-test",
        payload={"raw": {}},
    )
    ledger.client.dlq_entries = [("6-0", dead_letter.to_redis_fields())]

    with client:
        response = client.post("/dlq/replay/6-0", headers=AUTH)

    assert response.status_code == 422
    assert ledger.published == []


def test_health_readiness_and_metrics_endpoints(monkeypatch) -> None:
    client, _ledger = make_client(monkeypatch)

    with client:
        health = client.get("/health", headers=AUTH)
        unauthorized = client.get("/metrics")
        ready = client.get("/ready", headers=AUTH)
        metrics = client.get("/metrics", headers=AUTH)

    assert health.status_code == 200
    assert health.json() == {"status": "ok"}
    assert unauthorized.status_code == 401
    assert ready.status_code == 200
    assert ready.json() == {"status": "ready"}
    assert metrics.status_code == 200
    names = {
        metric["name"] for metric in metrics.json()["metrics"]
    }
    assert "titan.consumer.lag" in names
    assert "titan.dlq.entries" in names


def test_replay_retry_is_idempotent(monkeypatch) -> None:
    client, ledger = make_client(monkeypatch)
    _original, entry = make_dlq_entry()

    class FailOnceClient(FakeAdminClient):
        def __init__(self) -> None:
            super().__init__()
            self.should_fail = True

        async def xdel(self, stream: str, entry_id: str) -> None:
            if self.should_fail:
                self.should_fail = False
                raise RuntimeError("Redis unavailable")
            await super().xdel(stream, entry_id)

    ledger.client = FailOnceClient()
    ledger.client.dlq_entries = [entry]

    with client:
        with pytest.raises(RuntimeError, match="Redis unavailable"):
            client.post("/dlq/replay/5-0", headers=AUTH)
        response = client.post("/dlq/replay/5-0", headers=AUTH)

    assert response.status_code == 200
    assert (
        len(
            [
                envelope
                for stream, envelope in ledger.published
                if stream == "titan:tasks:incoming"
            ]
        )
        == 1
    )
    assert (
        len(
            [
                envelope
                for stream, envelope in ledger.published
                if stream == "titan:audit"
            ]
        )
        == 1
    )
