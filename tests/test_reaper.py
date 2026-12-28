import json

import pytest

from titan.envelopes import EventEnvelope, EventType
from titan.reaper import (
    POP_DUE_RETRIES_LUA,
    DeadLetterReaper,
    ReaperPolicy,
    WatchedStream,
)


class FakeTelemetry:
    def __init__(self) -> None:
        self.emitted = []

    async def emit(self, topic: str, envelope: EventEnvelope) -> None:
        self.emitted.append((topic, envelope))


class FakeRedisClient:
    def __init__(self) -> None:
        self.attempts = {}
        self.expirations = {}
        self.zadd_calls = []
        self.claim_responses = []
        self.claim_calls = []
        self.loaded_scripts = []
        self.evalsha_calls = []
        self.due_items = []

    async def hincrby(self, key: str, field: str, amount: int) -> int:
        self.attempts[key] = self.attempts.get(key, 0) + amount
        return self.attempts[key]

    async def expire(self, key: str, ttl: int) -> None:
        self.expirations[key] = ttl

    async def zadd(self, key: str, mapping: dict[str, float]) -> None:
        self.zadd_calls.append((key, mapping))

    async def xautoclaim(self, **kwargs):
        self.claim_calls.append(kwargs)
        if self.claim_responses:
            return self.claim_responses.pop(0)
        return "0-0", [], []

    async def script_load(self, script: str) -> str:
        self.loaded_scripts.append(script)
        return "lua-sha"

    async def evalsha(self, *args):
        self.evalsha_calls.append(args)
        return self.due_items


class FakeLedger:
    def __init__(self) -> None:
        self.client = FakeRedisClient()
        self.published = []
        self.acknowledged = []
        self.groups = []

    async def ensure_group(self, stream: str, group: str) -> None:
        self.groups.append((stream, group))

    async def publish(self, stream: str, envelope: EventEnvelope) -> str:
        self.published.append((stream, envelope))
        return "1-0"

    async def ack(self, stream: str, group: str, entry_id: str) -> None:
        self.acknowledged.append((stream, group, entry_id))


class FakeOrchestrator:
    def __init__(self) -> None:
        self.states = []
        self.escalations = []

    async def set_task_state(self, correlation_id: str, **fields: str) -> None:
        self.states.append((correlation_id, fields))

    async def escalate_failure(self, **kwargs) -> None:
        self.escalations.append(kwargs)


def make_reaper(policy: ReaperPolicy | None = None):
    ledger = FakeLedger()
    telemetry = FakeTelemetry()
    orchestrator = FakeOrchestrator()
    target = WatchedStream("titan:tasks:code", "titan-workers-code")
    reaper = DeadLetterReaper(
        ledger=ledger,
        telemetry=telemetry,
        orchestrator=orchestrator,
        watched_streams=[target],
        policy=policy or ReaperPolicy(jitter_ratio=0),
    )
    return reaper, ledger, telemetry, orchestrator, target


def make_envelope(correlation_id: str = "correlation-test") -> EventEnvelope:
    return EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test-sender",
        payload={"goal": "fix a bug"},
        correlation_id=correlation_id,
    )


def test_backoff_is_exponential_and_capped(monkeypatch) -> None:
    reaper, *_ = make_reaper(
        ReaperPolicy(base_backoff_s=2, max_backoff_s=10, jitter_ratio=0.2)
    )
    monkeypatch.setattr("titan.reaper.random.uniform", lambda start, end: 0)

    assert [reaper.compute_backoff_s(attempt) for attempt in (1, 2, 3, 4)] == [
        2,
        4,
        8,
        10,
    ]


@pytest.mark.asyncio
async def test_reclaimed_entry_schedules_retry() -> None:
    reaper, ledger, telemetry, orchestrator, target = make_reaper()
    envelope = make_envelope()

    await reaper._handle_reclaimed_entry(
        target, "1-0", envelope.to_redis_fields()
    )

    assert ledger.client.attempts["titan:retries:correlation-test"] == 1
    key, mapping = ledger.client.zadd_calls[0]
    assert key == "titan:retry_schedule"
    scheduled = json.loads(next(iter(mapping)))
    assert scheduled["target_stream"] == target.stream
    assert scheduled["attempt"] == 1
    assert scheduled["envelope"]["correlation_id"] == envelope.correlation_id
    assert ledger.acknowledged == [
        (target.stream, target.consumer_group, "1-0")
    ]
    assert telemetry.emitted[0][1].event_type == EventType.TASK_RETRY_SCHEDULED
    assert orchestrator.states[0][1]["status"] == "retry_scheduled"


@pytest.mark.asyncio
async def test_reclaimed_entry_escalates_after_retry_limit() -> None:
    reaper, ledger, _, orchestrator, target = make_reaper(
        ReaperPolicy(max_retries=1, jitter_ratio=0)
    )
    envelope = make_envelope()
    ledger.client.attempts["titan:retries:correlation-test"] = 1

    await reaper._handle_reclaimed_entry(
        target, "1-0", envelope.to_redis_fields()
    )

    stream, dead_letter = ledger.published[0]
    assert stream == "titan:dlq"
    assert dead_letter.event_type == EventType.TASK_DEAD_LETTERED
    assert dead_letter.payload["attempts"] == 1
    assert orchestrator.escalations[0]["attempts"] == 1
    assert ledger.acknowledged == [
        (target.stream, target.consumer_group, "1-0")
    ]


@pytest.mark.asyncio
async def test_reap_stream_once_follows_claim_cursor() -> None:
    reaper, ledger, _, _, target = make_reaper(
        ReaperPolicy(max_retries=0, jitter_ratio=0)
    )
    envelope = make_envelope()
    ledger.client.claim_responses = [
        ("1-1", [("1-0", envelope.to_redis_fields())], []),
        ("0-0", [], []),
    ]

    reclaimed = await reaper.reap_stream_once(target)

    assert reclaimed == 1
    assert [call["start_id"] for call in ledger.client.claim_calls] == [
        "0-0",
        "1-1",
    ]
    assert ledger.groups == [(target.stream, target.consumer_group)]


@pytest.mark.asyncio
async def test_due_retry_dispatch_uses_lua_and_republishes_envelope() -> None:
    reaper, ledger, _, orchestrator, target = make_reaper()
    envelope = make_envelope()
    item = {
        "target_stream": target.stream,
        "attempt": 2,
        "envelope": envelope.to_redis_fields(),
    }
    ledger.client.due_items = [json.dumps(item)]

    dispatched = await reaper.dispatch_due_retries_once()

    assert dispatched == 1
    assert ledger.client.loaded_scripts == [POP_DUE_RETRIES_LUA]
    assert ledger.client.evalsha_calls[0][1:3] == (
        1,
        "titan:retry_schedule",
    )
    stream, republished = ledger.published[0]
    assert stream == target.stream
    assert republished.payload["attempt"] == 2
    assert orchestrator.states[0][1] == {
        "status": "requeued",
        "attempt": "2",
    }
