from titan.envelopes import EventEnvelope, EventType
from titan.orchestrator import TitanOrchestrator


class FakeTelemetry:
    def __init__(self) -> None:
        self.emitted = []

    async def emit(self, topic: str, envelope: EventEnvelope) -> None:
        self.emitted.append((topic, envelope))


class FakeHashClient:
    def __init__(self) -> None:
        self.hashes = {}
        self.expirations = {}

    async def hset(self, key: str, mapping: dict[str, str]) -> None:
        self.hashes.setdefault(key, {}).update(mapping)

    async def expire(self, key: str, ttl: int) -> None:
        self.expirations[key] = ttl

    async def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))


class FakeLedger:
    def __init__(self, incoming=(), results=()) -> None:
        self.client = FakeHashClient()
        self.incoming = list(incoming)
        self.results = list(results)
        self.published = []
        self.acknowledged = []
        self.groups = []
        self.dedup = {}

    async def consume(self, stream: str, group: str, consumer: str):
        entries = self.incoming if stream == "titan:tasks:incoming" else self.results
        for entry_id, envelope in entries:
            yield entry_id, envelope

    async def ensure_group(self, stream: str, group: str) -> None:
        self.groups.append((stream, group))

    async def publish(self, stream: str, envelope: EventEnvelope) -> str:
        self.published.append((stream, envelope))
        return "1-0"

    async def publish_once(
        self, stream: str, envelope: EventEnvelope
    ) -> str:
        key = (stream, envelope.event_id)
        if key in self.dedup:
            return self.dedup[key]
        entry_id = await self.publish(stream, envelope)
        self.dedup[key] = entry_id
        return entry_id

    async def ack(self, stream: str, group: str, entry_id: str) -> None:
        self.acknowledged.append((stream, group, entry_id))


def make_envelope(
    event_type: EventType = EventType.TASK_SUBMITTED,
    goal: str = "test goal",
    correlation_id: str = "correlation-test",
    **payload,
) -> EventEnvelope:
    return EventEnvelope(
        event_type=event_type,
        sender="test-sender",
        payload={"goal": goal, **payload},
        correlation_id=correlation_id,
    )


def test_resolve_route_honors_explicit_custom_and_regex_routes() -> None:
    ledger = FakeLedger()
    orchestrator = TitanOrchestrator(
        ledger,
        custom_classifier=lambda envelope: "ops"
        if envelope.payload.get("goal") == "custom"
        else None,
    )

    explicit = make_envelope(goal="write python", routing_key="research")
    custom = make_envelope(goal="custom")
    coded = make_envelope(goal="refactor this Python bug")
    general = make_envelope(goal="unclassified request")

    assert orchestrator.resolve_route(explicit) == (
        "research",
        "titan:tasks:research",
        "titan-workers-research",
    )
    assert orchestrator.resolve_route(custom)[0] == "ops"
    assert orchestrator.resolve_route(coded)[0] == "code"
    assert orchestrator.resolve_route(general) == (
        "general",
        "titan:tasks:general",
        "titan-workers-general",
    )


async def test_route_loop_publishes_assignment_and_tracks_state() -> None:
    incoming = make_envelope(goal="fix a Python bug")
    ledger = FakeLedger(incoming=[("1-0", incoming)])
    telemetry = FakeTelemetry()
    orchestrator = TitanOrchestrator(ledger, telemetry=telemetry)

    await orchestrator._route_loop()

    stream, assigned = ledger.published[0]
    assert stream == "titan:tasks:code"
    assert assigned.event_type == EventType.TASK_ASSIGNED
    assert assigned.payload["route"] == "code"
    state = await orchestrator.get_task_state(incoming.correlation_id)
    assert state["status"] == "assigned"
    assert state["route"] == "code"
    assert ledger.acknowledged == [
        ("titan:tasks:incoming", "titan-orchestrators", "1-0")
    ]
    assert telemetry.emitted[0][1] == assigned


async def test_results_loop_marks_completion() -> None:
    result = make_envelope(
        event_type=EventType.TASK_COMPLETED,
        correlation_id="correlation-complete",
        result="done",
    )
    ledger = FakeLedger(results=[("2-0", result)])
    orchestrator = TitanOrchestrator(ledger)

    await orchestrator._results_loop()

    state = await orchestrator.get_task_state(result.correlation_id)
    assert state["status"] == "completed"
    assert state["worker"] == result.sender
    assert ledger.acknowledged == [
        ("titan:results", "titan-result-supervisors", "2-0")
    ]


async def test_results_loop_escalates_unrecoverable_failure() -> None:
    result = make_envelope(
        event_type=EventType.TASK_FAILED,
        correlation_id="correlation-failed",
        error="unrecoverable",
        retryable=False,
        attempts=2,
    )
    ledger = FakeLedger(results=[("3-0", result)])
    orchestrator = TitanOrchestrator(ledger)

    await orchestrator._results_loop()

    stream, escalation = ledger.published[0]
    assert stream == "titan:escalations"
    assert escalation.event_type == EventType.TASK_ESCALATED
    assert escalation.payload["attempts"] == 2
    state = await orchestrator.get_task_state(result.correlation_id)
    assert state["status"] == "escalated"
    assert state["error"] == "unrecoverable"


async def test_route_loop_leaves_entry_pending_and_deduplicates_retry() -> None:
    class FailingHashClient(FakeHashClient):
        async def hset(self, key: str, mapping: dict[str, str]) -> None:
            raise RuntimeError("Redis unavailable")

    incoming = make_envelope(goal="fix a Python bug")
    ledger = FakeLedger(incoming=[("1-0", incoming)])
    ledger.client = FailingHashClient()
    orchestrator = TitanOrchestrator(ledger)

    await orchestrator._route_loop()
    await orchestrator._route_loop()

    assert ledger.acknowledged == []
    assert len(ledger.published) == 1


async def test_results_loop_leaves_entry_pending_when_state_fails() -> None:
    class FailingHashClient(FakeHashClient):
        async def hset(self, key: str, mapping: dict[str, str]) -> None:
            raise RuntimeError("Redis unavailable")

    result = make_envelope(
        event_type=EventType.TASK_COMPLETED,
        correlation_id="correlation-complete",
        result="done",
    )
    ledger = FakeLedger(results=[("2-0", result)])
    ledger.client = FailingHashClient()
    orchestrator = TitanOrchestrator(ledger)

    await orchestrator._results_loop()

    assert ledger.acknowledged == []
