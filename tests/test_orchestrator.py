from titan.envelopes import EventEnvelope, EventType
from titan.orchestrator import TitanOrchestrator


class FakeLedger:
    def __init__(self, entries=()) -> None:
        self.entries = list(entries)
        self.published = []
        self.acknowledged = []
        self.claimed = []

    async def publish(self, stream: str, envelope: EventEnvelope) -> str:
        self.published.append((stream, envelope))
        return "1-0"

    async def consume(self, stream: str, group: str, consumer: str):
        for entry_id, envelope in self.entries:
            yield entry_id, envelope

    async def ack(self, stream: str, group: str, entry_id: str) -> None:
        self.acknowledged.append((stream, group, entry_id))

    async def claim_stale(
        self,
        stream: str,
        group: str,
        consumer: str,
        min_idle_ms: int,
        count: int,
    ):
        self.claimed.append((stream, group, consumer, min_idle_ms, count))
        return self.entries


async def test_wait_for_result_acknowledges_result() -> None:
    envelope = EventEnvelope(
        event_type=EventType.TASK_COMPLETED,
        sender="worker-test",
        payload={"result": "done"},
        correlation_id="correlation-test",
    )
    ledger = FakeLedger([("1-0", envelope)])
    orchestrator = TitanOrchestrator(ledger)

    result = await orchestrator.wait_for_result(
        "correlation-test", timeout=1.0
    )

    assert result == envelope
    assert ledger.acknowledged == [
        ("titan:results", "titan-orchestrator", "1-0")
    ]


async def test_submit_task_publishes_to_dispatch_stream() -> None:
    ledger = FakeLedger()
    orchestrator = TitanOrchestrator(ledger)

    envelope = await orchestrator.submit_task("test goal")

    assert envelope.event_type == EventType.TASK_SUBMITTED
    assert ledger.published == [("titan:tasks:worker", envelope)]


async def test_reap_stale_workers_delegates_to_ledger() -> None:
    ledger = FakeLedger()
    orchestrator = TitanOrchestrator(ledger)

    await orchestrator.reap_stale_workers("reaper", min_idle_ms=1000)

    assert ledger.claimed == [
        ("titan:tasks:worker", "titan-workers", "reaper", 1000, 100)
    ]
