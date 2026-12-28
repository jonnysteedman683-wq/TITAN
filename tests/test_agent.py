from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from titan.agent import TitanAgent
from titan.envelopes import EventEnvelope, EventType, derive_event_id
from titan.governance import Constitution
from titan.tools import ToolRegistry


class FakeLedger:
    def __init__(self, entries=()) -> None:
        self.entries = list(entries)
        self.published = []
        self.acknowledged = []
        self.dedup = {}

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

    async def published_entry_id(
        self, stream: str, event_id: str
    ) -> str | None:
        return self.dedup.get((stream, event_id))

    async def ack(self, stream: str, group: str, entry_id: str) -> None:
        self.acknowledged.append((stream, group, entry_id))

    async def consume(self, stream: str, group: str, consumer: str):
        for entry_id, envelope in self.entries:
            yield entry_id, envelope


class FakeTelemetry:
    def __init__(self) -> None:
        self.emitted = []

    async def emit(self, topic: str, envelope: EventEnvelope) -> None:
        self.emitted.append((topic, envelope))


class FakeLLM:
    def __init__(self, decisions: list[dict[str, Any]]) -> None:
        self.decisions = iter(decisions)
        self.histories = []

    async def decide(
        self,
        system_prompt: str,
        history: list[dict[str, Any]],
        tools: list[dict[str, str]],
    ) -> dict[str, Any]:
        self.histories.append(deepcopy(history))
        return next(self.decisions)


def make_constitution() -> Constitution:
    return Constitution(
        content="Operate safely.",
        sha256="a" * 64,
        source_path=Path("SOUL.md"),
    )


def make_agent(ledger: FakeLedger, llm: FakeLLM, tools: ToolRegistry) -> TitanAgent:
    return TitanAgent(
        agent_id="worker-test",
        ledger=ledger,
        telemetry=FakeTelemetry(),
        tools=tools,
        llm=llm,
        constitution=make_constitution(),
    )


@pytest.mark.asyncio
async def test_handle_task_executes_tool_then_finishes() -> None:
    tools = ToolRegistry()

    @tools.register("double", "Double an integer")
    async def double(value: int) -> int:
        return value * 2

    llm = FakeLLM(
        [
            {"action": "tool", "name": "double", "args": {"value": 4}},
            {"action": "final", "content": "8"},
        ]
    )
    agent = make_agent(FakeLedger(), llm, tools)
    envelope = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test",
        payload={"goal": "double four"},
        correlation_id="correlation-test",
    )

    outcome = await agent.handle_task(envelope)

    assert outcome.event_type == EventType.TASK_COMPLETED
    assert outcome.correlation_id == "correlation-test"
    assert outcome.payload == {"result": "8", "steps": 2}
    assert llm.histories[1][-1] == {
        "role": "tool",
        "name": "double",
        "content": {"ok": True, "result": 8},
    }


@pytest.mark.asyncio
async def test_run_publishes_result_and_acknowledges_entry() -> None:
    envelope = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test",
        payload={"goal": "finish"},
    )
    ledger = FakeLedger([("1-0", envelope)])
    llm = FakeLLM([{"action": "final", "content": "done"}])
    agent = make_agent(ledger, llm, ToolRegistry())

    await agent.run()

    assert ledger.published[0][0] == "titan:results"
    assert ledger.published[0][1].event_type == EventType.TASK_COMPLETED
    assert ledger.acknowledged == [
        ("titan:tasks:worker", "titan-workers", "1-0")
    ]


@pytest.mark.asyncio
async def test_handle_task_rejects_invalid_llm_action() -> None:
    llm = FakeLLM([{"action": "unknown"}])
    agent = make_agent(FakeLedger(), llm, ToolRegistry())
    envelope = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test",
        payload={"goal": "finish"},
    )

    outcome = await agent.handle_task(envelope)

    assert outcome.event_type == EventType.TASK_FAILED
    assert "Invalid LLM action" in outcome.payload["error"]


@pytest.mark.asyncio
async def test_run_leaves_entry_pending_when_result_publish_fails() -> None:
    class PublishFailureLedger(FakeLedger):
        async def publish_once(
            self, stream: str, envelope: EventEnvelope
        ) -> str:
            raise RuntimeError("Redis unavailable")

    envelope = EventEnvelope(
        event_type=EventType.TASK_ASSIGNED,
        sender="orchestrator-test",
        payload={"goal": "finish"},
    )
    ledger = PublishFailureLedger([("1-0", envelope)])
    agent = make_agent(
        ledger,
        FakeLLM([{"action": "final", "content": "done"}]),
        ToolRegistry(),
    )

    await agent.run()

    assert ledger.acknowledged == []
    assert ledger.published == []


@pytest.mark.asyncio
async def test_run_skips_execution_when_result_was_already_published() -> None:
    envelope = EventEnvelope(
        event_type=EventType.TASK_ASSIGNED,
        sender="orchestrator-test",
        payload={"goal": "finish"},
        event_id="assigned-event",
    )
    ledger = FakeLedger([("1-0", envelope)])
    result_event_id = derive_event_id(envelope.event_id, "result")
    ledger.dedup[("titan:results", result_event_id)] = "7-0"
    llm = FakeLLM([])
    agent = make_agent(ledger, llm, ToolRegistry())

    await agent.run()

    assert llm.histories == []
    assert ledger.published == []
    assert ledger.acknowledged == [
        ("titan:tasks:worker", "titan-workers", "1-0")
    ]
