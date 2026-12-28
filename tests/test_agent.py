from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from titan.agent import TitanAgent
from titan.envelopes import (
    EventEnvelope,
    EventType,
    derive_result_event_id,
)
from titan.governance import Constitution
from titan.tools import ToolRegistry


class FakeCheckpointClient:
    def __init__(self) -> None:
        self.values = {}
        self.expirations = {}

    async def get(self, key: str) -> str | None:
        return self.values.get(key)

    async def set(self, key: str, value: str, ex: int) -> None:
        self.values[key] = value
        self.expirations[key] = ex

    async def delete(self, key: str) -> None:
        self.values.pop(key, None)


class FakeLedger:
    def __init__(self, entries=()) -> None:
        self.entries = list(entries)
        self.published = []
        self.acknowledged = []
        self.dedup = {}
        self.client = FakeCheckpointClient()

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
        decision = next(self.decisions)
        if isinstance(decision, Exception):
            raise decision
        return decision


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
    result_event_id = derive_result_event_id(envelope)
    ledger.dedup[("titan:results", result_event_id)] = "7-0"
    llm = FakeLLM([])
    agent = make_agent(ledger, llm, ToolRegistry())

    await agent.run()

    assert llm.histories == []
    assert ledger.published == []
    assert ledger.acknowledged == [
        ("titan:tasks:worker", "titan-workers", "1-0")
    ]


@pytest.mark.asyncio
async def test_restart_resumes_without_repeating_completed_tool() -> None:
    envelope = EventEnvelope(
        event_type=EventType.TASK_ASSIGNED,
        sender="orchestrator-test",
        payload={"goal": "double four"},
        correlation_id="correlation-resume",
        event_id="assigned-resume",
    )
    ledger = FakeLedger()
    calls = []
    tools = ToolRegistry()

    @tools.register("double", "Double an integer")
    async def double(value: int) -> int:
        calls.append(value)
        return value * 2

    first_llm = FakeLLM(
        [
            {"action": "tool", "name": "double", "args": {"value": 4}},
            RuntimeError("LLM unavailable"),
        ]
    )
    first_agent = make_agent(ledger, first_llm, tools)

    failed = await first_agent.handle_task(envelope)

    assert failed.event_type == EventType.TASK_FAILED
    assert failed.payload["retryable"] is True
    assert failed.payload["error_type"] == "llm_provider"
    assert calls == [4]

    second_llm = FakeLLM([{"action": "final", "content": "8"}])
    second_agent = make_agent(ledger, second_llm, tools)

    completed = await second_agent.handle_task(envelope)

    assert completed.event_type == EventType.TASK_COMPLETED
    assert completed.payload["result"] == "8"
    assert calls == [4]
    assert len(second_llm.histories) == 1
    assert second_llm.histories[0][-1]["role"] == "tool"


@pytest.mark.asyncio
async def test_interrupted_tool_is_not_reexecuted() -> None:
    envelope = EventEnvelope(
        event_type=EventType.TASK_ASSIGNED,
        sender="orchestrator-test",
        payload={"goal": "double four"},
        correlation_id="correlation-interrupted",
        event_id="assigned-interrupted",
    )
    ledger = FakeLedger()
    calls = []
    tools = ToolRegistry()

    @tools.register("double", "Double an integer")
    async def double(value: int) -> int:
        calls.append(value)
        return value * 2

    agent = make_agent(ledger, FakeLLM([]), tools)
    checkpoint = agent._initial_checkpoint(envelope)
    checkpoint["pending_tool"] = {
        "name": "double",
        "args": {"value": 4},
        "step": 1,
    }
    await agent._save_checkpoint(envelope, checkpoint)

    outcome = await agent.handle_task(envelope)

    assert outcome.event_type == EventType.TASK_FAILED
    assert outcome.payload["error_type"] == "interrupted_tool"
    assert outcome.payload["retryable"] is False
    assert calls == []


@pytest.mark.asyncio
async def test_agent_enforces_task_tool_allowlist() -> None:
    envelope = EventEnvelope(
        event_type=EventType.TASK_ASSIGNED,
        sender="orchestrator-test",
        payload={
            "goal": "double four",
            "metadata": {"allowed_tools": []},
        },
        correlation_id="correlation-permission",
        event_id="assigned-permission",
    )
    calls = []
    tools = ToolRegistry()

    @tools.register("double", "Double an integer")
    async def double(value: int) -> int:
        calls.append(value)
        return value * 2

    agent = make_agent(
        FakeLedger(),
        FakeLLM(
            [
                {
                    "action": "tool",
                    "name": "double",
                    "args": {"value": 4},
                }
            ]
        ),
        tools,
    )

    outcome = await agent.handle_task(envelope)

    assert outcome.event_type == EventType.TASK_FAILED
    assert outcome.payload["error_type"] == "permission_denied"
    assert outcome.payload["retryable"] is False
    assert calls == []
