from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any, Protocol

from .bus import RedisStreamLedger, RedisTelemetryBus
from .envelopes import EventEnvelope, EventType, derive_event_id
from .governance import Constitution
from .tools import ToolRegistry

logger = logging.getLogger("titan.agent")


class LLMProvider(Protocol):
    async def decide(
        self,
        system_prompt: str,
        history: list[dict[str, Any]],
        tools: list[dict[str, str]],
    ) -> dict[str, Any]:
        ...


class TitanAgent:
    def __init__(
        self,
        agent_id: str,
        ledger: RedisStreamLedger,
        telemetry: RedisTelemetryBus,
        tools: ToolRegistry,
        llm: LLMProvider,
        constitution: Constitution,
        inbox_stream: str = "titan:tasks:worker",
        results_stream: str = "titan:results",
        consumer_group: str = "titan-workers",
        max_steps: int = 8,
    ) -> None:
        self.agent_id = agent_id
        self.ledger = ledger
        self.telemetry = telemetry
        self.tools = tools
        self.llm = llm
        self.constitution = constitution
        self.inbox_stream = inbox_stream
        self.results_stream = results_stream
        self.consumer_group = consumer_group
        self.max_steps = max_steps

    async def _emit_telemetry(
        self, kind: str, data: dict[str, Any], corr_id: str
    ) -> None:
        envelope = EventEnvelope(
            event_type=EventType.TELEMETRY,
            sender=self.agent_id,
            correlation_id=corr_id,
            payload={
                "kind": kind,
                "soul_sha256": self.constitution.sha256[:12],
                **data,
            },
        )
        await self.telemetry.emit(
            f"agent.telemetry.{self.agent_id}", envelope
        )

    async def handle_task(self, envelope: EventEnvelope) -> EventEnvelope:
        goal = envelope.payload.get("goal", "")
        history: list[dict[str, Any]] = [
            {"role": "user", "content": goal}
        ]
        schemas = self.tools.list_schemas()
        for step in range(1, self.max_steps + 1):
            await self._emit_telemetry(
                "step_start", {"step": step}, envelope.correlation_id
            )
            decision = await self.llm.decide(
                self.constitution.content, history, schemas
            )
            if decision.get("action") == "final":
                return EventEnvelope(
                    event_type=EventType.TASK_COMPLETED,
                    sender=self.agent_id,
                    correlation_id=envelope.correlation_id,
                    payload={
                        "result": decision.get("content", ""),
                        "steps": step,
                    },
                )
            if decision.get("action") == "tool":
                name = decision["name"]
                arguments = decision.get("args", {})
                tool_output = await self.tools.execute(name, arguments)
                history.append(
                    {
                        "role": "assistant",
                        "tool_call": {"name": name, "args": arguments},
                    }
                )
                history.append(
                    {
                        "role": "tool",
                        "name": name,
                        "content": tool_output,
                    }
                )
                await self._emit_telemetry(
                    "tool_executed",
                    {"tool": name, "ok": tool_output.get("ok", False)},
                    envelope.correlation_id,
                )
                continue
            return EventEnvelope(
                event_type=EventType.TASK_FAILED,
                sender=self.agent_id,
                correlation_id=envelope.correlation_id,
                payload={
                    "error": f"Invalid LLM action: {decision.get('action')}"
                },
            )
        return EventEnvelope(
            event_type=EventType.TASK_FAILED,
            sender=self.agent_id,
            correlation_id=envelope.correlation_id,
            payload={
                "error": f"Exceeded max_steps ({self.max_steps})"
            },
        )

    async def run(self) -> None:
        heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        try:
            async for entry_id, envelope in self.ledger.consume(
                self.inbox_stream,
                self.consumer_group,
                self.agent_id,
            ):
                try:
                    result_event_id = derive_event_id(
                        envelope.event_id, "result"
                    )
                    if (
                        await self.ledger.published_entry_id(
                            self.results_stream, result_event_id
                        )
                        is None
                    ):
                        try:
                            outcome = await self.handle_task(envelope)
                        except Exception as exc:
                            logger.exception(
                                "Task %s crashed on %s",
                                envelope.correlation_id,
                                self.agent_id,
                            )
                            outcome = EventEnvelope(
                                event_type=EventType.TASK_FAILED,
                                sender=self.agent_id,
                                correlation_id=envelope.correlation_id,
                                event_id=result_event_id,
                                payload={"error": str(exc)},
                            )
                        else:
                            outcome.event_id = result_event_id
                        await self.ledger.publish_once(
                            self.results_stream, outcome
                        )
                    await self.ledger.ack(
                        self.inbox_stream, self.consumer_group, entry_id
                    )
                except Exception:
                    logger.exception(
                        "Task %s was not acknowledged; leaving entry pending",
                        envelope.correlation_id,
                    )
        finally:
            heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat_task

    async def _heartbeat_loop(self) -> None:
        while True:
            heartbeat = EventEnvelope(
                event_type=EventType.HEARTBEAT,
                sender=self.agent_id,
                payload={
                    "status": "alive",
                    "soul_sha256": self.constitution.sha256[:12],
                },
            )
            await self.telemetry.emit(
                f"agent.heartbeat.{self.agent_id}", heartbeat
            )
            await asyncio.sleep(5.0)
