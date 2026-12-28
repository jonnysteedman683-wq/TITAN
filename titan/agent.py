from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import Any, Protocol

from .bus import RedisStreamLedger, RedisTelemetryBus
from .checkpoints import CheckpointStore
from .envelopes import (
    EventEnvelope,
    EventType,
    derive_event_id,
    derive_result_event_id,
    event_attempt,
    event_run_id,
)
from .governance import Constitution
from .observability import increment, observe, span
from .tools import ToolRegistry

logger = logging.getLogger("titan.agent")


class LLMProvider(Protocol):
    async def decide(
        self,
        system_prompt: str,
        history: list[dict[str, Any]],
        tools: list[dict[str, Any]],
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
        checkpoint_store: CheckpointStore | None = None,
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
        self.checkpoint_store = checkpoint_store or CheckpointStore(
            ledger.client
        )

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

    def _initial_checkpoint(
        self, envelope: EventEnvelope
    ) -> dict[str, Any]:
        return {
            "version": 1,
            "run_id": event_run_id(envelope),
            "history": [
                {"role": "user", "content": envelope.payload.get("goal", "")}
            ],
            "next_step": 1,
            "pending_tool": None,
            "final_decision": None,
            "final_step": 0,
        }

    async def _load_checkpoint(
        self, envelope: EventEnvelope
    ) -> dict[str, Any]:
        checkpoint = await self.checkpoint_store.load(
            envelope.correlation_id
        )
        if (
            checkpoint is None
            or checkpoint.get("run_id") != event_run_id(envelope)
        ):
            return self._initial_checkpoint(envelope)
        checkpoint.setdefault(
            "history",
            [{"role": "user", "content": envelope.payload.get("goal", "")}],
        )
        checkpoint.setdefault("next_step", 1)
        checkpoint.setdefault("pending_tool", None)
        checkpoint.setdefault("final_decision", None)
        checkpoint.setdefault("final_step", 0)
        return checkpoint

    async def _save_checkpoint(
        self, envelope: EventEnvelope, checkpoint: dict[str, Any]
    ) -> None:
        await self.checkpoint_store.save(envelope.correlation_id, checkpoint)

    def _failure(
        self,
        envelope: EventEnvelope,
        error: str,
        *,
        retryable: bool,
        error_type: str,
    ) -> EventEnvelope:
        attempt = event_attempt(envelope)
        payload: dict[str, Any] = {
            "error": error,
            "retryable": retryable,
            "error_type": error_type,
            "attempts": attempt,
        }
        if retryable:
            payload["original_event"] = envelope.to_redis_fields()
            payload["source_stream"] = self.inbox_stream
        return EventEnvelope(
            event_type=EventType.TASK_FAILED,
            sender=self.agent_id,
            correlation_id=envelope.correlation_id,
            event_id=derive_event_id(
                envelope.event_id, f"failure:{error_type}:{attempt}"
            ),
            payload=payload,
        )

    def _completed(
        self,
        envelope: EventEnvelope,
        decision: dict[str, Any],
        step: int,
    ) -> EventEnvelope:
        return EventEnvelope(
            event_type=EventType.TASK_COMPLETED,
            sender=self.agent_id,
            correlation_id=envelope.correlation_id,
            event_id=derive_event_id(
                envelope.event_id, f"completed:{step}"
            ),
            payload={
                "result": decision.get("content", ""),
                "steps": step,
            },
        )

    async def _clear_checkpoint_if_complete(
        self, envelope: EventEnvelope
    ) -> None:
        try:
            checkpoint = await self.checkpoint_store.load(
                envelope.correlation_id
            )
            if (
                checkpoint
                and checkpoint.get("run_id") == event_run_id(envelope)
                and checkpoint.get("final_decision") is not None
            ):
                await self.checkpoint_store.clear(envelope.correlation_id)
        except Exception:
            logger.exception(
                "Failed to clear checkpoint for %s", envelope.correlation_id
            )

    def _tool_permissions(
        self, envelope: EventEnvelope
    ) -> tuple[frozenset[str] | None, frozenset[str]]:
        metadata = envelope.payload.get("metadata", {})
        if not isinstance(metadata, dict):
            return frozenset(), frozenset()
        allowed = metadata.get("allowed_tools")
        if allowed is None:
            allowed_set = None
        elif isinstance(allowed, list) and all(
            isinstance(item, str) for item in allowed
        ):
            allowed_set = frozenset(allowed)
        else:
            allowed_set = frozenset()
        approved = metadata.get("approved_tools", [])
        if isinstance(approved, list):
            approved_set = frozenset(
                item for item in approved if isinstance(item, str)
            )
        else:
            approved_set = frozenset()
        return allowed_set, approved_set

    async def handle_task(self, envelope: EventEnvelope) -> EventEnvelope:
        started = time.perf_counter()
        outcome: EventEnvelope | None = None
        try:
            with span(
                "titan.agent.handle_task",
                envelope.correlation_id,
                worker=self.agent_id,
            ):
                outcome = await self._handle_task(envelope)
            return outcome
        finally:
            event_type = (
                outcome.event_type
                if outcome is not None
                else EventType.TASK_FAILED
            )
            attributes = {
                "worker": self.agent_id,
                "outcome": event_type.value,
            }
            increment(
                "titan.tasks.completed"
                if event_type == EventType.TASK_COMPLETED
                else "titan.tasks.failed",
                attributes=attributes,
            )
            observe(
                "titan.task.duration",
                time.perf_counter() - started,
                attributes,
            )

    async def _handle_task(self, envelope: EventEnvelope) -> EventEnvelope:
        checkpoint = await self._load_checkpoint(envelope)
        final_decision = checkpoint.get("final_decision")
        if isinstance(final_decision, dict):
            return self._completed(
                envelope,
                final_decision,
                int(checkpoint.get("final_step", checkpoint["next_step"])),
            )
        pending_tool = checkpoint.get("pending_tool")
        if isinstance(pending_tool, dict):
            return self._failure(
                envelope,
                f"Tool {pending_tool.get('name', 'unknown')} was interrupted; "
                "reconcile its side effects before retrying",
                retryable=False,
                error_type="interrupted_tool",
            )

        history = checkpoint["history"]
        schemas = self.tools.list_schemas()
        for step in range(int(checkpoint["next_step"]), self.max_steps + 1):
            checkpoint["next_step"] = step
            await self._save_checkpoint(envelope, checkpoint)
            await self._emit_telemetry(
                "step_start", {"step": step}, envelope.correlation_id
            )
            try:
                decision = await self.llm.decide(
                    self.constitution.content, history, schemas
                )
            except Exception as exc:
                return self._failure(
                    envelope,
                    str(exc),
                    retryable=True,
                    error_type="llm_provider",
                )
            if not isinstance(decision, dict):
                return self._failure(
                    envelope,
                    "LLM decision must be an object",
                    retryable=False,
                    error_type="invalid_action",
                )
            action = decision.get("action")
            if action == "final":
                checkpoint["final_decision"] = decision
                checkpoint["final_step"] = step
                checkpoint["next_step"] = step
                await self._save_checkpoint(envelope, checkpoint)
                return self._completed(envelope, decision, step)
            if action == "tool":
                name = decision.get("name")
                arguments = decision.get("args", {})
                if not isinstance(name, str) or not isinstance(
                    arguments, dict
                ):
                    return self._failure(
                        envelope,
                        "Tool action requires a name and object args",
                        retryable=False,
                        error_type="invalid_action",
                    )
                checkpoint["pending_tool"] = {
                    "name": name,
                    "args": arguments,
                    "step": step,
                }
                checkpoint["next_step"] = step
                await self._save_checkpoint(envelope, checkpoint)
                allowed_tools, approved_tools = self._tool_permissions(
                    envelope
                )
                tool_output = await self.tools.execute(
                    name,
                    arguments,
                    allowed_tools=allowed_tools,
                    approved_tools=approved_tools,
                )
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
                checkpoint["history"] = history
                checkpoint["pending_tool"] = None
                checkpoint["next_step"] = step + 1
                await self._save_checkpoint(envelope, checkpoint)
                await self._emit_telemetry(
                    "tool_executed",
                    {"tool": name, "ok": tool_output.get("ok", False)},
                    envelope.correlation_id,
                )
                if not tool_output.get("ok", False) and (
                    tool_output.get("fatal", False)
                    or tool_output.get("retryable", False)
                ):
                    return self._failure(
                        envelope,
                        str(tool_output.get("error", "Tool failed")),
                        retryable=bool(tool_output.get("retryable", False)),
                        error_type=str(
                            tool_output.get("error_type", "tool_error")
                        ),
                    )
                continue
            return self._failure(
                envelope,
                f"Invalid LLM action: {action}",
                retryable=False,
                error_type="invalid_action",
            )
        return self._failure(
            envelope,
            f"Exceeded max_steps ({self.max_steps})",
            retryable=False,
            error_type="max_steps",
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
                    result_event_id = derive_result_event_id(envelope)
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
                            outcome = self._failure(
                                envelope,
                                str(exc),
                                retryable=True,
                                error_type="worker_error",
                            )
                        outcome.event_id = result_event_id
                        await self.ledger.publish_once(
                            self.results_stream, outcome
                        )
                    await self.ledger.ack(
                        self.inbox_stream, self.consumer_group, entry_id
                    )
                    await self._clear_checkpoint_if_complete(envelope)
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
