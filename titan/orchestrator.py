from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from contextlib import aclosing
from dataclasses import dataclass
from typing import AsyncIterator, Callable

from .bus import RedisStreamLedger, RedisTelemetryBus
from .envelopes import EventEnvelope, EventType, TaskSpec, derive_event_id

logger = logging.getLogger("titan.orchestrator")


@dataclass(frozen=True, slots=True)
class RouteRule:
    name: str
    stream: str
    consumer_group: str
    pattern: re.Pattern[str]
    priority: int = 100


DEFAULT_ROUTES: tuple[RouteRule, ...] = (
    RouteRule(
        name="code",
        stream="titan:tasks:code",
        consumer_group="titan-workers-code",
        pattern=re.compile(
            r"\b(code|python|bug|refactor|ast|script|api|sql|docker)\b",
            re.IGNORECASE,
        ),
        priority=10,
    ),
    RouteRule(
        name="research",
        stream="titan:tasks:research",
        consumer_group="titan-workers-research",
        pattern=re.compile(
            r"\b(search|research|compare|analyze|summarise|summarize|report)\b",
            re.IGNORECASE,
        ),
        priority=20,
    ),
    RouteRule(
        name="ops",
        stream="titan:tasks:ops",
        consumer_group="titan-workers-ops",
        pattern=re.compile(
            r"\b(inventory|order|shipping|webhook|store|arked|deploy|sync)\b",
            re.IGNORECASE,
        ),
        priority=30,
    ),
)


class TitanOrchestrator:
    def __init__(
        self,
        ledger: RedisStreamLedger,
        telemetry: RedisTelemetryBus | str | None = None,
        orchestrator_id: str = "orchestrator-1",
        incoming_stream: str = "titan:tasks:incoming",
        results_stream: str = "titan:results",
        escalations_stream: str = "titan:escalations",
        default_stream: str = "titan:tasks:general",
        default_group: str = "titan-workers-general",
        routes: tuple[RouteRule, ...] = DEFAULT_ROUTES,
        state_ttl_s: int = 86_400 * 7,
        custom_classifier: Callable[[EventEnvelope], str | None] | None = None,
        dispatch_stream: str = "titan:tasks:worker",
        worker_group: str = "titan-workers",
        result_group: str = "titan-orchestrator",
        consumer_name: str = "orchestrator",
    ) -> None:
        if isinstance(telemetry, str):
            dispatch_stream = telemetry
            telemetry = None
        self.ledger = ledger
        self.telemetry = telemetry
        self.orchestrator_id = orchestrator_id
        self.incoming_stream = incoming_stream
        self.results_stream = results_stream
        self.escalations_stream = escalations_stream
        self.default_stream = default_stream
        self.default_group = default_group
        self.routes = tuple(sorted(routes, key=lambda route: route.priority))
        self.route_by_name = {route.name: route for route in self.routes}
        self.state_ttl_s = state_ttl_s
        self.custom_classifier = custom_classifier
        self.dispatch_stream = dispatch_stream
        self.worker_group = worker_group
        self.result_group = result_group
        self.consumer_name = consumer_name

    async def _emit_telemetry(
        self, topic: str, envelope: EventEnvelope
    ) -> None:
        if self.telemetry is not None:
            await self.telemetry.emit(topic, envelope)

    def resolve_route(self, envelope: EventEnvelope) -> tuple[str, str, str]:
        explicit = envelope.payload.get("routing_key")
        if isinstance(explicit, str) and explicit in self.route_by_name:
            rule = self.route_by_name[explicit]
            return rule.name, rule.stream, rule.consumer_group
        if self.custom_classifier is not None:
            predicted = self.custom_classifier(envelope)
            if predicted and predicted in self.route_by_name:
                rule = self.route_by_name[predicted]
                return rule.name, rule.stream, rule.consumer_group
        goal = str(envelope.payload.get("goal", ""))
        for rule in self.routes:
            if rule.pattern.search(goal):
                return rule.name, rule.stream, rule.consumer_group
        return "general", self.default_stream, self.default_group

    def _state_key(self, correlation_id: str) -> str:
        return f"titan:task_state:{correlation_id}"

    async def set_task_state(
        self, correlation_id: str, **fields: str
    ) -> None:
        key = self._state_key(correlation_id)
        fields["updated_at"] = str(time.time())
        await self.ledger.client.hset(key, mapping=fields)
        await self.ledger.client.expire(key, self.state_ttl_s)

    async def get_task_state(self, correlation_id: str) -> dict[str, str]:
        return await self.ledger.client.hgetall(self._state_key(correlation_id))

    async def escalate_failure(
        self,
        correlation_id: str,
        reason: str,
        source_stream: str,
        attempts: int,
        original_payload: dict[str, object],
        event_id: str | None = None,
    ) -> None:
        escalation = EventEnvelope(
            event_type=EventType.TASK_ESCALATED,
            sender=self.orchestrator_id,
            correlation_id=correlation_id,
            event_id=event_id
            or derive_event_id(
                correlation_id,
                f"escalation:{source_stream}:{attempts}:{reason}",
            ),
            payload={
                "reason": reason,
                "source_stream": source_stream,
                "attempts": attempts,
                "original_payload": original_payload,
            },
        )
        await self.ledger.publish_once(self.escalations_stream, escalation)
        await self.set_task_state(
            correlation_id,
            status="escalated",
            error=reason,
            attempts=str(attempts),
        )
        try:
            await self._emit_telemetry(
                f"agent.escalation.{correlation_id}", escalation
            )
        except Exception:
            logger.exception(
                "Failed to emit escalation telemetry for %s", correlation_id
            )
        logger.warning(
            "Escalated task %s after %d attempts (%s): %s",
            correlation_id,
            attempts,
            source_stream,
            reason,
        )

    async def _route_loop(self) -> None:
        group = "titan-orchestrators"
        async for entry_id, envelope in self.ledger.consume(
            self.incoming_stream, group, self.orchestrator_id
        ):
            try:
                route_name, target_stream, target_group = self.resolve_route(
                    envelope
                )
                await self.ledger.ensure_group(target_stream, target_group)
                assigned = EventEnvelope(
                    event_type=EventType.TASK_ASSIGNED,
                    sender=self.orchestrator_id,
                    correlation_id=envelope.correlation_id,
                    event_id=derive_event_id(
                        envelope.event_id, f"assigned:{route_name}"
                    ),
                    payload={
                        **envelope.payload,
                        "route": route_name,
                        "target_stream": target_stream,
                    },
                )
                await self.ledger.publish_once(target_stream, assigned)
                await self.set_task_state(
                    envelope.correlation_id,
                    status="assigned",
                    route=route_name,
                    target_stream=target_stream,
                    goal=str(envelope.payload.get("goal", "")),
                    created_at=str(time.time()),
                )
                await self.ledger.ack(
                    self.incoming_stream, group, entry_id
                )
            except Exception:
                logger.exception(
                    "Failed to route incoming task %s; leaving entry pending",
                    envelope.correlation_id,
                )
                continue
            try:
                await self._emit_telemetry(
                    f"agent.telemetry.{self.orchestrator_id}", assigned
                )
            except Exception:
                logger.exception(
                    "Failed to emit routing telemetry for %s",
                    envelope.correlation_id,
                )
            logger.info(
                "Routed task %s -> %s (%s)",
                envelope.correlation_id,
                route_name,
                target_stream,
            )

    async def _results_loop(self) -> None:
        group = "titan-result-supervisors"
        async for entry_id, envelope in self.ledger.consume(
            self.results_stream, group, self.orchestrator_id
        ):
            try:
                if envelope.event_type == EventType.TASK_COMPLETED:
                    await self.set_task_state(
                        envelope.correlation_id,
                        status="completed",
                        worker=envelope.sender,
                        result=json.dumps(envelope.payload.get("result", "")),
                    )
                elif envelope.event_type == EventType.TASK_FAILED:
                    error = str(
                        envelope.payload.get("error", "Unknown worker error")
                    )
                    retryable = bool(envelope.payload.get("retryable", False))
                    await self.set_task_state(
                        envelope.correlation_id,
                        status="failed",
                        worker=envelope.sender,
                        error=error,
                    )
                    if not retryable:
                        await self.escalate_failure(
                            correlation_id=envelope.correlation_id,
                            reason=error,
                            source_stream=self.results_stream,
                            attempts=int(envelope.payload.get("attempts", 1)),
                            original_payload=envelope.payload,
                            event_id=derive_event_id(
                                envelope.event_id, "escalation"
                            ),
                        )
                await self.ledger.ack(self.results_stream, group, entry_id)
            except Exception:
                logger.exception(
                    "Failed processing result for %s; leaving entry pending",
                    envelope.correlation_id,
                )
                continue
            if envelope.event_type == EventType.TASK_COMPLETED:
                try:
                    await self._emit_telemetry(
                        f"agent.telemetry.{envelope.sender}", envelope
                    )
                except Exception:
                    logger.exception(
                        "Failed to emit result telemetry for %s",
                        envelope.correlation_id,
                    )

    async def run(self) -> None:
        await asyncio.gather(self._route_loop(), self._results_loop())

    async def submit_task(
        self, goal: str, sender: str = "orchestrator"
    ) -> EventEnvelope:
        envelope = TaskSpec(goal=goal, sender=sender).to_envelope()
        await self.ledger.publish(self.dispatch_stream, envelope)
        return envelope

    async def results(
        self,
    ) -> AsyncIterator[tuple[str, EventEnvelope]]:
        async for entry_id, envelope in self.ledger.consume(
            self.results_stream, self.result_group, self.consumer_name
        ):
            yield entry_id, envelope
            await self.ledger.ack(
                self.results_stream, self.result_group, entry_id
            )

    async def wait_for_result(
        self, correlation_id: str, timeout: float = 30.0
    ) -> EventEnvelope:
        async def wait() -> EventEnvelope:
            async with aclosing(self.results()) as results:
                async for entry_id, envelope in results:
                    if envelope.correlation_id == correlation_id:
                        await self.ledger.ack(
                            self.results_stream, self.result_group, entry_id
                        )
                        return envelope
            raise RuntimeError("Result stream ended")

        return await asyncio.wait_for(wait(), timeout=timeout)

    async def reap_stale_workers(
        self,
        consumer_name: str,
        min_idle_ms: int = 30_000,
        count: int = 100,
    ) -> list[tuple[str, EventEnvelope]]:
        return await self.ledger.claim_stale(
            self.dispatch_stream,
            self.worker_group,
            consumer_name,
            min_idle_ms,
            count,
        )


Orchestrator = TitanOrchestrator
