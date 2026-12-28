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
from .envelopes import (
    EventEnvelope,
    EventType,
    TaskSpec,
    derive_event_id,
    event_attempt,
    event_run_id,
)
from .observability import increment, log_event
from .retry import RetryPolicy, RetryScheduler

logger = logging.getLogger("titan.orchestrator")


@dataclass(frozen=True, slots=True)
class RouteRule:
    name: str
    stream: str
    consumer_group: str
    pattern: re.Pattern[str]
    priority: int = 100
    capabilities: frozenset[str] = frozenset()
    version: int = 1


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
        capabilities=frozenset(
            {
                "code",
                "python",
                "bug",
                "refactor",
                "ast",
                "script",
                "api",
                "sql",
                "docker",
            }
        ),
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
        capabilities=frozenset(
            {
                "search",
                "research",
                "compare",
                "analyze",
                "summarise",
                "summarize",
                "report",
            }
        ),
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
        capabilities=frozenset(
            {
                "inventory",
                "order",
                "shipping",
                "webhook",
                "store",
                "arked",
                "deploy",
                "sync",
            }
        ),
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
        retry_policy: RetryPolicy | None = None,
        retry_scheduler: RetryScheduler | None = None,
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
        self.retry_policy = retry_policy or RetryPolicy()
        self.retry_scheduler = retry_scheduler or RetryScheduler(
            ledger, self.retry_policy
        )

    async def _emit_telemetry(
        self, topic: str, envelope: EventEnvelope
    ) -> None:
        if self.telemetry is not None:
            await self.telemetry.emit(topic, envelope)

    def _requested_capabilities(
        self, envelope: EventEnvelope
    ) -> frozenset[str] | None:
        metadata = envelope.payload.get("metadata", {})
        raw = envelope.payload.get("capabilities")
        if raw is None and isinstance(metadata, dict):
            raw = metadata.get("capabilities")
        if raw is None:
            return None
        if isinstance(raw, str):
            raw = [raw]
        if not isinstance(raw, list) or not all(
            isinstance(item, str) for item in raw
        ):
            return frozenset()
        return frozenset(item.lower() for item in raw)

    def get_route_version(self, route_name: str) -> int:
        rule = self.route_by_name.get(route_name)
        return rule.version if rule is not None else 1

    def resolve_route(self, envelope: EventEnvelope) -> tuple[str, str, str]:
        explicit = envelope.payload.get("routing_key")
        if isinstance(explicit, str) and explicit in self.route_by_name:
            rule = self.route_by_name[explicit]
            return rule.name, rule.stream, rule.consumer_group
        requested = self._requested_capabilities(envelope)
        if requested is not None:
            matches = [
                rule
                for rule in self.routes
                if rule.capabilities & requested
            ]
            if matches:
                rule = min(
                    matches,
                    key=lambda candidate: (
                        -len(candidate.capabilities & requested),
                        candidate.priority,
                        candidate.name,
                    ),
                )
                return rule.name, rule.stream, rule.consumer_group
            return "general", self.default_stream, self.default_group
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

    async def _dead_letter_failure(
        self,
        result: EventEnvelope,
        original: EventEnvelope,
        target_stream: str,
        reason: str,
    ) -> None:
        attempt = event_attempt(original)
        dead_letter = EventEnvelope(
            event_type=EventType.TASK_DEAD_LETTERED,
            sender=self.orchestrator_id,
            correlation_id=original.correlation_id,
            event_id=derive_event_id(result.event_id, "dead_letter"),
            payload={
                "source_stream": target_stream,
                "attempts": attempt,
                "original_event": original.to_redis_fields(),
            },
        )
        await self.ledger.publish_once("titan:dlq", dead_letter)
        await self.escalate_failure(
            correlation_id=original.correlation_id,
            reason=reason,
            source_stream=target_stream,
            attempts=attempt,
            original_payload=original.payload,
            event_id=derive_event_id(dead_letter.event_id, "escalation"),
        )

    async def _handle_retryable_failure(
        self, result: EventEnvelope
    ) -> None:
        raw_original = result.payload.get("original_event")
        if not isinstance(raw_original, dict):
            await self.escalate_failure(
                correlation_id=result.correlation_id,
                reason="Retryable failure is missing its original event",
                source_stream=self.results_stream,
                attempts=int(result.payload.get("attempts", 0)),
                original_payload=result.payload,
                event_id=derive_event_id(result.event_id, "escalation"),
            )
            return
        original = EventEnvelope.from_redis_fields(raw_original)
        current_attempt = event_attempt(original)
        next_attempt = current_attempt + 1
        target_stream = original.payload.get(
            "target_stream"
        ) or result.payload.get("source_stream")
        if not isinstance(target_stream, str) or not target_stream:
            await self.escalate_failure(
                correlation_id=result.correlation_id,
                reason="Retryable failure is missing its target stream",
                source_stream=self.results_stream,
                attempts=current_attempt,
                original_payload=original.payload,
                event_id=derive_event_id(result.event_id, "escalation"),
            )
            return
        if next_attempt > self.retry_policy.max_retries:
            await self._dead_letter_failure(
                result,
                original,
                target_stream,
                f"Exceeded max_retries ({self.retry_policy.max_retries}) "
                "via worker failure",
            )
            return
        delay_s = self.retry_policy.compute_backoff_s(next_attempt)
        execute_at = await self.retry_scheduler.schedule(
            original, target_stream, next_attempt, delay_s
        )
        await self.set_task_state(
            original.correlation_id,
            status="retry_scheduled",
            attempt=str(next_attempt),
            next_retry_at=str(execute_at),
        )
        retry_event = EventEnvelope(
            event_type=EventType.TASK_RETRY_SCHEDULED,
            sender=self.orchestrator_id,
            correlation_id=original.correlation_id,
            event_id=derive_event_id(result.event_id, "retry_scheduled"),
            payload={
                "source_stream": target_stream,
                "attempt": next_attempt,
                "max_retries": self.retry_policy.max_retries,
                "delay_s": round(delay_s, 2),
            },
        )
        try:
            await self._emit_telemetry(
                f"agent.telemetry.{self.orchestrator_id}", retry_event
            )
        except Exception:
            logger.exception(
                "Failed to emit retry telemetry for %s",
                original.correlation_id,
            )

    async def delegate_task(
        self,
        envelope: EventEnvelope,
        target_route: str,
        reason: str | None = None,
    ) -> EventEnvelope:
        rule = self.route_by_name.get(target_route)
        if rule is None:
            raise ValueError(f"Unknown route: {target_route}")
        parent_run_id = event_run_id(envelope)
        child_run_id = derive_event_id(
            parent_run_id, f"delegated:{target_route}"
        )
        payload = {
            **envelope.payload,
            "run_id": child_run_id,
            "parent_run_id": parent_run_id,
            "route": target_route,
            "route_version": rule.version,
            "target_stream": rule.stream,
        }
        payload.pop("attempt", None)
        if reason is not None:
            payload["delegation_reason"] = reason
        delegated = EventEnvelope(
            event_type=EventType.TASK_DELEGATED,
            sender=self.orchestrator_id,
            correlation_id=envelope.correlation_id,
            event_id=derive_event_id(child_run_id, "delivery:0"),
            payload=payload,
        )
        await self.ledger.ensure_group(rule.stream, rule.consumer_group)
        await self.ledger.publish_once(rule.stream, delegated)
        await self.set_task_state(
            envelope.correlation_id,
            status="delegated",
            route=target_route,
            route_version=str(rule.version),
            target_stream=rule.stream,
            parent_run_id=parent_run_id,
            delegation_reason=str(reason or ""),
        )
        try:
            await self._emit_telemetry(
                f"agent.telemetry.{self.orchestrator_id}", delegated
            )
        except Exception:
            logger.exception(
                "Failed to emit delegation telemetry for %s",
                envelope.correlation_id,
            )
        return delegated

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
                run_id = event_run_id(envelope)
                assigned = EventEnvelope(
                    event_type=EventType.TASK_ASSIGNED,
                    sender=self.orchestrator_id,
                    correlation_id=envelope.correlation_id,
                    event_id=derive_event_id(run_id, "delivery:0"),
                    payload={
                        **envelope.payload,
                        "run_id": run_id,
                        "route": route_name,
                        "route_version": self.get_route_version(route_name),
                        "target_stream": target_stream,
                    },
                )
                await self.ledger.publish_once(target_stream, assigned)
                await self.set_task_state(
                    envelope.correlation_id,
                    status="assigned",
                    route=route_name,
                    route_version=str(self.get_route_version(route_name)),
                    target_stream=target_stream,
                    goal=str(envelope.payload.get("goal", "")),
                    created_at=str(time.time()),
                )
                await self.ledger.ack(
                    self.incoming_stream, group, entry_id
                )
                increment(
                    "titan.tasks.assigned",
                    attributes={"route": route_name},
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
            log_event(
                logger,
                "Task routed",
                envelope.correlation_id,
                route=route_name,
                target_stream=target_stream,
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
                    if retryable:
                        await self._handle_retryable_failure(envelope)
                    else:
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
                increment(
                    "titan.results.processed",
                    attributes={"event_type": envelope.event_type.value},
                )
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
