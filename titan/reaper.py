from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from dataclasses import dataclass

from .bus import RedisStreamLedger, RedisTelemetryBus
from .envelopes import (
    EventEnvelope,
    EventType,
    derive_event_id,
    event_attempt,
    event_run_id,
)
from .observability import increment
from .orchestrator import TitanOrchestrator
from .retry import RetryPolicy, RetryScheduler

logger = logging.getLogger("titan.reaper")

ReaperPolicy = RetryPolicy


@dataclass(frozen=True, slots=True)
class WatchedStream:
    stream: str
    consumer_group: str


class DeadLetterReaper:
    def __init__(
        self,
        ledger: RedisStreamLedger,
        telemetry: RedisTelemetryBus,
        orchestrator: TitanOrchestrator,
        watched_streams: list[WatchedStream],
        reaper_id: str = "reaper-1",
        retry_zset_key: str = "titan:retry_schedule",
        dlq_stream: str = "titan:dlq",
        policy: RetryPolicy | None = None,
        retry_scheduler: RetryScheduler | None = None,
    ) -> None:
        self.ledger = ledger
        self.telemetry = telemetry
        self.orchestrator = orchestrator
        self.watched_streams = watched_streams
        self.reaper_id = reaper_id
        self.retry_zset_key = retry_zset_key
        self.dlq_stream = dlq_stream
        self.policy = policy or RetryPolicy()
        self.retry_scheduler = retry_scheduler or RetryScheduler(
            ledger, self.policy, retry_zset_key
        )

    def compute_backoff_s(self, attempt: int) -> float:
        raw = min(
            self.policy.base_backoff_s * (2 ** max(0, attempt - 1)),
            self.policy.max_backoff_s,
        )
        jitter = (
            raw
            * self.policy.jitter_ratio
            * random.uniform(-1.0, 1.0)
        )
        return max(0.25, raw + jitter)

    async def _handle_reclaimed_entry(
        self,
        target: WatchedStream,
        entry_id: str,
        fields: dict[str, str],
    ) -> None:
        try:
            envelope = EventEnvelope.from_redis_fields(fields)
        except Exception as exc:
            logger.exception(
                "Corrupt entry %s on %s; sending raw payload to DLQ",
                entry_id,
                target.stream,
            )
            corrupt_envelope = EventEnvelope(
                event_type=EventType.TASK_DEAD_LETTERED,
                sender=self.reaper_id,
                correlation_id=str(fields.get("correlation_id", "")),
                event_id=derive_event_id(
                    f"{target.stream}:{entry_id}", "corrupt"
                ),
                payload={
                    "source_stream": target.stream,
                    "entry_id": entry_id,
                    "error": str(exc),
                    "raw": fields,
                },
            )
            await self.ledger.publish_once(self.dlq_stream, corrupt_envelope)
            await self.ledger.ack(
                target.stream, target.consumer_group, entry_id
            )
            return

        current_attempt = event_attempt(envelope)
        next_attempt = current_attempt + 1
        if next_attempt <= self.policy.max_retries:
            delay_s = self.compute_backoff_s(next_attempt)
            execute_at = await self.retry_scheduler.schedule(
                envelope, target.stream, next_attempt, delay_s
            )
            await self.orchestrator.set_task_state(
                envelope.correlation_id,
                status="retry_scheduled",
                attempt=str(next_attempt),
                next_retry_at=str(execute_at),
            )
            await self.ledger.ack(
                target.stream, target.consumer_group, entry_id
            )
            increment(
                "titan.retries.scheduled",
                attributes={"attempt": str(next_attempt)},
            )
            retry_event = EventEnvelope(
                event_type=EventType.TASK_RETRY_SCHEDULED,
                sender=self.reaper_id,
                correlation_id=envelope.correlation_id,
                event_id=derive_event_id(
                    event_run_id(envelope),
                    f"retry_scheduled:{next_attempt}",
                ),
                payload={
                    "source_stream": target.stream,
                    "attempt": next_attempt,
                    "max_retries": self.policy.max_retries,
                    "delay_s": round(delay_s, 2),
                },
            )
            try:
                await self.telemetry.emit(
                    f"agent.telemetry.{self.reaper_id}", retry_event
                )
            except Exception:
                logger.exception(
                    "Failed to emit retry telemetry for %s",
                    envelope.correlation_id,
                )
            logger.info(
                "Scheduled retry %d/%d for task %s on %s in %.2fs",
                next_attempt,
                self.policy.max_retries,
                envelope.correlation_id,
                target.stream,
                delay_s,
            )
            return

        dead_letter = EventEnvelope(
            event_type=EventType.TASK_DEAD_LETTERED,
            sender=self.reaper_id,
            correlation_id=envelope.correlation_id,
            event_id=derive_event_id(
                f"{target.stream}:{entry_id}", "dead-letter"
            ),
            payload={
                "source_stream": target.stream,
                "original_entry_id": entry_id,
                "attempts": current_attempt,
                "original_event": envelope.to_redis_fields(),
            },
        )
        await self.ledger.publish_once(self.dlq_stream, dead_letter)
        await self.orchestrator.escalate_failure(
            correlation_id=envelope.correlation_id,
            reason=(
                f"Exceeded max_retries ({self.policy.max_retries}) "
                "via XAUTOCLAIM idle timeout"
            ),
            source_stream=target.stream,
            attempts=current_attempt,
            original_payload=envelope.payload,
            event_id=derive_event_id(dead_letter.event_id, "escalation"),
        )
        await self.ledger.ack(
            target.stream, target.consumer_group, entry_id
        )
        increment("titan.dlq.entries")

    async def reap_stream_once(self, target: WatchedStream) -> int:
        await self.ledger.ensure_group(target.stream, target.consumer_group)
        cursor = "0-0"
        reclaimed_total = 0
        while True:
            response = await self.ledger.client.xautoclaim(
                name=target.stream,
                groupname=target.consumer_group,
                consumername=self.reaper_id,
                min_idle_time=self.policy.min_idle_ms,
                start_id=cursor,
                count=self.policy.claim_batch_size,
            )
            if len(response) == 3:
                next_cursor, messages, deleted_ids = response
            elif len(response) == 2:
                next_cursor, messages = response
                deleted_ids = []
            else:
                raise RuntimeError("Unexpected XAUTOCLAIM response")
            for deleted_id in deleted_ids or ():
                await self.ledger.ack(
                    target.stream, target.consumer_group, deleted_id
                )
            for entry_id, fields in messages or ():
                reclaimed_total += 1
                await self._handle_reclaimed_entry(
                    target, entry_id, fields
                )
            if not next_cursor or next_cursor == "0-0":
                break
            cursor = next_cursor
        return reclaimed_total

    async def _reap_loop(self) -> None:
        while True:
            for target in self.watched_streams:
                try:
                    await self.reap_stream_once(target)
                except Exception:
                    logger.exception(
                        "Error reaping stream %s (%s)",
                        target.stream,
                        target.consumer_group,
                    )
            await asyncio.sleep(self.policy.poll_interval_s)

    async def dispatch_due_retries_once(self) -> int:
        due_items = await self.retry_scheduler.peek_due()
        dispatched = 0
        for raw in due_items:
            try:
                item = json.loads(raw)
                envelope = EventEnvelope.from_redis_fields(item["envelope"])
                attempt = int(item["attempt"])
                run_id = event_run_id(envelope)
                envelope.payload["run_id"] = run_id
                envelope.payload["attempt"] = attempt
                envelope.event_id = derive_event_id(
                    run_id, f"delivery:{attempt}"
                )
                await self.ledger.publish_once(
                    item["target_stream"], envelope
                )
                await self.orchestrator.set_task_state(
                    envelope.correlation_id,
                    status="requeued",
                    attempt=str(attempt),
                )
                await self.retry_scheduler.remove(raw)
                increment(
                    "titan.retries.requeued",
                    attributes={"attempt": str(attempt)},
                )
                dispatched += 1
            except Exception:
                logger.exception("Failed dispatching due retry item")
        return dispatched

    async def _retry_dispatch_loop(self) -> None:
        while True:
            await self.dispatch_due_retries_once()
            await asyncio.sleep(self.policy.retry_poll_interval_s)

    async def run(self) -> None:
        await asyncio.gather(self._reap_loop(), self._retry_dispatch_loop())
