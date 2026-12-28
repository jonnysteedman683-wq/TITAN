from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from dataclasses import dataclass

from .bus import RedisStreamLedger, RedisTelemetryBus
from .envelopes import EventEnvelope, EventType
from .orchestrator import TitanOrchestrator

logger = logging.getLogger("titan.reaper")

POP_DUE_RETRIES_LUA = """
local items = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
if #items > 0 then
    redis.call('ZREM', KEYS[1], unpack(items))
end
return items
"""


@dataclass(frozen=True, slots=True)
class ReaperPolicy:
    min_idle_ms: int = 30_000
    poll_interval_s: float = 2.0
    retry_poll_interval_s: float = 0.5
    max_retries: int = 3
    base_backoff_s: float = 2.0
    max_backoff_s: float = 60.0
    jitter_ratio: float = 0.2
    claim_batch_size: int = 50
    retry_meta_ttl_s: int = 86_400 * 7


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
        policy: ReaperPolicy | None = None,
    ) -> None:
        self.ledger = ledger
        self.telemetry = telemetry
        self.orchestrator = orchestrator
        self.watched_streams = watched_streams
        self.reaper_id = reaper_id
        self.retry_zset_key = retry_zset_key
        self.dlq_stream = dlq_stream
        self.policy = policy or ReaperPolicy()
        self._pop_due_sha: str | None = None

    def _retry_meta_key(self, correlation_id: str) -> str:
        return f"titan:retries:{correlation_id}"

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

    async def _next_attempt(self, correlation_id: str) -> int:
        key = self._retry_meta_key(correlation_id)
        attempt = await self.ledger.client.hincrby(key, "attempts", 1)
        await self.ledger.client.expire(key, self.policy.retry_meta_ttl_s)
        return int(attempt)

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
                payload={
                    "source_stream": target.stream,
                    "entry_id": entry_id,
                    "error": str(exc),
                    "raw": fields,
                },
            )
            await self.ledger.publish(self.dlq_stream, corrupt_envelope)
            await self.ledger.ack(
                target.stream, target.consumer_group, entry_id
            )
            return

        attempt = await self._next_attempt(envelope.correlation_id)
        if attempt <= self.policy.max_retries:
            delay_s = self.compute_backoff_s(attempt)
            execute_at = time.time() + delay_s
            scheduled_payload = json.dumps(
                {
                    "target_stream": target.stream,
                    "attempt": attempt,
                    "envelope": envelope.to_redis_fields(),
                },
                separators=(",", ":"),
            )
            await self.ledger.client.zadd(
                self.retry_zset_key, {scheduled_payload: execute_at}
            )
            await self.ledger.ack(
                target.stream, target.consumer_group, entry_id
            )
            retry_event = EventEnvelope(
                event_type=EventType.TASK_RETRY_SCHEDULED,
                sender=self.reaper_id,
                correlation_id=envelope.correlation_id,
                payload={
                    "source_stream": target.stream,
                    "attempt": attempt,
                    "max_retries": self.policy.max_retries,
                    "delay_s": round(delay_s, 2),
                },
            )
            await self.telemetry.emit(
                f"agent.telemetry.{self.reaper_id}", retry_event
            )
            await self.orchestrator.set_task_state(
                envelope.correlation_id,
                status="retry_scheduled",
                attempt=str(attempt),
                next_retry_at=str(execute_at),
            )
            logger.info(
                "Scheduled retry %d/%d for task %s on %s in %.2fs",
                attempt,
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
            payload={
                "source_stream": target.stream,
                "original_entry_id": entry_id,
                "attempts": attempt - 1,
                "original_event": envelope.to_redis_fields(),
            },
        )
        await self.ledger.publish(self.dlq_stream, dead_letter)
        await self.ledger.ack(
            target.stream, target.consumer_group, entry_id
        )
        await self.orchestrator.escalate_failure(
            correlation_id=envelope.correlation_id,
            reason=(
                f"Exceeded max_retries ({self.policy.max_retries}) "
                "via XAUTOCLAIM idle timeout"
            ),
            source_stream=target.stream,
            attempts=attempt - 1,
            original_payload=envelope.payload,
        )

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
        if self._pop_due_sha is None:
            self._pop_due_sha = await self.ledger.client.script_load(
                POP_DUE_RETRIES_LUA
            )
        due_items: list[str] = await self.ledger.client.evalsha(
            self._pop_due_sha,
            1,
            self.retry_zset_key,
            str(time.time()),
            str(self.policy.claim_batch_size),
        )
        for raw in due_items:
            try:
                item = json.loads(raw)
                envelope = EventEnvelope.from_redis_fields(item["envelope"])
                envelope.payload["attempt"] = item["attempt"]
                await self.ledger.publish(item["target_stream"], envelope)
                await self.orchestrator.set_task_state(
                    envelope.correlation_id,
                    status="requeued",
                    attempt=str(item["attempt"]),
                )
            except Exception:
                logger.exception("Failed dispatching due retry item")
        return len(due_items)

    async def _retry_dispatch_loop(self) -> None:
        while True:
            await self.dispatch_due_retries_once()
            await asyncio.sleep(self.policy.retry_poll_interval_s)

    async def run(self) -> None:
        await asyncio.gather(self._reap_loop(), self._retry_dispatch_loop())
