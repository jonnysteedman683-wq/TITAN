from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass

from .bus import RedisStreamLedger
from .envelopes import EventEnvelope


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    min_idle_ms: int = 30_000
    poll_interval_s: float = 2.0
    retry_poll_interval_s: float = 0.5
    max_retries: int = 3
    base_backoff_s: float = 2.0
    max_backoff_s: float = 60.0
    jitter_ratio: float = 0.2
    claim_batch_size: int = 50
    retry_meta_ttl_s: int = 86_400 * 7

    def compute_backoff_s(self, attempt: int) -> float:
        raw = min(
            self.base_backoff_s * (2 ** max(0, attempt - 1)),
            self.max_backoff_s,
        )
        jitter = raw * self.jitter_ratio * random.uniform(-1.0, 1.0)
        return max(0.25, raw + jitter)


class RetryScheduler:
    def __init__(
        self,
        ledger: RedisStreamLedger,
        policy: RetryPolicy,
        retry_zset_key: str = "titan:retry_schedule",
    ) -> None:
        self.ledger = ledger
        self.policy = policy
        self.retry_zset_key = retry_zset_key

    def _retry_meta_key(self, correlation_id: str) -> str:
        return f"titan:retries:{correlation_id}"

    @staticmethod
    def _member(
        envelope: EventEnvelope, target_stream: str, attempt: int
    ) -> str:
        return json.dumps(
            {
                "target_stream": target_stream,
                "attempt": attempt,
                "envelope": envelope.to_redis_fields(),
            },
            separators=(",", ":"),
        )

    async def schedule(
        self,
        envelope: EventEnvelope,
        target_stream: str,
        attempt: int,
        delay_s: float | None = None,
    ) -> float:
        if delay_s is None:
            delay_s = self.policy.compute_backoff_s(attempt)
        execute_at = time.time() + delay_s
        member = self._member(envelope, target_stream, attempt)
        await self.ledger.client.zadd(
            self.retry_zset_key, {member: execute_at}
        )
        meta_key = self._retry_meta_key(envelope.correlation_id)
        await self.ledger.client.hset(
            meta_key, mapping={"attempts": str(attempt)}
        )
        await self.ledger.client.expire(
            meta_key, self.policy.retry_meta_ttl_s
        )
        return execute_at

    async def peek_due(self) -> list[str]:
        return await self.ledger.client.zrangebyscore(
            self.retry_zset_key,
            "-inf",
            time.time(),
            start=0,
            num=self.policy.claim_batch_size,
        )

    async def remove(self, member: str) -> None:
        await self.ledger.client.zrem(self.retry_zset_key, member)
