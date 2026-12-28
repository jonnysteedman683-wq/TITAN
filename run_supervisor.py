from __future__ import annotations

import asyncio
import os

from titan.bus import RedisStreamLedger, RedisTelemetryBus
from titan.identity import unique_consumer_id
from titan.orchestrator import DEFAULT_ROUTES, TitanOrchestrator
from titan.reaper import DeadLetterReaper, ReaperPolicy, WatchedStream
from titan.observability import configure_logging
from titan.retry import RetryScheduler

configure_logging()


async def main() -> None:
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
    ledger = RedisStreamLedger(redis_url)
    telemetry = RedisTelemetryBus(redis_url)
    await ledger.connect()
    await telemetry.connect_publisher()
    policy = ReaperPolicy(
        min_idle_ms=30_000,
        max_retries=3,
        base_backoff_s=2.0,
        max_backoff_s=60.0,
    )
    scheduler = RetryScheduler(ledger, policy)
    orchestrator = TitanOrchestrator(
        ledger=ledger,
        telemetry=telemetry,
        orchestrator_id=unique_consumer_id("orchestrator"),
        retry_policy=policy,
        retry_scheduler=scheduler,
    )
    watched = [
        WatchedStream(stream=route.stream, consumer_group=route.consumer_group)
        for route in DEFAULT_ROUTES
    ] + [
        WatchedStream(
            stream="titan:tasks:general",
            consumer_group="titan-workers-general",
        )
    ]
    reaper = DeadLetterReaper(
        ledger=ledger,
        telemetry=telemetry,
        orchestrator=orchestrator,
        watched_streams=watched,
        reaper_id=unique_consumer_id("reaper"),
        policy=policy,
        retry_scheduler=scheduler,
    )
    try:
        await asyncio.gather(orchestrator.run(), reaper.run())
    finally:
        await ledger.close()
        await telemetry.close()


if __name__ == "__main__":
    asyncio.run(main())
