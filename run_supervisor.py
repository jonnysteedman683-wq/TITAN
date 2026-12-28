from __future__ import annotations

import asyncio
import logging

from titan.bus import RedisStreamLedger, ZmqTelemetryBus
from titan.orchestrator import DEFAULT_ROUTES, TitanOrchestrator
from titan.reaper import DeadLetterReaper, ReaperPolicy, WatchedStream

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)


async def main() -> None:
    ledger = RedisStreamLedger("redis://127.0.0.1:6379/0")
    telemetry = ZmqTelemetryBus("tcp://127.0.0.1:5555")
    await ledger.connect()
    telemetry.bind_publisher()
    orchestrator = TitanOrchestrator(ledger=ledger, telemetry=telemetry)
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
        policy=ReaperPolicy(
            min_idle_ms=30_000,
            max_retries=3,
            base_backoff_s=2.0,
            max_backoff_s=60.0,
        ),
    )
    try:
        await asyncio.gather(orchestrator.run(), reaper.run())
    finally:
        await ledger.close()
        telemetry.close()


if __name__ == "__main__":
    asyncio.run(main())
