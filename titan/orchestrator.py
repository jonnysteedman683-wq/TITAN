from __future__ import annotations

import asyncio
from contextlib import aclosing
from typing import AsyncIterator

from .bus import RedisStreamLedger
from .envelopes import EventEnvelope, TaskSpec


class TitanOrchestrator:
    def __init__(
        self,
        ledger: RedisStreamLedger,
        dispatch_stream: str = "titan:tasks:worker",
        results_stream: str = "titan:results",
        worker_group: str = "titan-workers",
        result_group: str = "titan-orchestrator",
        consumer_name: str = "orchestrator",
    ) -> None:
        self.ledger = ledger
        self.dispatch_stream = dispatch_stream
        self.results_stream = results_stream
        self.worker_group = worker_group
        self.result_group = result_group
        self.consumer_name = consumer_name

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
            try:
                yield entry_id, envelope
            finally:
                await self.ledger.ack(
                    self.results_stream, self.result_group, entry_id
                )

    async def wait_for_result(
        self, correlation_id: str, timeout: float = 30.0
    ) -> EventEnvelope:
        async def wait() -> EventEnvelope:
            async with aclosing(self.results()) as results:
                async for _entry_id, envelope in results:
                    if envelope.correlation_id == correlation_id:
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
