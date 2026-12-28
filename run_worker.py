from __future__ import annotations

import asyncio
import os

from titan.agent import TitanAgent
from titan.bus import RedisStreamLedger, RedisTelemetryBus
from titan.governance import Constitution
from titan.identity import unique_consumer_id
from titan.llm import build_llm_provider
from titan.observability import configure_logging
from titan.tools import build_default_registry

configure_logging()


async def main() -> None:
    role = os.environ.get("TITAN_WORKER_ROLE", "general")
    agent_id = os.environ.get(
        "TITAN_AGENT_ID", unique_consumer_id("worker", role)
    )
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
    ledger = RedisStreamLedger(redis_url)
    telemetry = RedisTelemetryBus(redis_url)
    await ledger.connect()
    await telemetry.connect_publisher()
    llm = build_llm_provider()
    constitution = Constitution.load(os.environ.get("SOUL_PATH", "SOUL.md"))
    tools = build_default_registry()
    agent = TitanAgent(
        agent_id=agent_id,
        ledger=ledger,
        telemetry=telemetry,
        tools=tools,
        llm=llm,
        constitution=constitution,
        inbox_stream=f"titan:tasks:{role}",
        results_stream=os.environ.get(
            "TITAN_RESULTS_STREAM", "titan:results"
        ),
        consumer_group=f"titan-workers-{role}",
        max_steps=int(os.environ.get("TITAN_MAX_STEPS", "8")),
    )
    try:
        await agent.run()
    finally:
        if hasattr(llm, "aclose"):
            await llm.aclose()
        await ledger.close()
        await telemetry.close()


if __name__ == "__main__":
    asyncio.run(main())
