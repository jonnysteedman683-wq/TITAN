from __future__ import annotations

import asyncio
import logging
import os
import socket

from titan.agent import TitanAgent
from titan.bus import RedisStreamLedger, RedisTelemetryBus
from titan.governance import Constitution
from titan.llm import build_llm_provider
from titan.tools import build_default_registry

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)


async def main() -> None:
    role = os.environ.get("TITAN_WORKER_ROLE", "general")
    hostname = socket.gethostname()
    agent_id = os.environ.get(
        "TITAN_AGENT_ID", f"worker-{role}-{hostname}"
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
        await telemetry.aclose()


if __name__ == "__main__":
    asyncio.run(main())
