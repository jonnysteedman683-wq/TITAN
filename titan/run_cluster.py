from __future__ import annotations

import argparse
import asyncio
from typing import Any

import uvicorn

from .agent import TitanAgent
from .bus import RedisStreamLedger, ZmqTelemetryBus
from .gateway import create_gateway_app
from .governance import Constitution
from .tools import ToolRegistry, build_default_registry


class LocalEchoLLM:
    async def decide(
        self,
        system_prompt: str,
        history: list[dict[str, Any]],
        tools: list[dict[str, str]],
    ) -> dict[str, Any]:
        goal = history[0].get("content", "") if history else ""
        return {"action": "final", "content": goal}


async def run_cluster(
    redis_url: str = "redis://127.0.0.1:6379/0",
    telemetry_endpoint: str = "tcp://127.0.0.1:5555",
    workers: int = 2,
    host: str = "127.0.0.1",
    port: int = 8000,
    llm: Any = None,
) -> None:
    ledger = RedisStreamLedger(redis_url)
    telemetry = ZmqTelemetryBus(telemetry_endpoint)
    telemetry.bind_publisher()
    await ledger.connect()
    constitution = Constitution.load()
    tools = build_default_registry()
    provider = llm or LocalEchoLLM()
    agents = [
        TitanAgent(
            agent_id=f"worker-{index}",
            ledger=ledger,
            telemetry=telemetry,
            tools=tools,
            llm=provider,
            constitution=constitution,
        )
        for index in range(workers)
    ]
    agent_tasks = [asyncio.create_task(agent.run()) for agent in agents]
    app = create_gateway_app(ledger, telemetry)
    server = uvicorn.Server(
        uvicorn.Config(app, host=host, port=port, log_level="info")
    )
    try:
        await asyncio.gather(*agent_tasks, server.serve())
    finally:
        for task in agent_tasks:
            task.cancel()
        await asyncio.gather(*agent_tasks, return_exceptions=True)
        await ledger.close()
        telemetry.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a local TITAN cluster")
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379/0")
    parser.add_argument("--telemetry-endpoint", default="tcp://127.0.0.1:5555")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    try:
        asyncio.run(
            run_cluster(
                redis_url=args.redis_url,
                telemetry_endpoint=args.telemetry_endpoint,
                workers=args.workers,
                host=args.host,
                port=args.port,
            )
        )
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
