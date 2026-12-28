from __future__ import annotations

import os

import uvicorn

from titan.bus import RedisStreamLedger, RedisTelemetryBus
from titan.gateway import create_gateway_app
from titan.observability import configure_logging

configure_logging()

redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
ledger = RedisStreamLedger(redis_url)
telemetry = RedisTelemetryBus(redis_url)
app = create_gateway_app(
    ledger=ledger,
    telemetry=telemetry,
    dispatch_stream=os.environ.get(
        "TITAN_INCOMING_STREAM", "titan:tasks:incoming"
    ),
)


if __name__ == "__main__":
    uvicorn.run(
        app,
        host=os.environ.get("GATEWAY_BIND", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8080")),
    )
