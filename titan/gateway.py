from __future__ import annotations

import asyncio
import contextlib
import json

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from pydantic import BaseModel

from .bus import RedisStreamLedger, ZmqTelemetryBus
from .envelopes import TaskSpec


class TaskRequest(BaseModel):
    goal: str
    sender: str = "api-client"


def create_gateway_app(
    ledger: RedisStreamLedger,
    telemetry: ZmqTelemetryBus,
    dispatch_stream: str = "titan:tasks:worker",
) -> FastAPI:
    app = FastAPI(title="TITAN Gateway", version="1.0.0")
    clients: set[WebSocket] = set()

    async def broadcast_telemetry() -> None:
        async for topic, body in telemetry.listen():
            try:
                event = json.loads(body)
            except json.JSONDecodeError:
                event = body
            message = json.dumps(
                {"topic": topic, "event": event}, separators=(",", ":")
            )
            stale: list[WebSocket] = []
            for websocket in list(clients):
                try:
                    await asyncio.wait_for(
                        websocket.send_text(message), timeout=1.0
                    )
                except Exception:
                    stale.append(websocket)
            for websocket in stale:
                clients.discard(websocket)

    @app.on_event("startup")
    async def _startup() -> None:
        await ledger.connect()
        telemetry.connect_subscriber("agent.")
        app.state.pump_task = asyncio.create_task(broadcast_telemetry())

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        task: asyncio.Task[None] | None = getattr(
            app.state, "pump_task", None
        )
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        await ledger.close()
        telemetry.close()

    @app.post("/tasks")
    async def submit_task(request: TaskRequest) -> dict[str, str]:
        envelope = TaskSpec(
            goal=request.goal, sender=request.sender
        ).to_envelope()
        entry_id = await ledger.publish(dispatch_stream, envelope)
        return {
            "correlation_id": envelope.correlation_id,
            "stream_entry_id": entry_id,
        }

    @app.websocket("/ws/telemetry")
    async def ws_telemetry(websocket: WebSocket) -> None:
        await websocket.accept()
        clients.add(websocket)
        try:
            while True:
                data = await websocket.receive_text()
                if data == "ping":
                    await websocket.send_text("pong")
        except WebSocketDisconnect:
            clients.discard(websocket)

    return app
