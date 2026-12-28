from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import os

from fastapi import (
    FastAPI,
    Depends,
    Header,
    HTTPException,
    Query,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from pydantic import BaseModel

from .bus import RedisStreamLedger, RedisTelemetryBus
from .envelopes import TaskSpec


class TaskRequest(BaseModel):
    goal: str
    sender: str = "api-client"


def _expected_token() -> str:
    token = os.environ.get("TITAN_API_TOKEN", "")
    if not token:
        raise RuntimeError(
            "TITAN_API_TOKEN must be set before starting the gateway."
        )
    return token


def verify_http_token(
    authorization: str | None = Header(default=None),
) -> None:
    expected = f"Bearer {_expected_token()}"
    if not authorization or not hmac.compare_digest(authorization, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing bearer token",
        )


def verify_ws_token(token: str | None = Query(default=None)) -> bool:
    return bool(token) and hmac.compare_digest(token, _expected_token())


def create_gateway_app(
    ledger: RedisStreamLedger,
    telemetry: RedisTelemetryBus,
    dispatch_stream: str = "titan:tasks:incoming",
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
        _expected_token()
        await ledger.connect()
        await telemetry.connect_subscriber("agent.")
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
        await telemetry.aclose()

    @app.post("/tasks", dependencies=[Depends(verify_http_token)])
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
    async def ws_telemetry(
        websocket: WebSocket, token: str | None = Query(default=None)
    ) -> None:
        authorization = websocket.headers.get("authorization")
        if authorization is not None:
            authenticated = hmac.compare_digest(
                authorization, f"Bearer {_expected_token()}"
            )
        else:
            authenticated = verify_ws_token(token)
        if not authenticated:
            await websocket.close(code=1008)
            return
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
