from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import os
from dataclasses import replace
from uuid import uuid4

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
from .envelopes import EventEnvelope, TaskSpec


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
        await telemetry.close()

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

    @app.get("/tasks/{correlation_id}", dependencies=[Depends(verify_http_token)])
    async def get_task_status(correlation_id: str) -> dict[str, object]:
        state = await ledger.client.hgetall(
            f"titan:task_state:{correlation_id}"
        )
        if not state:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Task not found",
            )
        return {"correlation_id": correlation_id, "state": state}

    @app.get("/dlq", dependencies=[Depends(verify_http_token)])
    async def list_dlq(
        count: int = Query(default=25, ge=1, le=200),
    ) -> dict[str, object]:
        entries = await ledger.client.xrevrange("titan:dlq", count=count)
        items = [
            {"entry_id": entry_id, "fields": fields}
            for entry_id, fields in entries
        ]
        return {"count": len(items), "items": items}

    @app.post("/dlq/replay/{entry_id}", dependencies=[Depends(verify_http_token)])
    async def replay_dlq_entry(entry_id: str) -> dict[str, str]:
        matches = await ledger.client.xrange(
            "titan:dlq", min=entry_id, max=entry_id, count=1
        )
        if not matches:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="DLQ entry not found",
            )
        _entry_id, fields = matches[0]
        try:
            dlq_envelope = EventEnvelope.from_redis_fields(fields)
        except Exception as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Invalid DLQ envelope",
            ) from exc
        raw_original = dlq_envelope.payload.get("original_event")
        if not isinstance(raw_original, dict):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="DLQ entry has no replayable original_event",
            )
        try:
            original = EventEnvelope.from_redis_fields(raw_original)
        except Exception as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Invalid original_event in DLQ entry",
            ) from exc
        replay_event_id = uuid4().hex
        replay_payload = dict(original.payload)
        replay_payload.pop("attempt", None)
        replay_payload["run_id"] = replay_event_id
        replay = replace(
            original, event_id=replay_event_id, payload=replay_payload
        )
        await ledger.client.delete(
            f"titan:retries:{original.correlation_id}"
        )
        new_id = await ledger.publish(dispatch_stream, replay)
        await ledger.client.xdel("titan:dlq", entry_id)
        return {
            "replayed_correlation_id": original.correlation_id,
            "new_stream_entry_id": new_id,
            "removed_dlq_entry_id": entry_id,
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
