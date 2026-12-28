from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import os
from dataclasses import replace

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
from .envelopes import EventEnvelope, EventType, TaskSpec, derive_event_id
from .observability import increment, metrics_snapshot, set_gauge


ALL_SCOPES = frozenset(
    {
        "tasks:submit",
        "tasks:read",
        "telemetry:read",
        "metrics:read",
        "dlq:read",
        "dlq:replay",
    }
)


class TaskRequest(BaseModel):
    goal: str
    sender: str = "api-client"
    allowed_tools: list[str] | None = None


def _scoped_tokens() -> dict[str, frozenset[str]]:
    raw = os.environ.get("TITAN_SCOPED_TOKENS", "")
    if not raw:
        return {}
    try:
        configured = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("TITAN_SCOPED_TOKENS must be valid JSON") from exc
    if not isinstance(configured, dict):
        raise RuntimeError("TITAN_SCOPED_TOKENS must be a JSON object")
    tokens: dict[str, frozenset[str]] = {}
    for token, scopes in configured.items():
        if (
            not isinstance(token, str)
            or not token
            or not isinstance(scopes, list)
            or not all(isinstance(scope, str) for scope in scopes)
        ):
            raise RuntimeError("Invalid scoped token configuration")
        tokens[token] = frozenset(scopes)
    return tokens


def _validate_auth_config() -> None:
    if not os.environ.get("TITAN_API_TOKEN") and not _scoped_tokens():
        raise RuntimeError(
            "TITAN_API_TOKEN or TITAN_SCOPED_TOKENS must be set"
        )


def _token_equal(left: str, right: str) -> bool:
    return hmac.compare_digest(left.encode(), right.encode())


def _scopes_for_authorization(
    authorization: str | None,
) -> frozenset[str] | None:
    if not authorization or not authorization.startswith("Bearer "):
        return None
    token = authorization.removeprefix("Bearer ")
    master = os.environ.get("TITAN_API_TOKEN", "")
    if master and _token_equal(token, master):
        return ALL_SCOPES
    for candidate, scopes in _scoped_tokens().items():
        if _token_equal(token, candidate):
            return scopes
    return None


def verify_http_token(
    authorization: str | None = Header(default=None),
) -> None:
    if _scopes_for_authorization(authorization) is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing bearer token",
        )


def require_scope(scope: str):
    def dependency(
        authorization: str | None = Header(default=None),
    ) -> None:
        scopes = _scopes_for_authorization(authorization)
        if scopes is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing bearer token",
            )
        if scope not in scopes:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Missing required scope: {scope}",
            )

    return dependency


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
        _validate_auth_config()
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

    @app.get("/health", include_in_schema=False)
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/ready", dependencies=[Depends(require_scope("tasks:read"))])
    async def ready() -> dict[str, str]:
        try:
            await ledger.client.ping()
        except Exception as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Redis unavailable",
            ) from exc
        return {"status": "ready"}

    @app.get(
        "/metrics", dependencies=[Depends(require_scope("metrics:read"))]
    )
    async def metrics() -> dict[str, object]:
        try:
            groups = await ledger.client.xinfo_groups(dispatch_stream)
        except Exception:
            groups = []
        for group in groups:
            set_gauge(
                "titan.consumer.lag",
                float(group.get("lag", 0)),
                {
                    "stream": dispatch_stream,
                    "group": str(group.get("name", "")),
                },
            )
        set_gauge(
            "titan.dlq.entries",
            float(await ledger.client.xlen("titan:dlq")),
        )
        return {"metrics": metrics_snapshot()}

    @app.post(
        "/tasks", dependencies=[Depends(require_scope("tasks:submit"))]
    )
    async def submit_task(request: TaskRequest) -> dict[str, str]:
        metadata = (
            {"allowed_tools": request.allowed_tools}
            if request.allowed_tools is not None
            else {}
        )
        envelope = TaskSpec(
            goal=request.goal, sender=request.sender, metadata=metadata
        ).to_envelope()
        entry_id = await ledger.publish(dispatch_stream, envelope)
        increment("titan.tasks.submitted")
        return {
            "correlation_id": envelope.correlation_id,
            "stream_entry_id": entry_id,
        }

    @app.get(
        "/tasks/{correlation_id}",
        dependencies=[Depends(require_scope("tasks:read"))],
    )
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

    @app.get("/dlq", dependencies=[Depends(require_scope("dlq:read"))])
    async def list_dlq(
        count: int = Query(default=25, ge=1, le=200),
    ) -> dict[str, object]:
        entries = await ledger.client.xrevrange("titan:dlq", count=count)
        items = [
            {"entry_id": entry_id, "fields": fields}
            for entry_id, fields in entries
        ]
        return {"count": len(items), "items": items}

    @app.post(
        "/dlq/replay/{entry_id}",
        dependencies=[Depends(require_scope("dlq:replay"))],
    )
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
        replay_event_id = derive_event_id(
            f"{entry_id}:{original.event_id}", "replay"
        )
        replay_payload = dict(original.payload)
        replay_payload.pop("attempt", None)
        replay_payload["run_id"] = replay_event_id
        replay = replace(
            original, event_id=replay_event_id, payload=replay_payload
        )
        await ledger.client.delete(
            f"titan:retries:{original.correlation_id}"
        )
        new_id = await ledger.publish_once(dispatch_stream, replay)
        audit = EventEnvelope(
            event_type=EventType.TASK_REPLAYED,
            sender="gateway",
            correlation_id=original.correlation_id,
            event_id=derive_event_id(replay_event_id, "audit"),
            payload={
                "original_dlq_entry_id": entry_id,
                "new_stream_entry_id": new_id,
                "replayed_event_id": replay_event_id,
            },
        )
        await ledger.publish_once("titan:audit", audit)
        await ledger.client.xdel("titan:dlq", entry_id)
        increment("titan.dlq.replayed")
        return {
            "replayed_correlation_id": original.correlation_id,
            "new_stream_entry_id": new_id,
            "removed_dlq_entry_id": entry_id,
        }

    @app.websocket("/ws/telemetry")
    async def ws_telemetry(websocket: WebSocket) -> None:
        scopes = _scopes_for_authorization(
            websocket.headers.get("authorization")
        )
        if scopes is None or "telemetry:read" not in scopes:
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
