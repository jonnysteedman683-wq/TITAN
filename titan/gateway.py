from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import logging
import os
import time
from dataclasses import replace
from collections import defaultdict

from fastapi import (
    FastAPI,
    Depends,
    Header,
    HTTPException,
    Query,
    WebSocket,
    WebSocketDisconnect,
    status,
    Request,
)
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from .bus import RedisStreamLedger, RedisTelemetryBus
from .envelopes import EventEnvelope, EventType, TaskSpec, derive_event_id
from .observability import increment, log_event, metrics_snapshot, set_gauge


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

logger = logging.getLogger("titan.gateway")


def _client_host(request: Request) -> str:
    return request.client.host if request.client else "unknown"


MAX_TASK_GOAL_LENGTH = 100_000  # 100KB
MAX_ALLOWED_TOOLS = 50


class TaskRequest(BaseModel):
    goal: str
    sender: str = "api-client"
    allowed_tools: list[str] | None = None

    def model_post_init(self, __context) -> None:
        if len(self.goal) > MAX_TASK_GOAL_LENGTH:
            raise ValueError(
                f"Goal exceeds maximum length of {MAX_TASK_GOAL_LENGTH}"
            )
        if not self.goal.strip():
            raise ValueError("Goal must not be empty")
        if self.allowed_tools is not None:
            if len(self.allowed_tools) > MAX_ALLOWED_TOOLS:
                raise ValueError(
                    f"allowed_tools exceeds maximum of {MAX_ALLOWED_TOOLS}"
                )
            for tool in self.allowed_tools:
                if not isinstance(tool, str) or not tool.strip():
                    raise ValueError(
                        "allowed_tools must contain non-empty strings"
                    )


def _validate_token_strength(token: str, label: str = "token") -> None:
    """Validate that a token meets minimum security requirements."""
    if len(token) < 16:
        raise RuntimeError(
            f"{label} must be at least 16 characters long"
        )
    # Check for exact weak token values (not substrings)
    weak_tokens = {
        "password",
        "secret",
        "changeme",
        "admin",
        "12345678",
        "qwerty123",
        "letmein",
    }
    if token.lower() in weak_tokens:
        raise RuntimeError(
            f"{label} is a known weak token"
        )
    # Check for common weak prefixes followed by only digits
    if token.lower().startswith(("test", "admin", "root")) and token[4:].isdigit():
        raise RuntimeError(
            f"{label} uses a weak predictable pattern"
        )


def _hash_token(token: str) -> str:
    """Hash a token using SHA-256 with a server-side salt."""
    salt = os.environ.get("TITAN_TOKEN_SALT", "titan-default-salt-change-me")
    return hmac.new(
        salt.encode(), token.encode(), "sha256"
    ).hexdigest()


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
        # Support hashed tokens: if key starts with "hash:", treat rest as hash
        if token.startswith("hash:"):
            tokens[token] = frozenset(scopes)
        else:
            _validate_token_strength(token, f"Scoped token '{token[:8]}...'")
            tokens[token] = frozenset(scopes)
    return tokens


def _validate_auth_config() -> None:
    master = os.environ.get("TITAN_API_TOKEN", "")
    master_hash = os.environ.get("TITAN_API_TOKEN_HASH", "")
    scoped = _scoped_tokens()
    if not master and not master_hash and not scoped:
        raise RuntimeError(
            "TITAN_API_TOKEN, TITAN_API_TOKEN_HASH, or TITAN_SCOPED_TOKENS must be set"
        )
    if master:
        _validate_token_strength(master, "TITAN_API_TOKEN")


def _token_equal(left: str, right: str) -> bool:
    return hmac.compare_digest(left.encode(), right.encode())


def _scopes_for_authorization(
    authorization: str | None,
) -> frozenset[str] | None:
    if not authorization or not authorization.startswith("Bearer "):
        return None
    token = authorization.removeprefix("Bearer ")
    # Check master token (plaintext)
    master = os.environ.get("TITAN_API_TOKEN", "")
    if master and _token_equal(token, master):
        return ALL_SCOPES
    # Check master token hash
    master_hash = os.environ.get("TITAN_API_TOKEN_HASH", "")
    if master_hash and _token_equal(_hash_token(token), master_hash):
        return ALL_SCOPES
    # Check scoped tokens
    for candidate, scopes in _scoped_tokens().items():
        if candidate.startswith("hash:"):
            candidate_hash = candidate[5:]  # Remove "hash:" prefix
            if _token_equal(_hash_token(token), candidate_hash):
                return scopes
        elif _token_equal(token, candidate):
            return scopes
    return None


class RateLimiter:
    """Simple in-memory token bucket rate limiter.

    Tracks request counts per client identifier (token hash or IP).
    Uses a sliding window approach.
    """

    def __init__(
        self,
        max_requests: int = 100,
        window_seconds: float = 60.0,
    ) -> None:
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._requests: dict[str, list[float]] = defaultdict(list)
        self._lock = asyncio.Lock()

    def _client_key(self, request: Request) -> str:
        # Use token hash if available, otherwise client IP
        auth = request.headers.get("authorization", "")
        if auth.startswith("Bearer "):
            token = auth.removeprefix("Bearer ")
            return hmac.new(
                b"titan-rate-limit", token.encode(), "sha256"
            ).hexdigest()[:16]
        # Fall back to client IP
        client = request.client
        if client:
            return f"ip:{client.host}"
        return "unknown"

    async def check(self, request: Request) -> None:
        key = self._client_key(request)
        now = time.time()
        async with self._lock:
            # Remove old entries outside the window
            window_start = now - self.window_seconds
            self._requests[key] = [
                ts for ts in self._requests[key] if ts > window_start
            ]
            if len(self._requests[key]) >= self.max_requests:
                increment(
                    "titan.rate_limit.exceeded",
                    attributes={"reason": "too_many_requests"},
                )
                log_event(
                    logger,
                    "Gateway rate limit exceeded",
                    level=logging.WARNING,
                    client=_client_host(request),
                    path=request.url.path,
                )
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail="Rate limit exceeded. Try again later.",
                    headers={"Retry-After": str(int(self.window_seconds))},
                )
            self._requests[key].append(now)


def verify_http_token(
    request: Request,
    authorization: str | None = Header(default=None),
) -> None:
    if _scopes_for_authorization(authorization) is None:
        log_event(
            logger,
            "Gateway authentication failed",
            level=logging.WARNING,
            client=_client_host(request),
            path=request.url.path,
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing bearer token",
        )


def require_scope(scope: str):
    def dependency(
        request: Request,
        authorization: str | None = Header(default=None),
    ) -> None:
        scopes = _scopes_for_authorization(authorization)
        if scopes is None:
            log_event(
                logger,
                "Gateway authentication failed",
                level=logging.WARNING,
                client=_client_host(request),
                path=request.url.path,
            )
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing bearer token",
            )
        if scope not in scopes:
            log_event(
                logger,
                "Gateway permission denied",
                level=logging.WARNING,
                client=_client_host(request),
                path=request.url.path,
                required_scope=scope,
            )
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Missing required scope: {scope}",
            )

    return dependency


def create_gateway_app(
    ledger: RedisStreamLedger,
    telemetry: RedisTelemetryBus,
    dispatch_stream: str = "titan:tasks:incoming",
    rate_limit_requests: int = 100,
    rate_limit_window: float = 60.0,
) -> FastAPI:
    app = FastAPI(title="TITAN Gateway", version="1.0.0")
    clients: set[WebSocket] = set()
    rate_limiter = RateLimiter(
        max_requests=rate_limit_requests,
        window_seconds=rate_limit_window,
    )

    async def rate_limit_middleware(request: Request, call_next):
        try:
            await rate_limiter.check(request)
        except HTTPException as exc:
            return JSONResponse(
                status_code=exc.status_code,
                content={"detail": exc.detail},
                headers=exc.headers,
            )
        return await call_next(request)

    app.middleware("http")(rate_limit_middleware)

    async def security_headers_middleware(request: Request, call_next):
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault(
            "Content-Security-Policy",
            "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
        )
        if request.url.scheme == "https":
            response.headers.setdefault(
                "Strict-Transport-Security",
                "max-age=31536000; includeSubDomains",
            )
        return response

    app.middleware("http")(security_headers_middleware)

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

    @app.get("/health", dependencies=[Depends(verify_http_token)], include_in_schema=False)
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
    async def replay_dlq_entry(
        entry_id: str, request: Request
    ) -> dict[str, str]:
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
        log_event(
            logger,
            "DLQ entry replayed",
            correlation_id=original.correlation_id,
            client=_client_host(request),
            entry_id=entry_id,
            new_stream_entry_id=new_id,
        )
        return {
            "replayed_correlation_id": original.correlation_id,
            "new_stream_entry_id": new_id,
            "removed_dlq_entry_id": entry_id,
        }

    @app.websocket("/ws/telemetry")
    async def ws_telemetry(websocket: WebSocket) -> None:
        # Validate origin if provided
        origin = websocket.headers.get("origin")
        allowed_origins = os.environ.get(
            "TITAN_ALLOWED_ORIGINS", ""
        ).split(",")
        allowed_origins = [o.strip() for o in allowed_origins if o.strip()]
        if origin and allowed_origins and origin not in allowed_origins:
            log_event(
                logger,
                "WebSocket origin rejected",
                level=logging.WARNING,
                client=websocket.client.host if websocket.client else "unknown",
                origin=origin,
            )
            await websocket.close(code=1008)
            return
        scopes = _scopes_for_authorization(
            websocket.headers.get("authorization")
        )
        if scopes is None or "telemetry:read" not in scopes:
            log_event(
                logger,
                "WebSocket authentication failed",
                level=logging.WARNING,
                client=websocket.client.host if websocket.client else "unknown",
                required_scope="telemetry:read",
            )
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
