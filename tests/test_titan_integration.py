from __future__ import annotations

import asyncio
import json
import os
from urllib.parse import urlparse

import httpx
import pytest
import pytest_asyncio
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient

from titan.bus import RedisStreamLedger, RedisTelemetryBus
from titan.envelopes import EventEnvelope, EventType
from titan.gateway import create_gateway_app
from titan.orchestrator import DEFAULT_ROUTES, TitanOrchestrator
from titan.reaper import DeadLetterReaper, ReaperPolicy, WatchedStream

TEST_REDIS_URL = os.environ.get(
    "TEST_REDIS_URL", "redis://127.0.0.1:6379/15"
)
TEST_API_TOKEN = "test-titan-bearer-token-32bytes-ok"


def _assert_isolated_database() -> None:
    if urlparse(TEST_REDIS_URL).path.lstrip("/") != "15":
        raise RuntimeError("TEST_REDIS_URL must identify Redis DB 15")


class RecordingTelemetry:
    def __init__(self) -> None:
        self.events: list[tuple[str, EventEnvelope]] = []

    async def emit(self, topic: str, envelope: EventEnvelope) -> None:
        self.events.append((topic, envelope))

    async def connect_subscriber(self, topic_prefix: str = "agent.") -> None:
        return None

    async def listen(self):
        if False:
            yield "", ""

    async def close(self) -> None:
        return None


@pytest_asyncio.fixture
async def ledger():
    _assert_isolated_database()
    store = RedisStreamLedger(TEST_REDIS_URL)
    await store.connect()
    try:
        await store.client.flushdb()
        yield store
    finally:
        await store.client.flushdb()
        await store.close()


@pytest.fixture
def telemetry() -> RecordingTelemetry:
    return RecordingTelemetry()


@pytest.fixture
def orchestrator(
    ledger: RedisStreamLedger, telemetry: RecordingTelemetry
) -> TitanOrchestrator:
    return TitanOrchestrator(
        ledger=ledger,
        telemetry=telemetry,
        incoming_stream="titan:tasks:incoming",
        results_stream="titan:results",
        escalations_stream="titan:escalations",
    )


@pytest.fixture
def reaper(
    ledger: RedisStreamLedger,
    telemetry: RecordingTelemetry,
    orchestrator: TitanOrchestrator,
) -> DeadLetterReaper:
    watched = [
        WatchedStream(stream=route.stream, consumer_group=route.consumer_group)
        for route in DEFAULT_ROUTES
    ] + [
        WatchedStream(
            stream="titan:tasks:general",
            consumer_group="titan-workers-general",
        )
    ]
    return DeadLetterReaper(
        ledger=ledger,
        telemetry=telemetry,
        orchestrator=orchestrator,
        watched_streams=watched,
        policy=ReaperPolicy(
            min_idle_ms=10,
            poll_interval_s=0.05,
            retry_poll_interval_s=0.05,
            max_retries=2,
            base_backoff_s=0.25,
            max_backoff_s=1.0,
            jitter_ratio=0.0,
        ),
    )


@pytest.fixture
def gateway_app(
    ledger: RedisStreamLedger,
    telemetry: RecordingTelemetry,
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv("TITAN_API_TOKEN", TEST_API_TOKEN)
    return create_gateway_app(
        ledger=ledger,
        telemetry=telemetry,
        dispatch_stream="titan:tasks:incoming",
    )


@pytest.mark.asyncio
async def test_publish_once_deduplicates_stream_entries(
    ledger: RedisStreamLedger,
) -> None:
    envelope = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test",
        payload={"goal": "publish once"},
        event_id="event-once",
    )

    first = await ledger.publish_once("titan:test:once", envelope)
    second = await ledger.publish_once("titan:test:once", envelope)

    assert first == second
    assert await ledger.client.xlen("titan:test:once") == 1
    assert (
        await ledger.published_entry_id("titan:test:once", envelope.event_id)
        == first
    )


@pytest.mark.asyncio
async def test_consume_dead_letters_malformed_entry(
    ledger: RedisStreamLedger,
) -> None:
    stream = "titan:test:poison"
    group = "titan-test-poison"
    await ledger.ensure_group(stream, group)
    await ledger.client.xadd(stream, {"event_id": "missing-fields"})
    consumer = ledger.consume(stream, group, "test-consumer")
    pending = asyncio.create_task(anext(consumer))
    try:
        for _ in range(40):
            if await ledger.client.xlen("titan:dlq") == 1:
                break
            await asyncio.sleep(0.05)
        entries = await ledger.client.xrange("titan:dlq", count=5)
        assert len(entries) == 1
        _entry_id, fields = entries[0]
        dead_letter = EventEnvelope.from_redis_fields(fields)
        assert dead_letter.event_type == EventType.TASK_DEAD_LETTERED
        assert dead_letter.payload["source_stream"] == stream
        pending_state = await ledger.client.xpending(stream, group)
        assert pending_state["pending"] == 0
    finally:
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        await consumer.aclose()


@pytest.mark.asyncio
async def test_consume_recovers_stale_pending_entry(
    ledger: RedisStreamLedger,
) -> None:
    stream = "titan:test:recovery"
    group = "titan-test-recovery"
    await ledger.ensure_group(stream, group)
    envelope = EventEnvelope(
        event_type=EventType.TASK_ASSIGNED,
        sender="test",
        payload={"goal": "recover me"},
    )
    await ledger.publish(stream, envelope)
    await ledger.client.xreadgroup(
        groupname=group,
        consumername="crashed-worker",
        streams={stream: ">"},
        count=1,
    )
    await asyncio.sleep(0.03)
    consumer = ledger.consume(
        stream, group, "recovery-worker", block_ms=10, min_idle_ms=10
    )
    try:
        entry_id, recovered = await asyncio.wait_for(
            anext(consumer), timeout=2.0
        )
        assert entry_id
        assert recovered.correlation_id == envelope.correlation_id
    finally:
        await consumer.aclose()


def test_router_resolution_rules(orchestrator: TitanOrchestrator) -> None:
    explicit = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test",
        payload={"goal": "Summarise this report", "routing_key": "code"},
    )
    assert orchestrator.resolve_route(explicit) == (
        "code",
        "titan:tasks:code",
        "titan-workers-code",
    )

    research = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test",
        payload={
            "goal": "Compare Q3 revenue trends and summarize"
        },
    )
    assert orchestrator.resolve_route(research)[0] == "research"

    ops = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test",
        payload={"goal": "Sync Arked inventory webhook"},
    )
    assert orchestrator.resolve_route(ops)[0] == "ops"

    general = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="test",
        payload={"goal": "Draft a friendly meeting agenda"},
    )
    assert orchestrator.resolve_route(general) == (
        "general",
        "titan:tasks:general",
        "titan-workers-general",
    )


@pytest.mark.asyncio
async def test_orchestrator_routes_and_persists_state(
    ledger: RedisStreamLedger, orchestrator: TitanOrchestrator
) -> None:
    incoming = EventEnvelope(
        event_type=EventType.TASK_SUBMITTED,
        sender="cli",
        payload={"goal": "Refactor Python AST validator"},
    )
    await ledger.publish("titan:tasks:incoming", incoming)
    route_task = asyncio.create_task(orchestrator._route_loop())
    try:
        for _ in range(40):
            state = await orchestrator.get_task_state(
                incoming.correlation_id
            )
            if state.get("status") == "assigned":
                break
            await asyncio.sleep(0.05)
        state = await orchestrator.get_task_state(incoming.correlation_id)
        assert state["status"] == "assigned"
        assert state["route"] == "code"
        assert state["target_stream"] == "titan:tasks:code"
        entries = await ledger.client.xrange("titan:tasks:code", count=5)
        assert len(entries) == 1
        _entry_id, fields = entries[0]
        assigned = EventEnvelope.from_redis_fields(fields)
        assert assigned.correlation_id == incoming.correlation_id
        assert assigned.event_type == EventType.TASK_ASSIGNED
    finally:
        route_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await route_task


@pytest.mark.asyncio
async def test_xautoclaim_retries_with_backoff_then_dead_letters(
    ledger: RedisStreamLedger,
    orchestrator: TitanOrchestrator,
    reaper: DeadLetterReaper,
    telemetry: RecordingTelemetry,
) -> None:
    target = WatchedStream(
        stream="titan:tasks:code",
        consumer_group="titan-workers-code",
    )
    await ledger.ensure_group(target.stream, target.consumer_group)
    envelope = EventEnvelope(
        event_type=EventType.TASK_ASSIGNED,
        sender="orchestrator-1",
        payload={"goal": "Simulated stuck task", "route": "code"},
    )
    await ledger.publish(target.stream, envelope)
    await ledger.client.xreadgroup(
        groupname=target.consumer_group,
        consumername="crashed-worker-1",
        streams={target.stream: ">"},
        count=1,
    )
    await asyncio.sleep(0.03)

    assert await reaper.reap_stream_once(target) == 1
    state = await orchestrator.get_task_state(envelope.correlation_id)
    assert state["status"] == "retry_scheduled"
    assert state["attempt"] == "1"
    assert await ledger.client.zcard(reaper.retry_zset_key) == 1

    await asyncio.sleep(0.30)
    dispatch_task = asyncio.create_task(reaper._retry_dispatch_loop())
    try:
        for _ in range(30):
            if await ledger.client.zcard(reaper.retry_zset_key) == 0:
                break
            await asyncio.sleep(0.05)
    finally:
        dispatch_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await dispatch_task

    state = await orchestrator.get_task_state(envelope.correlation_id)
    assert state["status"] == "requeued"
    assert state["attempt"] == "1"

    await ledger.client.xreadgroup(
        groupname=target.consumer_group,
        consumername="crashed-worker-2",
        streams={target.stream: ">"},
        count=1,
    )
    await asyncio.sleep(0.03)
    assert await reaper.reap_stream_once(target) == 1
    state = await orchestrator.get_task_state(envelope.correlation_id)
    assert state["status"] == "retry_scheduled"
    assert state["attempt"] == "2"

    await asyncio.sleep(0.55)
    dispatch_task = asyncio.create_task(reaper._retry_dispatch_loop())
    try:
        for _ in range(30):
            if await ledger.client.zcard(reaper.retry_zset_key) == 0:
                break
            await asyncio.sleep(0.05)
    finally:
        dispatch_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await dispatch_task

    await ledger.client.xreadgroup(
        groupname=target.consumer_group,
        consumername="crashed-worker-3",
        streams={target.stream: ">"},
        count=1,
    )
    await asyncio.sleep(0.03)
    assert await reaper.reap_stream_once(target) == 1

    dlq_entries = await ledger.client.xrange("titan:dlq", count=5)
    assert len(dlq_entries) == 1
    _entry_id, dlq_fields = dlq_entries[0]
    dlq_envelope = EventEnvelope.from_redis_fields(dlq_fields)
    assert dlq_envelope.correlation_id == envelope.correlation_id
    assert dlq_envelope.event_type == EventType.TASK_DEAD_LETTERED
    assert dlq_envelope.payload["attempts"] == 2

    escalation_entries = await ledger.client.xrange(
        "titan:escalations", count=5
    )
    assert len(escalation_entries) == 1
    assert any(
        topic.startswith("agent.escalation.")
        for topic, _envelope in telemetry.events
    )
    state = await orchestrator.get_task_state(envelope.correlation_id)
    assert state["status"] == "escalated"


@pytest.mark.asyncio
async def test_gateway_auth_and_dlq_replay(
    ledger: RedisStreamLedger, gateway_app
) -> None:
    transport = httpx.ASGITransport(app=gateway_app)
    auth_headers = {"Authorization": f"Bearer {TEST_API_TOKEN}"}
    async with httpx.AsyncClient(
        transport=transport, base_url="http://127.0.0.1:8080"
    ) as client:
        response = await client.post("/tasks", json={"goal": "hello"})
        assert response.status_code == 401

        response = await client.get(
            "/dlq", headers={"Authorization": "Bearer wrong-token"}
        )
        assert response.status_code == 401

        response = await client.post(
            "/tasks",
            headers=auth_headers,
            json={"goal": "Write a Python unit test"},
        )
        assert response.status_code == 200
        correlation_id = response.json()["correlation_id"]
        assert correlation_id

        original = EventEnvelope(
            event_type=EventType.TASK_SUBMITTED,
            sender="test",
            payload={"goal": "Recovered task"},
        )
        await ledger.client.hset(
            f"titan:retries:{original.correlation_id}", "attempts", 3
        )
        dead_letter = EventEnvelope(
            event_type=EventType.TASK_DEAD_LETTERED,
            sender="reaper-1",
            correlation_id=original.correlation_id,
            payload={
                "original_event": original.to_redis_fields(),
                "attempts": 3,
            },
        )
        dlq_id = await ledger.publish("titan:dlq", dead_letter)

        dlq_list = await client.get("/dlq?count=10", headers=auth_headers)
        assert dlq_list.status_code == 200
        assert dlq_list.json()["count"] == 1

        replay_response = await client.post(
            f"/dlq/replay/{dlq_id}", headers=auth_headers
        )
        assert replay_response.status_code == 200
        assert (
            replay_response.json()["replayed_correlation_id"]
            == original.correlation_id
        )
        assert (
            await ledger.client.exists(
                f"titan:retries:{original.correlation_id}"
            )
            == 0
        )
        assert await ledger.client.xlen("titan:dlq") == 0


def test_gateway_websocket_auth(
    gateway_app,
    ledger: RedisStreamLedger,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def skip_connect() -> None:
        pass

    async def skip_close() -> None:
        pass

    with monkeypatch.context() as patch:
        patch.setattr(ledger, "connect", skip_connect)
        patch.setattr(ledger, "close", skip_close)
        with TestClient(gateway_app) as client:
            with pytest.raises(WebSocketDisconnect) as error:
                with client.websocket_connect("/ws/telemetry"):
                    pass
            assert error.value.code == 1008

            with client.websocket_connect(
                f"/ws/telemetry?token={TEST_API_TOKEN}"
            ) as websocket:
                websocket.send_text("ping")
                assert websocket.receive_text() == "pong"


@pytest.mark.asyncio
async def test_redis_telemetry_pubsub_roundtrip() -> None:
    bus = RedisTelemetryBus(TEST_REDIS_URL)
    await bus.connect_publisher()
    await bus.connect_subscriber("agent.")
    envelope = EventEnvelope(
        event_type=EventType.HEARTBEAT,
        sender="worker-code-1",
        payload={"status": "alive"},
    )

    async def receive_one() -> tuple[str, str]:
        async for topic, body in bus.listen():
            return topic, body
        raise AssertionError("Pub/Sub stream ended unexpectedly")

    receive_task = asyncio.create_task(receive_one())
    try:
        await asyncio.sleep(0.05)
        await bus.emit("agent.heartbeat.worker-code-1", envelope)
        topic, body = await asyncio.wait_for(receive_task, timeout=2.0)
        assert topic == "agent.heartbeat.worker-code-1"
        decoded = json.loads(body)
        assert decoded["sender"] == "worker-code-1"
        assert decoded["event_type"] == EventType.HEARTBEAT.value
    finally:
        if not receive_task.done():
            receive_task.cancel()
        await bus.close()
