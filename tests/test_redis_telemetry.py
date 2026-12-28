from titan.bus import RedisTelemetryBus
from titan.envelopes import EventEnvelope, EventType


class FakePubSub:
    def __init__(self) -> None:
        self.patterns = []
        self.messages = []
        self.closed = False

    async def psubscribe(self, pattern: str) -> None:
        self.patterns.append(pattern)

    async def listen(self):
        for message in self.messages:
            yield message

    async def aclose(self) -> None:
        self.closed = True


class FakeRedisClient:
    def __init__(self) -> None:
        self.pubsub_instance = FakePubSub()
        self.published = []
        self.pinged = False
        self.closed = False

    async def ping(self) -> None:
        self.pinged = True

    def pubsub(self, ignore_subscribe_messages: bool) -> FakePubSub:
        assert ignore_subscribe_messages is True
        return self.pubsub_instance

    async def publish(self, channel: str, message: str) -> None:
        self.published.append((channel, message))

    async def aclose(self) -> None:
        self.closed = True


async def test_redis_telemetry_uses_separate_authenticated_connections(
    monkeypatch,
) -> None:
    publisher = FakeRedisClient()
    subscriber = FakeRedisClient()
    clients = iter([publisher, subscriber])
    monkeypatch.setattr(
        "titan.bus.aioredis.from_url",
        lambda url, decode_responses: next(clients),
    )
    bus = RedisTelemetryBus("redis://:test-password@redis:6379/0")

    await bus.connect_publisher()
    await bus.connect_subscriber("agent.")
    envelope = EventEnvelope(
        event_type=EventType.HEARTBEAT,
        sender="worker-test",
        payload={"status": "alive"},
    )
    await bus.emit("agent.heartbeat.worker-test", envelope)
    subscriber.pubsub_instance.messages = [
        {
            "type": "pmessage",
            "channel": "agent.heartbeat.worker-test",
            "data": envelope.to_json(),
        }
    ]
    topic, body = await anext(bus.listen())

    assert publisher.pinged is True
    assert subscriber.pinged is True
    assert subscriber.pubsub_instance.patterns == ["agent.*"]
    assert publisher.published[0][0] == "agent.heartbeat.worker-test"
    assert topic == "agent.heartbeat.worker-test"
    assert body == envelope.to_json()

    await bus.close()
    assert subscriber.pubsub_instance.closed is True
    assert subscriber.closed is True
    assert publisher.closed is True


async def test_emit_requires_publisher_connection() -> None:
    bus = RedisTelemetryBus("redis://localhost:6379/0")
    envelope = EventEnvelope(
        event_type=EventType.HEARTBEAT,
        sender="worker-test",
        payload={},
    )

    try:
        await bus.emit("agent.heartbeat.worker-test", envelope)
    except RuntimeError as error:
        assert "publisher not connected" in str(error)
    else:
        raise AssertionError("emit should require a publisher connection")
