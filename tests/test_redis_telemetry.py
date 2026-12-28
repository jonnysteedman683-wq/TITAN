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


class FakePublisher:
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


async def test_redis_telemetry_uses_authenticated_redis_channels(monkeypatch) -> None:
    publisher = FakePublisher()
    monkeypatch.setattr(
        "titan.bus.aioredis.from_url",
        lambda url, decode_responses: publisher,
    )
    bus = RedisTelemetryBus("redis://:test-password@redis:6379/0")

    await bus.connect_subscriber("agent.")
    envelope = EventEnvelope(
        event_type=EventType.HEARTBEAT,
        sender="worker-test",
        payload={"status": "alive"},
    )
    await bus.emit("agent.heartbeat.worker-test", envelope)
    publisher.pubsub_instance.messages = [
        {
            "type": "pmessage",
            "channel": "titan:telemetry:agent.heartbeat.worker-test",
            "data": envelope.to_json(),
        }
    ]
    topic, body = await anext(bus.listen())

    assert publisher.pinged is True
    assert publisher.pubsub_instance.patterns == ["titan:telemetry:agent.*"]
    assert publisher.published[0][0] == (
        "titan:telemetry:agent.heartbeat.worker-test"
    )
    assert topic == "agent.heartbeat.worker-test"
    assert body == envelope.to_json()

    await bus.aclose()
    assert publisher.pubsub_instance.closed is True
    assert publisher.closed is True
