from __future__ import annotations

import asyncio
import logging
from typing import Any, AsyncIterator

import redis.asyncio as aioredis

from .envelopes import EventEnvelope

logger = logging.getLogger("titan.bus")


class RedisStreamLedger:
    def __init__(self, url: str = "redis://127.0.0.1:6379/0") -> None:
        self._url = url
        self._client: aioredis.Redis | None = None

    async def connect(self) -> None:
        if self._client is None:
            self._client = aioredis.from_url(self._url, decode_responses=True)
        await self._client.ping()

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    @property
    def client(self) -> aioredis.Redis:
        if self._client is None:
            raise RuntimeError("RedisStreamLedger is not connected.")
        return self._client

    async def ensure_group(self, stream: str, group: str) -> None:
        try:
            await self.client.xgroup_create(stream, group, id="0", mkstream=True)
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def publish(
        self, stream: str, envelope: EventEnvelope, maxlen: int = 50_000
    ) -> str:
        return await self.client.xadd(
            stream,
            envelope.to_redis_fields(),
            maxlen=maxlen,
            approximate=True,
        )

    async def consume(
        self,
        stream: str,
        group: str,
        consumer: str,
        block_ms: int = 2000,
        count: int = 10,
    ) -> AsyncIterator[tuple[str, EventEnvelope]]:
        await self.ensure_group(stream, group)
        while True:
            response = await self.client.xreadgroup(
                groupname=group,
                consumername=consumer,
                streams={stream: ">"},
                count=count,
                block=block_ms,
            )
            if not response:
                await asyncio.sleep(0)
                continue
            for _stream_name, entries in response:
                for entry_id, fields in entries:
                    try:
                        envelope = EventEnvelope.from_redis_fields(fields)
                    except Exception:
                        logger.exception(
                            "Failed to decode entry %s on %s", entry_id, stream
                        )
                        await self.ack(stream, group, entry_id)
                        continue
                    yield entry_id, envelope

    async def ack(self, stream: str, group: str, entry_id: str) -> None:
        await self.client.xack(stream, group, entry_id)

    async def claim_stale(
        self,
        stream: str,
        group: str,
        consumer: str,
        min_idle_ms: int = 30_000,
        count: int = 10,
    ) -> list[tuple[str, EventEnvelope]]:
        response = await self.client.xautoclaim(
            stream,
            group,
            consumer,
            min_idle_ms,
            "0-0",
            count,
        )
        entries = response[1] if len(response) > 1 else []
        claimed: list[tuple[str, EventEnvelope]] = []
        for entry_id, fields in entries:
            try:
                envelope = EventEnvelope.from_redis_fields(fields)
            except Exception:
                logger.exception(
                    "Failed to decode claimed entry %s on %s", entry_id, stream
                )
                await self.ack(stream, group, entry_id)
                continue
            claimed.append((entry_id, envelope))
        return claimed


class RedisTelemetryBus:
    def __init__(
        self,
        redis_url: str = "redis://127.0.0.1:6379/0",
        channel_prefix: str = "titan:telemetry:",
    ) -> None:
        self._redis_url = redis_url
        self._channel_prefix = channel_prefix
        self._publisher: aioredis.Redis | None = None
        self._pubsub: Any = None

    async def connect_publisher(self) -> None:
        if self._publisher is None:
            self._publisher = aioredis.from_url(
                self._redis_url, decode_responses=True
            )
        await self._publisher.ping()

    async def connect_subscriber(self, topic_prefix: str = "") -> None:
        if self._publisher is None:
            await self.connect_publisher()
        if self._pubsub is not None:
            await self._pubsub.aclose()
        self._pubsub = self._publisher.pubsub(ignore_subscribe_messages=True)
        pattern = f"{self._channel_prefix}{topic_prefix}*"
        await self._pubsub.psubscribe(pattern)

    async def emit(self, topic: str, envelope: EventEnvelope) -> None:
        if self._publisher is None:
            await self.connect_publisher()
        await self._publisher.publish(
            f"{self._channel_prefix}{topic}", envelope.to_json()
        )

    async def listen(self) -> AsyncIterator[tuple[str, str]]:
        if self._pubsub is None:
            raise RuntimeError("Subscriber not connected.")
        async for message in self._pubsub.listen():
            if message.get("type") != "pmessage":
                continue
            channel = message["channel"]
            data = message["data"]
            if isinstance(channel, bytes):
                channel = channel.decode("utf-8")
            if isinstance(data, bytes):
                data = data.decode("utf-8")
            if channel.startswith(self._channel_prefix):
                topic = channel[len(self._channel_prefix) :]
            else:
                topic = channel
            yield topic, data

    async def aclose(self) -> None:
        if self._pubsub is not None:
            await self._pubsub.aclose()
            self._pubsub = None
        if self._publisher is not None:
            await self._publisher.aclose()
            self._publisher = None
