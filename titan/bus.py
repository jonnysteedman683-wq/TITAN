from __future__ import annotations

import asyncio
import logging
from typing import AsyncIterator

import redis.asyncio as aioredis

from .envelopes import EventEnvelope

logger = logging.getLogger("titan.bus")


class RedisStreamLedger:
    def __init__(self, url: str = "redis://127.0.0.1:6379/0") -> None:
        self._url = url
        self._client: aioredis.Redis | None = None

    async def connect(self) -> None:
        if self._client is not None:
            return
        client = aioredis.from_url(self._url, decode_responses=True)
        try:
            await client.ping()
        except Exception:
            await client.aclose()
            raise
        self._client = client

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
    def __init__(self, url: str) -> None:
        self._url = url
        self._pub: aioredis.Redis | None = None
        self._sub: aioredis.Redis | None = None
        self._pubsub: aioredis.client.PubSub | None = None

    async def connect_publisher(self) -> None:
        if self._pub is None:
            self._pub = aioredis.from_url(self._url, decode_responses=True)
        await self._pub.ping()

    async def connect_subscriber(self, topic_prefix: str = "agent.") -> None:
        if self._pubsub is not None:
            await self._pubsub.aclose()
            self._pubsub = None
        if self._sub is not None:
            await self._sub.aclose()
            self._sub = None
        self._sub = aioredis.from_url(self._url, decode_responses=True)
        await self._sub.ping()
        self._pubsub = self._sub.pubsub(ignore_subscribe_messages=True)
        await self._pubsub.psubscribe(f"{topic_prefix}*")

    async def emit(self, topic: str, envelope: EventEnvelope) -> None:
        if self._pub is None:
            raise RuntimeError("RedisTelemetryBus publisher not connected.")
        await self._pub.publish(topic, envelope.to_json())

    async def listen(self) -> AsyncIterator[tuple[str, str]]:
        if self._pubsub is None:
            raise RuntimeError("RedisTelemetryBus subscriber not connected.")
        async for message in self._pubsub.listen():
            if message.get("type") not in ("message", "pmessage"):
                continue
            channel = message.get("channel", "")
            data = message.get("data", "")
            if isinstance(channel, bytes):
                channel = channel.decode("utf-8")
            if isinstance(data, bytes):
                data = data.decode("utf-8")
            yield str(channel), str(data)

    async def close(self) -> None:
        if self._pubsub is not None:
            await self._pubsub.aclose()
            self._pubsub = None
        if self._sub is not None:
            await self._sub.aclose()
            self._sub = None
        if self._pub is not None:
            await self._pub.aclose()
            self._pub = None

    async def aclose(self) -> None:
        await self.close()
