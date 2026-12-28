from __future__ import annotations

import asyncio
import logging
from typing import AsyncIterator

import redis.asyncio as aioredis
import zmq
import zmq.asyncio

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


class ZmqTelemetryBus:
    def __init__(self, endpoint: str = "tcp://127.0.0.1:5555") -> None:
        self._endpoint = endpoint
        self._ctx = zmq.asyncio.Context()
        self._pub: zmq.asyncio.Socket | None = None
        self._sub: zmq.asyncio.Socket | None = None
        self._closed = False

    def bind_publisher(self) -> None:
        self._pub = self._ctx.socket(zmq.PUB)
        self._pub.setsockopt(zmq.LINGER, 0)
        self._pub.bind(self._endpoint)

    def connect_subscriber(self, topic_prefix: str = "") -> None:
        self._sub = self._ctx.socket(zmq.SUB)
        self._sub.setsockopt(zmq.LINGER, 0)
        self._sub.connect(self._endpoint)
        self._sub.setsockopt_string(zmq.SUBSCRIBE, topic_prefix)

    async def emit(self, topic: str, envelope: EventEnvelope) -> None:
        if self._pub is None:
            raise RuntimeError("Publisher socket not bound.")
        await self._pub.send_string(f"{topic} {envelope.to_json()}")

    async def listen(self) -> AsyncIterator[tuple[str, str]]:
        if self._sub is None:
            raise RuntimeError("Subscriber socket not connected.")
        while True:
            raw = await self._sub.recv_string()
            topic, _, body = raw.partition(" ")
            yield topic, body

    def close(self) -> None:
        if self._closed:
            return
        for socket in (self._pub, self._sub):
            if socket is not None:
                socket.close(linger=0)
        self._pub = None
        self._sub = None
        self._closed = True
        self._ctx.term()
