from __future__ import annotations

import asyncio
import hashlib
import logging
import os
from typing import AsyncIterator

import redis.asyncio as aioredis

from .envelopes import EventEnvelope, EventType, derive_event_id

logger = logging.getLogger("titan.bus")


def _redis_connection_kwargs(url: str) -> dict:
    """Build Redis connection kwargs with TLS support.

    Supports rediss:// URLs with optional certificate validation settings:
    - TITAN_REDIS_SSL_CERT_REQS: "required", "optional", or "none" (default: required)
    - TITAN_REDIS_SSL_CA_CERT: path to CA certificate
    """
    kwargs: dict = {"decode_responses": True}
    if url.startswith("rediss://"):
        cert_reqs = os.environ.get(
            "TITAN_REDIS_SSL_CERT_REQS", "required"
        ).lower()
        ssl_cert_reqs_map = {
            "required": "required",
            "optional": "optional",
            "none": "none",
        }
        kwargs["ssl_cert_reqs"] = ssl_cert_reqs_map.get(
            cert_reqs, "required"
        )
        ca_cert = os.environ.get("TITAN_REDIS_SSL_CA_CERT")
        if ca_cert:
            kwargs["ssl_ca_certs"] = ca_cert
    return kwargs


PUBLISH_ONCE_LUA = """
local existing = redis.call('HGET', KEYS[1], 'entry_id')
if existing then
    return existing
end
local fields = {}
for index = 3, #ARGV do
    fields[#fields + 1] = ARGV[index]
end
local entry_id = redis.call(
    'XADD', KEYS[2], 'MAXLEN', '~', ARGV[1], '*', unpack(fields)
)
redis.call('HSET', KEYS[1], 'entry_id', entry_id)
redis.call('EXPIRE', KEYS[1], ARGV[2])
return entry_id
"""


class RedisStreamLedger:
    def __init__(self, url: str = "redis://127.0.0.1:6379/0") -> None:
        self._url = url
        self._client: aioredis.Redis | None = None

    async def connect(self) -> None:
        if self._client is not None:
            return
        kwargs = _redis_connection_kwargs(self._url)
        client = aioredis.from_url(self._url, **kwargs)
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

    @staticmethod
    def _dedup_key(stream: str, event_id: str) -> str:
        digest = hashlib.sha256(
            f"{stream}\0{event_id}".encode("utf-8")
        ).hexdigest()
        return f"titan:dedup:{digest}"

    async def publish_once(
        self,
        stream: str,
        envelope: EventEnvelope,
        maxlen: int = 50_000,
        ttl_s: int = 86_400 * 7,
    ) -> str:
        fields = envelope.to_redis_fields()
        args: list[str | int] = [maxlen, ttl_s]
        for key, value in fields.items():
            args.extend((key, value))
        return str(
            await self.client.eval(
                PUBLISH_ONCE_LUA,
                2,
                self._dedup_key(stream, envelope.event_id),
                stream,
                *args,
            )
        )

    async def published_entry_id(
        self, stream: str, event_id: str
    ) -> str | None:
        return await self.client.hget(
            self._dedup_key(stream, event_id), "entry_id"
        )

    async def dead_letter_raw(
        self,
        stream: str,
        entry_id: str,
        fields: dict[str, str],
        error: Exception,
    ) -> None:
        envelope = EventEnvelope(
            event_type=EventType.TASK_DEAD_LETTERED,
            sender="redis-ledger",
            correlation_id=str(fields.get("correlation_id", "")),
            event_id=derive_event_id(f"{stream}:{entry_id}", "poison"),
            payload={
                "source_stream": stream,
                "entry_id": entry_id,
                "error": str(error),
                "raw": fields,
            },
        )
        await self.publish_once("titan:dlq", envelope)

    async def consume(
        self,
        stream: str,
        group: str,
        consumer: str,
        block_ms: int = 2000,
        count: int = 10,
        min_idle_ms: int | None = 30_000,
    ) -> AsyncIterator[tuple[str, EventEnvelope]]:
        await self.ensure_group(stream, group)
        while True:
            if min_idle_ms is not None:
                claimed = await self.claim_stale(
                    stream, group, consumer, min_idle_ms, count
                )
                for entry_id, envelope in claimed:
                    yield entry_id, envelope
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
                    except Exception as exc:
                        logger.exception(
                            "Failed to decode entry %s on %s", entry_id, stream
                        )
                        try:
                            await self.dead_letter_raw(
                                stream, entry_id, fields, exc
                            )
                        except Exception:
                            logger.exception(
                                "Failed to dead-letter entry %s on %s",
                                entry_id,
                                stream,
                            )
                            continue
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
            except Exception as exc:
                logger.exception(
                    "Failed to decode claimed entry %s on %s", entry_id, stream
                )
                try:
                    await self.dead_letter_raw(stream, entry_id, fields, exc)
                except Exception:
                    logger.exception(
                        "Failed to dead-letter claimed entry %s on %s",
                        entry_id,
                        stream,
                    )
                    continue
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
            kwargs = _redis_connection_kwargs(self._url)
            self._pub = aioredis.from_url(self._url, **kwargs)
        await self._pub.ping()

    async def connect_subscriber(self, topic_prefix: str = "agent.") -> None:
        if self._pubsub is not None:
            await self._pubsub.aclose()
            self._pubsub = None
        if self._sub is not None:
            await self._sub.aclose()
            self._sub = None
        kwargs = _redis_connection_kwargs(self._url)
        self._sub = aioredis.from_url(self._url, **kwargs)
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
