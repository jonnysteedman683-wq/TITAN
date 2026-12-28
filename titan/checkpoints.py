from __future__ import annotations

import json
from typing import Any


class CheckpointStore:
    def __init__(self, client: Any, ttl_s: int = 86_400 * 7) -> None:
        self.client = client
        self.ttl_s = ttl_s

    def _key(self, correlation_id: str) -> str:
        return f"titan:checkpoint:{correlation_id}"

    async def load(self, correlation_id: str) -> dict[str, Any] | None:
        raw = await self.client.get(self._key(correlation_id))
        if raw is None:
            return None
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise ValueError("Checkpoint must contain a JSON object")
        return value

    async def save(
        self, correlation_id: str, checkpoint: dict[str, Any]
    ) -> None:
        await self.client.set(
            self._key(correlation_id),
            json.dumps(checkpoint, separators=(",", ":"), default=str),
            ex=self.ttl_s,
        )

    async def clear(self, correlation_id: str) -> None:
        await self.client.delete(self._key(correlation_id))
