from __future__ import annotations

import asyncio
import logging
import math
from dataclasses import dataclass
from typing import Awaitable, Callable

from .bus import RedisStreamLedger

logger = logging.getLogger("titan.scaling")


@dataclass(frozen=True, slots=True)
class ScalingPolicy:
    min_workers: int = 1
    max_workers: int = 8
    target_lag: int = 10
    scale_up_threshold: int = 20
    scale_down_threshold: int = 2
    poll_interval_s: float = 5.0

    def __post_init__(self) -> None:
        if self.min_workers < 1 or self.max_workers < self.min_workers:
            raise ValueError("Invalid worker bounds")
        if self.target_lag < 1:
            raise ValueError("target_lag must be positive")
        if not 0 <= self.scale_down_threshold < self.target_lag:
            raise ValueError("Invalid scale-down threshold")
        if self.scale_up_threshold <= self.target_lag:
            raise ValueError("Invalid scale-up threshold")


def desired_worker_count(
    current_workers: int,
    lag: int,
    policy: ScalingPolicy | None = None,
) -> int:
    policy = policy or ScalingPolicy()
    current = max(
        policy.min_workers, min(policy.max_workers, current_workers)
    )
    if lag <= 0:
        desired = policy.min_workers
    elif lag >= policy.scale_up_threshold:
        desired = max(current, math.ceil(lag / policy.target_lag))
    elif lag <= policy.scale_down_threshold:
        desired = max(policy.min_workers, current - 1)
    else:
        desired = current
    return max(policy.min_workers, min(policy.max_workers, desired))


class ScalingController:
    def __init__(
        self,
        ledger: RedisStreamLedger,
        stream: str,
        group: str,
        policy: ScalingPolicy | None = None,
    ) -> None:
        self.ledger = ledger
        self.stream = stream
        self.group = group
        self.policy = policy or ScalingPolicy()

    async def current_lag(self) -> int:
        groups = await self.ledger.client.xinfo_groups(self.stream)
        return sum(
            max(0, int(group.get("lag", 0)))
            for group in groups
            if group.get("name") == self.group
        )

    async def reconcile_once(
        self,
        current_workers: int,
        resize: Callable[[int], Awaitable[None]],
    ) -> int:
        lag = await self.current_lag()
        desired = desired_worker_count(current_workers, lag, self.policy)
        if desired != current_workers:
            await resize(desired)
        return desired

    async def run(
        self,
        current_workers: Callable[[], int],
        resize: Callable[[int], Awaitable[None]],
    ) -> None:
        while True:
            try:
                await self.reconcile_once(current_workers(), resize)
            except Exception:
                logger.exception("Worker scaling reconciliation failed")
            await asyncio.sleep(self.policy.poll_interval_s)
