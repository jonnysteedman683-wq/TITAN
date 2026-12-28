import pytest

from titan.scaling import (
    ScalingController,
    ScalingPolicy,
    desired_worker_count,
)


def test_desired_worker_count_scales_with_lag_and_bounds() -> None:
    policy = ScalingPolicy(
        min_workers=1,
        max_workers=5,
        target_lag=10,
        scale_up_threshold=20,
        scale_down_threshold=2,
    )

    assert desired_worker_count(2, 25, policy) == 3
    assert desired_worker_count(2, 100, policy) == 5
    assert desired_worker_count(4, 1, policy) == 3
    assert desired_worker_count(4, 0, policy) == 1
    assert desired_worker_count(2, 10, policy) == 2


@pytest.mark.asyncio
async def test_scaling_controller_reads_lag_and_resizes() -> None:
    class FakeClient:
        async def xinfo_groups(self, stream: str):
            assert stream == "titan:tasks:worker"
            return [
                {"name": "workers", "lag": "25"},
                {"name": "other", "lag": "100"},
            ]

    class FakeLedger:
        def __init__(self) -> None:
            self.client = FakeClient()

    policy = ScalingPolicy(
        min_workers=1,
        max_workers=5,
        target_lag=10,
        scale_up_threshold=20,
        scale_down_threshold=2,
    )
    controller = ScalingController(
        FakeLedger(), "titan:tasks:worker", "workers", policy
    )
    resized = []

    async def resize(count: int) -> None:
        resized.append(count)

    desired = await controller.reconcile_once(2, resize)

    assert desired == 3
    assert resized == [3]
