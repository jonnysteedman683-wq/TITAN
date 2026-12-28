import io
import json
import logging

from titan.observability import (
    JsonFormatter,
    increment,
    metrics_snapshot,
    observe,
)


def test_metrics_snapshot_includes_counters_and_histograms() -> None:
    increment(
        "test.observability.counter",
        2,
        {"kind": "test"},
    )
    observe(
        "test.observability.duration",
        0.25,
        {"worker": "worker-test"},
    )

    snapshot = metrics_snapshot()
    counter = next(
        metric
        for metric in snapshot
        if metric["name"] == "test.observability.counter"
    )
    histogram = next(
        metric
        for metric in snapshot
        if metric["name"] == "test.observability.duration"
    )

    assert any(
        point["attributes"] == {"kind": "test"} and point["value"] == 2
        for point in counter["points"]
    )
    assert any(
        point["attributes"] == {"worker": "worker-test"}
        and point["count"] >= 1
        and point["sum"] >= 0.25
        for point in histogram["points"]
    )


def test_json_formatter_includes_correlation_and_fields() -> None:
    output = io.StringIO()
    handler = logging.StreamHandler(output)
    handler.setFormatter(JsonFormatter())
    logger = logging.getLogger("test.observability")
    logger.handlers = [handler]
    logger.propagate = False
    logger.setLevel(logging.INFO)

    logger.info(
        "Task processed",
        extra={
            "correlation_id": "correlation-test",
            "titan_fields": {"route": "code"},
        },
    )

    payload = json.loads(output.getvalue())
    assert payload["message"] == "Task processed"
    assert payload["correlation_id"] == "correlation-test"
    assert payload["fields"] == {"route": "code"}
