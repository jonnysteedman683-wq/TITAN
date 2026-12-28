from __future__ import annotations

import json
import logging
import time
from contextlib import contextmanager
from functools import wraps
from typing import Any, Callable

from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    ConsoleSpanExporter,
    SimpleSpanProcessor,
)

tracer_provider = TracerProvider()
tracer_provider.add_span_processor(
    SimpleSpanProcessor(ConsoleSpanExporter())
)
tracer = tracer_provider.get_tracer("titan")
metric_reader = InMemoryMetricReader()
meter_provider = MeterProvider(metric_readers=[metric_reader])
meter = meter_provider.get_meter("titan")
_counters: dict[str, Any] = {}
_histograms: dict[str, Any] = {}
_gauges: dict[str, Any] = {}


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": self.formatTime(record),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        correlation_id = getattr(record, "correlation_id", None)
        if correlation_id:
            payload["correlation_id"] = correlation_id
        fields = getattr(record, "titan_fields", None)
        if fields:
            payload["fields"] = fields
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging() -> None:
    root = logging.getLogger()
    if not any(
        getattr(handler, "_titan_json_handler", False)
        for handler in root.handlers
    ):
        handler = logging.StreamHandler()
        handler._titan_json_handler = True
        handler.setFormatter(JsonFormatter())
        root.addHandler(handler)
    root.setLevel(logging.INFO)


def log_event(
    logger: logging.Logger,
    message: str,
    correlation_id: str | None = None,
    level: int = logging.INFO,
    **fields: Any,
) -> None:
    extra: dict[str, Any] = {}
    if correlation_id:
        extra["correlation_id"] = correlation_id
    if fields:
        extra["titan_fields"] = fields
    logger.log(level, message, extra=extra)


@contextmanager
def span(
    name: str, correlation_id: str | None = None, **attributes: Any
):
    if correlation_id:
        attributes["titan.correlation_id"] = correlation_id
    with tracer.start_as_current_span(name, attributes=attributes) as current:
        yield current


def _counter(name: str) -> Any:
    if name not in _counters:
        _counters[name] = meter.create_counter(name)
    return _counters[name]


def _histogram(name: str) -> Any:
    if name not in _histograms:
        _histograms[name] = meter.create_histogram(name)
    return _histograms[name]


def _gauge(name: str) -> Any:
    if name not in _gauges:
        _gauges[name] = meter.create_gauge(name)
    return _gauges[name]


def increment(
    name: str, amount: int = 1, attributes: dict[str, Any] | None = None
) -> None:
    _counter(name).add(amount, attributes or {})


def observe(
    name: str, value: float, attributes: dict[str, Any] | None = None
) -> None:
    _histogram(name).record(value, attributes or {})


def set_gauge(
    name: str, value: float, attributes: dict[str, Any] | None = None
) -> None:
    _gauge(name).set(value, attributes or {})


def metrics_snapshot() -> list[dict[str, Any]]:
    snapshot: list[dict[str, Any]] = []
    data = metric_reader.get_metrics_data()
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                points: list[dict[str, Any]] = []
                for point in metric.data.data_points:
                    item: dict[str, Any] = {
                        "attributes": dict(point.attributes or {})
                    }
                    if hasattr(point, "value"):
                        item["value"] = point.value
                    else:
                        item.update(
                            {
                                "count": point.count,
                                "sum": point.sum,
                                "min": getattr(point, "min", None),
                                "max": getattr(point, "max", None),
                            }
                        )
                    points.append(item)
                snapshot.append(
                    {
                        "name": metric.name,
                        "points": points,
                    }
                )
    return snapshot


def instrument_llm(func: Callable[..., Any]) -> Callable[..., Any]:
    @wraps(func)
    async def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        provider = type(self).__name__
        started = time.perf_counter()
        with span(f"titan.llm.{provider}", provider=provider):
            try:
                result = await func(self, *args, **kwargs)
            except Exception:
                increment(
                    "titan.llm.failures",
                    attributes={"provider": provider},
                )
                raise
            else:
                increment(
                    "titan.llm.calls",
                    attributes={"provider": provider},
                )
                observe(
                    "titan.llm.duration",
                    time.perf_counter() - started,
                    {"provider": provider},
                )
                return result

    return wrapper
