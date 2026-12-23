"""Dispatcharr metrics collectors and their shared snapshot helpers."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Iterator, Mapping
from itertools import islice
from typing import Any, Literal, Protocol, cast

from .._dispatcharr import RedisClient
from ..otlp import Attributes, MetricDataPoint, MetricSeries, StopEvent

_MAX_INT = (1 << 63) - 1
# Bound the number of buffered replies; the size of each Redis hash can vary.
_READ_BATCH_SIZE = 16


class _ScanningRedis(RedisClient, Protocol):
    # The pinned decoded redis-py client exposes SCAN, but the shared adapter's
    # protocol does not. Keep the extra read-only contract local to metrics.
    def scan(self, cursor: int, *, match: str, count: int) -> tuple[int, list[str]]: ...


def scan_keys(redis: RedisClient, pattern: str, stop: StopEvent) -> Iterator[str]:
    """Read unique matching keys in page order until cancelled or the scan ends."""
    client = cast("_ScanningRedis", redis)
    seen: set[str] = set()
    cursor = 0
    # An empty page can still have a continuation cursor.
    while not stop.is_set():
        cursor, keys = client.scan(cursor, match=pattern, count=100)
        for key in keys:
            if stop.is_set():
                return
            if isinstance(key, str) and key not in seen:
                seen.add(key)
                yield key
        if cursor == 0:
            return


def mapping(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def rows(value: object) -> Iterator[Mapping[str, Any]]:
    if isinstance(value, list):
        yield from (row for row in value if isinstance(row, dict) and row)


def integer(value: object) -> int | None:
    """Parse a nonnegative OTLP int64 without rounding byte counters."""
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 19:
        value = int(value)
    if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= _MAX_INT:
        return value
    return None


def number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        result = float(value)
    except (OverflowError, ValueError):
        return None
    return result if math.isfinite(result) else None


def elapsed(now: float, raw: object) -> float | None:
    start = number(raw)
    return max(0.0, now - start) if start is not None and start > 0 else None


def text(value: object) -> str:
    """Keep bounded label text, never copy a URL or control character into it."""
    if not isinstance(value, str) or not value.isprintable() or "://" in value:
        return ""
    return value[:256]


def is_absent_reply_error(exc: Exception) -> bool:
    return isinstance(exc, UnicodeError) or str(exc).startswith("WRONGTYPE ")


def read_hash(redis: RedisClient, key: str) -> Mapping[str, Any]:
    try:
        return mapping(redis.hgetall(key))
    except Exception as exc:
        if is_absent_reply_error(exc):
            return {}
        raise


def read_batches[T](
    redis: RedisClient | None,
    command: Literal["get", "hgetall"],
    items: Iterable[T],
    key: Callable[[T], str],
    stop: StopEvent,
) -> Iterator[tuple[T, object]]:
    """Read independent values in order, retaining at most one window of replies."""
    factory = getattr(redis, "pipeline", None)
    size = _READ_BATCH_SIZE if callable(factory) else 1
    pending = iter(items)
    while not stop.is_set() and (batch := tuple(islice(pending, size))):
        replies = None
        if callable(factory) and len(batch) > 1 and not stop.is_set():
            try:
                with factory(transaction=False) as pipe:
                    enqueue = getattr(pipe, command)
                    for item in batch:
                        enqueue(key(item))
                    if stop.is_set():
                        return
                    replies = pipe.execute(raise_on_error=False)
            except UnicodeError:
                # redis-py may abort decoding the whole window rather than return
                # the bad reply. Replay in order to apply each command's policy.
                replies = None
        for index, item in enumerate(batch):
            if stop.is_set():
                return
            if replies is not None:
                value = replies[index]
                if isinstance(value, Exception):
                    if command != "hgetall" or not is_absent_reply_error(value):
                        raise value
                    value = None
            elif redis is None:
                value = None
            elif command == "hgetall":
                value = read_hash(redis, key(item))
            else:
                value = redis.get(key(item))
            yield item, value
        del replies, value


class MetricBuffer:
    """Build one sample per sorted attribute tuple, with explicit collision rules."""

    def __init__(self, time_unix_nano: int) -> None:
        self.time_unix_nano = time_unix_nano
        self._points: dict[str, dict[Attributes, int | float]] = {}
        self._definitions: dict[str, tuple[str, bool, int]] = {}

    @property
    def now(self) -> float:
        return self.time_unix_nano / 1_000_000_000

    def add(
        self,
        name: str,
        unit: str,
        value: float | None,
        attrs: Attributes = (),
        *,
        combine: Literal["sum", "max"] = "max",
        monotonic: bool = False,
        start: int = 0,
    ) -> None:
        if value is None or not self._representable(value):
            return
        key = tuple(sorted(attrs))
        points = self._points.setdefault(name, {})
        self._definitions[name] = unit, monotonic, start
        if key in points:
            value = points[key] + value if combine == "sum" else max(points[key], value)
        if self._representable(value):
            points[key] = value

    @staticmethod
    def _representable(value: float) -> bool:
        return (
            -_MAX_INT - 1 <= value <= _MAX_INT if isinstance(value, int) else math.isfinite(value)
        )

    def series(self) -> list[MetricSeries]:
        series = []
        for name, points in sorted(self._points.items()):
            unit, monotonic, start = self._definitions[name]
            series.append(
                MetricSeries(
                    name,
                    "",
                    unit,
                    "sum" if monotonic else "gauge",
                    tuple(
                        MetricDataPoint(attrs, self.time_unix_nano, value, start)
                        for attrs, value in points.items()
                    ),
                    monotonic,
                )
            )
        return series
