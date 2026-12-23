"""Collect a point-in-time OTLP metrics snapshot for the elected service."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace

from .. import _dispatcharr
from .. import _semconv as sem
from .._dispatcharr import Models
from ..collectors import MetricBuffer, integrations, inventory, proxy
from ..config import RuntimeConfig
from ..identity import ClientIdentityResolver
from ..otlp import (
    Attributes,
    ExporterStats,
    MetricDataPoint,
    MetricSeries,
    Signal,
    StopEvent,
    observe_duration,
)

_LOG = logging.getLogger(__name__)

# The exporter type and item metric that OpenTelemetry names for each signal.
_EXPORTERS: dict[Signal, tuple[str, str, str]] = {
    "metrics": (
        sem.VALUE_OTEL_COMPONENT_TYPE_OTLP_HTTP_METRIC_EXPORTER,
        sem.METRIC_OTEL_SDK_EXPORTER_METRIC_DATA_POINT_EXPORTED,
        "{data_point}",
    ),
    "logs": (
        sem.VALUE_OTEL_COMPONENT_TYPE_OTLP_HTTP_LOG_EXPORTER,
        sem.METRIC_OTEL_SDK_EXPORTER_LOG_EXPORTED,
        "{log_record}",
    ),
    "traces": (
        sem.VALUE_OTEL_COMPONENT_TYPE_OTLP_HTTP_SPAN_EXPORTER,
        sem.METRIC_OTEL_SDK_EXPORTER_SPAN_EXPORTED,
        "{span}",
    ),
}


@dataclass
class CollectorStats:
    """What each collector has done since this leader generation started. Not persisted."""

    start_time_unix_nano: int = field(default_factory=time.time_ns)
    durations: dict[tuple[str, str], tuple[tuple[int, ...], float]] = field(default_factory=dict)
    errors: dict[tuple[str, str], int] = field(default_factory=dict)
    # A collector is absent until it first succeeds, never zero.
    last_success: dict[str, float] = field(default_factory=dict)

    def error(self, name: str, exc: Exception) -> str:
        """Count one error and return its bounded type, never the exception's message."""
        key = name, type(exc).__qualname__
        self.errors[key] = self.errors.get(key, 0) + 1
        return key[1]


def _histogram(
    name: str,
    now: int,
    start: int,
    points: Sequence[tuple[Attributes, tuple[tuple[int, ...], float]]],
) -> MetricSeries:
    return MetricSeries(
        name,
        "",
        "s",
        "histogram",
        tuple(
            MetricDataPoint(tuple(sorted(attrs)), now, total, start, counts)
            for attrs, (counts, total) in points
        ),
    )


def _error_type(value: str) -> Attributes:
    return ((sem.ATTR_ERROR_TYPE, value),) if value else ()


def _collector_stats(out: MetricBuffer, stats: CollectorStats) -> list[MetricSeries]:
    for name, finished in stats.last_success.items():
        out.add(
            sem.METRIC_IO_M7KNI_EXPORTER_COLLECTOR_LAST_SUCCESS_TIMESTAMP,
            "s",
            finished,
            ((sem.ATTR_IO_M7KNI_EXPORTER_COLLECTOR_NAME, name),),
        )
    for (name, error_type), count in stats.errors.items():
        out.add(
            sem.METRIC_IO_M7KNI_EXPORTER_COLLECTOR_ERRORS,
            "{error}",
            count,
            ((sem.ATTR_IO_M7KNI_EXPORTER_COLLECTOR_NAME, name), *_error_type(error_type)),
            monotonic=True,
            start=stats.start_time_unix_nano,
        )
    if not stats.durations:
        return []
    points = [
        (((sem.ATTR_IO_M7KNI_EXPORTER_COLLECTOR_NAME, name), *_error_type(error_type)), value)
        for (name, error_type), value in sorted(stats.durations.items())
    ]
    return [
        _histogram(
            sem.METRIC_IO_M7KNI_EXPORTER_COLLECTOR_DURATION,
            out.time_unix_nano,
            stats.start_time_unix_nano,
            points,
        )
    ]


def _component(signal: Signal) -> Attributes:
    kind = _EXPORTERS[signal][0]
    return ((sem.ATTR_OTEL_COMPONENT_NAME, f"{kind}/0"), (sem.ATTR_OTEL_COMPONENT_TYPE, kind))


def _export_stats(out: MetricBuffer, stats: ExporterStats) -> list[MetricSeries]:
    def items(signal: Signal, count: int, error_type: str = "") -> None:
        _, name, unit = _EXPORTERS[signal]
        out.add(
            name,
            unit,
            count,
            (*_component(signal), *_error_type(error_type)),
            monotonic=True,
            start=stats.start_time_unix_nano,
        )

    for sent in stats.exported:
        items(sent.signal, sent.count, sent.error_type)
    for drop in stats.dropped:
        if drop.reason != sem.VALUE_DISPATCHARR_DROP_REASON_REDIS_OVERFLOW:
            items(drop.signal, drop.count, drop.reason)
            continue
        # A saturated bridge drain is not an export of a known number of spans.
        out.add(
            sem.METRIC_DISPATCHARR_OTEL_EXPORT_DROPPED,
            "{item}",
            drop.count,
            (
                (sem.ATTR_DISPATCHARR_SIGNAL, drop.signal),
                (sem.ATTR_DISPATCHARR_DROP_REASON, drop.reason),
            ),
            monotonic=True,
            start=stats.start_time_unix_nano,
        )
    if not stats.operations:
        return []
    points = [
        (
            (*_component(op.signal), *_error_type(op.error_type)),
            (op.bucket_counts, op.total_seconds),
        )
        for op in stats.operations
    ]
    return [
        _histogram(
            sem.METRIC_OTEL_SDK_EXPORTER_OPERATION_DURATION,
            out.time_unix_nano,
            stats.start_time_unix_nano,
            points,
        )
    ]


def collect_metrics(
    config: RuntimeConfig,
    identity_resolver: ClientIdentityResolver,
    exporter_stats: ExporterStats,
    stop_event: StopEvent,
    collector_stats: CollectorStats,
) -> list[MetricSeries]:
    """Collect enabled metrics, isolating failures at each data-source boundary."""
    if not config.enable_metrics or stop_event.is_set():
        return []
    identity_resolver.begin_tick()
    now = time.time_ns()
    own = MetricBuffer(now)
    series: dict[str, MetricSeries] = {}

    def run(name: str, collect: Callable[[MetricBuffer], Exception | None]) -> None:
        if stop_event.is_set():
            return
        out = MetricBuffer(now)
        started = time.monotonic()
        try:
            # A returned error allows usable samples through; a raised error discards the buffer.
            failure = collect(out)
        except Exception as exc:  # noqa: BLE001 - one unavailable collector must not stop siblings.
            failure = exc
        else:
            if not stop_event.is_set():
                if failure is None:
                    collector_stats.last_success[name] = time.time()
                for item in out.series():
                    prior = series.get(item.name)
                    series[item.name] = (
                        item
                        if prior is None
                        else replace(prior, datapoints=prior.datapoints + item.datapoints)
                    )
        error_type = ""
        if failure is not None:
            error_type = collector_stats.error(name, failure)
            _LOG.warning("Dispatcharr metrics collector unavailable: %s", name)
        observe_duration(collector_stats.durations, (name, error_type), time.monotonic() - started)

    def orm(name: str, collect: Callable[[MetricBuffer, Models], None]) -> None:
        def snapshot(out: MetricBuffer) -> None:
            with inventory.orm_models() as models:
                collect(out, models)

        run(name, snapshot)

    def instance(out: MetricBuffer) -> None:
        out.add(
            sem.METRIC_DISPATCHARR_INSTANCE_INFO,
            "{info}",
            1,
            ((sem.ATTR_SERVICE_VERSION, _dispatcharr.dispatcharr_version()),),
        )

    run("instance", instance)
    redis_error = None
    try:
        redis = _dispatcharr.get_redis_client() if not stop_event.is_set() else None
    except Exception as exc:  # noqa: BLE001 - database-only collectors still work without Redis.
        _LOG.warning("Dispatcharr metrics Redis client unavailable")
        redis_error = exc
        redis = None

    orm("channels", lambda out, models: inventory.collect_channels(out, models, config))
    if config.include_m3u_stats:
        orm("m3u_accounts", lambda out, models: inventory.collect_accounts(out, models, config))
        orm(
            "m3u_profiles",
            lambda out, models: inventory.collect_profiles(out, models, redis, stop_event),
        )
    if config.include_epg_stats:
        orm("epg", inventory.collect_epg)
    if config.include_plugin_stats:
        orm("plugins", inventory.collect_plugins)
    if config.include_user_stats:

        def users(out: MetricBuffer) -> Exception | None:
            active = None
            failure = redis_error
            if redis is None:
                if failure is None:
                    failure = ConnectionError()
            else:
                try:
                    active = proxy.active_streams_by_user(redis, stop_event)
                except Exception as exc:  # noqa: BLE001 - keep independent ORM samples.
                    failure = exc
            if not stop_event.is_set():
                with inventory.orm_models() as models:
                    inventory.collect_users(out, models, active)
            return failure

        run("users", users)
    if redis is not None:
        run("celery", lambda out: inventory.collect_celery(out, redis))
        for name, collect in (
            ("live", proxy.ProxyCollector.live),
            ("vod", proxy.ProxyCollector.vod),
            ("timeshift", proxy.ProxyCollector.timeshift),
        ):

            def snapshot(
                out: MetricBuffer,
                models: Models,
                method: Callable[[proxy.ProxyCollector], None] = collect,
            ) -> None:
                method(
                    proxy.ProxyCollector(out, models, redis, config, identity_resolver, stop_event)
                )

            orm(name, snapshot)
    if config.include_integration_packet_slapper and redis is not None:
        run("packet_slapper", lambda out: integrations.collect_packet_slapper(out, redis))
    if config.include_integration_stream_usage and redis is not None:
        run("stream_usage", lambda out: integrations.collect_stream_usage(out, redis))

    histograms = [
        *_collector_stats(own, collector_stats),
        *_export_stats(own, exporter_stats),
    ]
    return sorted([*series.values(), *own.series(), *histograms], key=lambda item: item.name)
