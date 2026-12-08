"""Collect a point-in-time OTLP metrics snapshot for the elected service."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import asdict, replace
from threading import Event
from typing import Any

from .. import _dispatcharr
from .. import _semconv as sem
from .._dispatcharr import Models
from ..collectors import MetricBuffer, integrations, inventory, proxy
from ..config import RuntimeConfig, parse_settings
from ..identity import ClientIdentityResolver
from ..otlp import ExporterStats, MetricSeries, StopEvent

_LOG = logging.getLogger(__name__)


def _export_stats(out: MetricBuffer, stats: ExporterStats) -> None:
    for batch in stats.batches:
        attrs = (
            (sem.ATTR_DISPATCHARR_SIGNAL, batch.signal),
            (sem.ATTR_DISPATCHARR_EXPORT_OUTCOME, batch.outcome),
        )
        out.add(
            sem.METRIC_DISPATCHARR_OTEL_EXPORT_DURATION, "s", batch.latest_duration_seconds, attrs
        )
        out.add(
            sem.METRIC_DISPATCHARR_OTEL_EXPORT_BATCHES,
            "{batch}",
            batch.count,
            attrs,
            monotonic=True,
            start=stats.start_time_unix_nano,
        )
    for drop in stats.dropped:
        attrs = (
            (sem.ATTR_DISPATCHARR_SIGNAL, drop.signal),
            (sem.ATTR_DISPATCHARR_DROP_REASON, drop.reason),
        )
        out.add(
            sem.METRIC_DISPATCHARR_OTEL_EXPORT_DROPPED,
            "{item}",
            drop.count,
            attrs,
            monotonic=True,
            start=stats.start_time_unix_nano,
        )


def collect_metrics(
    config: RuntimeConfig,
    identity_resolver: ClientIdentityResolver,
    exporter_stats: ExporterStats,
    stop_event: StopEvent,
) -> list[MetricSeries]:
    """Collect enabled metrics, isolating failures at each data-source boundary."""
    if not config.enable_metrics or stop_event.is_set():
        return []
    identity_resolver.begin_tick()
    now = time.time_ns()
    own = MetricBuffer(now)
    series: dict[str, MetricSeries] = {}

    def run(name: str, collect: Callable[[MetricBuffer], None]) -> None:
        if stop_event.is_set():
            return
        out = MetricBuffer(now)
        started = time.monotonic()
        try:
            collect(out)
        except Exception:  # noqa: BLE001 - one unavailable collector must not stop siblings.
            _LOG.warning("Dispatcharr metrics collector unavailable: %s", name)
        else:
            if not stop_event.is_set():
                for item in out.series():
                    prior = series.get(item.name)
                    series[item.name] = (
                        item
                        if prior is None
                        else replace(prior, datapoints=prior.datapoints + item.datapoints)
                    )
        finally:
            own.add(
                sem.METRIC_DISPATCHARR_OTEL_COLLECTION_DURATION,
                "s",
                time.monotonic() - started,
                ((sem.ATTR_DISPATCHARR_COLLECTOR_NAME, name),),
            )

    def orm(name: str, collect: Callable[[MetricBuffer, Models], None]) -> None:
        def snapshot(out: MetricBuffer) -> None:
            with inventory.orm_models() as models:
                collect(out, models)

        run(name, snapshot)

    def instance(out: MetricBuffer) -> None:
        out.add(
            sem.METRIC_DISPATCHARR_INSTANCE_INFO,
            "1",
            1,
            ((sem.ATTR_SERVICE_VERSION, _dispatcharr.dispatcharr_version()),),
        )

    run("instance", instance)
    try:
        redis = _dispatcharr.get_redis_client() if not stop_event.is_set() else None
    except Exception:  # noqa: BLE001 - database-only collectors still work without Redis.
        _LOG.warning("Dispatcharr metrics Redis client unavailable")
        redis = None

    orm("channels", lambda out, models: inventory.collect_channels(out, models, config))
    if config.include_m3u_stats:
        orm("m3u_accounts", lambda out, models: inventory.collect_accounts(out, models, config))
        orm("m3u_profiles", lambda out, models: inventory.collect_profiles(out, models, redis))
    if config.include_epg_stats:
        orm("epg", inventory.collect_epg)
    if config.include_plugin_stats:
        orm("plugins", inventory.collect_plugins)
    if config.include_user_stats:
        active = None
        if redis is not None and not stop_event.is_set():
            try:
                active = proxy.active_streams_by_user(redis, stop_event)
            except Exception:  # noqa: BLE001 - still report the user's configured limit.
                _LOG.warning("Dispatcharr active stream counts by user unavailable")
        orm("users", lambda out, models: inventory.collect_users(out, models, active))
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
    if config.include_integration_packet_slapper:
        run("packet_slapper", lambda out: integrations.collect_packet_slapper(out, redis))
    if config.include_integration_stream_usage:
        run("stream_usage", lambda out: integrations.collect_stream_usage(out, redis))

    _export_stats(own, exporter_stats)
    return sorted([*series.values(), *own.series()], key=lambda item: item.name)


def collect_once(settings: dict[str, Any]) -> list[dict[str, Any]]:
    """Keep the scaffold's settings and dictionary interface until service wiring lands."""
    config = parse_settings({"settings": settings})
    return [
        asdict(series)
        for series in collect_metrics(config, ClientIdentityResolver(), ExporterStats(0), Event())
    ]
