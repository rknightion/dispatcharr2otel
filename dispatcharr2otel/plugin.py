"""Dispatcharr manifest v2 entrypoint and single-leader telemetry service."""

from __future__ import annotations

import logging
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, replace
from threading import Event, Lock
from time import monotonic
from typing import Any, ClassVar

from . import _dispatcharr, otlp
from ._metadata import MANIFEST, VERSION
from .config import RuntimeConfig, parse_settings
from .identity import ClientIdentityResolver
from .signals import logs, metrics, traces
from .signals._inproc import drain_inprocess_spans, set_inprocess_enabled
from .state import StateData, StateStore

_LOG = logging.getLogger(__name__)
_SETTINGS_SECONDS = 5.0
_INVALID_SETTINGS_LOG_SECONDS = 300.0
_FLAG_SECONDS = 15.0
_FLUSH_SECONDS = 1.5
_SETTINGS_UNAVAILABLE = RuntimeConfig(validation_error="Could not read current plugin settings.")


def _poll_host[T](read: Callable[[], T], fallback: T) -> T:
    try:
        return read()
    except Exception:  # noqa: BLE001 - host exceptions may contain secrets.
        return fallback
    finally:
        with suppress(
            Exception
        ):  # Cleanup must not expose Django errors or require Django in tools.
            _dispatcharr.close_old_connections()


@dataclass
class _Generation:
    """Lease ownership survives service exit until the host reports leadership lost."""

    lock: Lock
    active: bool = True
    redis: _dispatcharr.RedisClient | None = None


@dataclass(frozen=True)
class _ServiceStop:
    host: otlp.StopEvent
    generation: _Generation

    def is_set(self) -> bool:
        with self.generation.lock:
            return not self.generation.active or self.host.is_set()

    def wait(self, timeout: float) -> bool:
        return self.is_set() or self.host.wait(timeout) or self.is_set()


@dataclass
class _LogDelivery[Cursor]:
    records: tuple[otlp.LogRecordData, ...]
    cursor_after: Callable[[int], Cursor]
    end: int = 0

    def restrict_urls(self) -> None:
        self.records = logs.without_log_urls(self.records)

    def send(
        self,
        exporter: otlp.OtlpHttpExporter,
        stop: otlp.StopEvent,
        commit: Callable[[Cursor], bool],
        *,
        enabled: bool,
    ) -> bool:
        begin = self.end
        committed = False

        def ack(end: int) -> None:
            nonlocal committed
            self.end = begin + end  # Remember network ACK even if disk is unavailable.
            committed = commit(self.cursor_after(self.end))

        if enabled and begin < len(self.records):
            exporter.export_logs(self.records[begin:], stop, on_chunk_ack=ack)
        if self.end == begin and (begin or not self.records):
            committed = commit(self.cursor_after(begin))
        return self.end == len(self.records) and committed


@dataclass
class _SpanDelivery:
    pending: tuple[otlp.SpanData, ...] = ()

    def restrict_urls(self) -> None:
        self.pending = traces.without_span_urls(self.pending)

    def send(self, exporter: otlp.OtlpHttpExporter, stop: otlp.StopEvent) -> bool:
        spans = self.pending

        def ack(end: int) -> None:
            self.pending = spans[end:]

        return exporter.export_traces(spans, stop, on_chunk_ack=ack)


class _LeaderService:
    """Only the host-owned service thread polls, correlates and delivers batches."""

    def __init__(self, context: dict[str, Any], stop: _ServiceStop) -> None:
        self.context = context
        self.stop = stop
        self.generation = stop.generation
        self.store = StateStore(context)
        with self.generation.lock:
            # Initialising the instance UUID is a state write, too.
            self.state = self.store.load() if self.generation.active else StateData()
        self.version = _dispatcharr.dispatcharr_version()
        self.config = RuntimeConfig()
        self.exporter = otlp.OtlpHttpExporter(self.config)
        self.identity = ClientIdentityResolver()
        self.collector_stats = metrics.CollectorStats()
        self.file = logs.LogFileTailer()
        self.events = logs.SystemEventPoller()
        self.correlator: traces.TraceCorrelator | None = None
        self.file_pending: _LogDelivery[logs.FileCursor] | None = None
        self.event_logs: _LogDelivery[int] | None = None
        self.event_spans = _SpanDelivery()
        self.bridge = _SpanDelivery()
        self.reconciled = _SpanDelivery()
        self.flag: bool | None = None
        self.next_flag = float("-inf")
        self.trace_failed = False

    def _commit(self, **changes: Any) -> bool:
        updated = replace(self.state, **changes)
        if updated == self.state:
            return True
        with self.generation.lock:
            if not self.generation.active:
                return False
            if not (self.store.save(updated) or self.store.load() == updated):
                return False
            # A store with no data directory accepts in-memory progress only.
            self.state = updated
            return True

    def _apply_settings(self, config: RuntimeConfig) -> None:
        if self.config.include_source_urls and not config.include_source_urls:
            for delivery in (self.file_pending, self.event_logs):
                if delivery is not None:
                    delivery.restrict_urls()
            for spans in (self.event_spans, self.bridge, self.reconciled):
                spans.restrict_urls()
            if self.correlator is not None:
                self.correlator.restrict_source_urls()
        if not config.validation_error:
            if not config.enable_traces:
                # Explicit disable discards open and pending event-derived spans.
                self.correlator = None
                self.event_spans.pending = self.reconciled.pending = ()
            elif self.correlator is None:
                self.correlator = traces.TraceCorrelator(
                    self.state.instance_id, monotonic_now=monotonic()
                )
            if not (config.enable_traces and config.enable_inprocess_traces):
                self.bridge.pending = ()
        self.config = config
        self.exporter.update_config(
            config,
            config.resource_attributes(
                dispatcharr_version=self.version, instance_id=self.state.instance_id
            ),
        )

    def _refresh_flag(self, now: float) -> None:
        enable = (
            self.config.enable_traces
            and self.config.enable_inprocess_traces
            and self.config.validation_error is None
        )
        if now < self.next_flag and self.flag is enable:
            return
        client = self.generation.redis
        if client is None:
            client = _poll_host(_dispatcharr.get_redis_client, None)
        with self.generation.lock:
            if not self.generation.active or self.stop.host.is_set():
                return
            self.generation.redis = client
            self.next_flag = now + _FLAG_SECONDS
            # DEL on first use/toggle, not speculatively from a follower or on every tick.
            if not enable and self.flag is False:
                return
            self.flag = enable if set_inprocess_enabled(client, enable) else None

    def _metrics_tick(self) -> None:
        if self.config.enable_metrics:
            series = metrics.collect_metrics(
                self.config,
                self.identity,
                self.exporter.stats_snapshot(),
                self.stop,
                self.collector_stats,
            )
            self.exporter.export_metrics(series, self.stop)

    def _file_tick(self) -> None:
        if self.file_pending is None:
            if not self.config.enable_logs:
                return
            batch = self.file.poll(
                logs.FileCursor(self.state.log_inode, self.state.log_offset),
                start_from_end=self.config.start_from_end,
                include_source_urls=self.config.include_source_urls,
            )
            self.file_pending = _LogDelivery(batch.records, batch.cursor_after)
        if self.file_pending.send(
            self.exporter,
            self.stop,
            lambda cursor: self._commit(log_inode=cursor.inode, log_offset=cursor.offset),
            enabled=self.config.enable_logs,
        ):
            self.file_pending = None

    def _send_spans(self, delivery: _SpanDelivery) -> bool:
        if not delivery.pending:
            return True
        self.trace_failed = not delivery.send(self.exporter, self.stop)
        return not self.trace_failed

    def _event_tick(self) -> None:
        batch = self.events.peek()
        if batch is None:
            if not (self.config.enable_logs or self.config.enable_traces):
                return
            batch = self.events.poll(
                self.state.last_system_event_id,
                start_from_end=self.config.start_from_end,
                include_source_urls=self.config.include_source_urls,
                enable_logs=self.config.enable_logs,
                correlator=self.correlator,
            )
            self.event_logs = _LogDelivery(batch.records, batch.cursor_after)
            self.event_spans.pending = batch.spans
        pending = self.event_logs
        assert pending is not None  # There is exactly one delivery per pending poll result.
        if not self._send_spans(self.event_spans):
            return
        if not self.config.enable_logs:
            pending.end = len(pending.records)  # Explicit disable, not a failed export.
        if pending.send(
            self.exporter,
            self.stop,
            lambda cursor: self._commit(last_system_event_id=cursor),
            enabled=self.config.enable_logs,
        ):
            self.events.ack(batch)
            self.event_logs = None

    def _bridge_tick(self) -> None:
        if self.config.enable_traces and self.config.enable_inprocess_traces:
            if not self.bridge.pending:
                if self.stop.is_set():
                    return
                drained = drain_inprocess_spans(self.generation.redis)
                self.bridge.pending = drained.spans
                self.exporter.record_bridge_overflow(drained.overflow)
            self._send_spans(self.bridge)

    def _reconcile_tick(self) -> None:
        if self.correlator is not None:
            if not self.reconciled.pending:
                self.reconciled.pending = self.correlator.reconcile(
                    self.generation.redis, monotonic_now=monotonic()
                )
            self._send_spans(self.reconciled)

    def _flush(self) -> None:
        if self.correlator is None or self.config.validation_error or self.trace_failed:
            return
        deadline = monotonic() + _FLUSH_SECONDS
        spans = self.correlator.flush()
        if not self.config.include_source_urls:
            spans = traces.without_span_urls(spans)
        # Dispatcharr has stopped normal work. Keep the lease check but do not clear
        # its stop token. Only open sessions get this best-effort final attempt.
        stop = _ServiceStop(Event(), self.generation)
        remaining = deadline - monotonic()
        if spans and remaining > 0:
            self.exporter.export_traces(
                spans,
                stop,
                deadline_seconds=remaining,
                max_retries=0,
            )

    def run(self) -> None:
        last_metrics = last_logs = next_settings_warning = float("-inf")
        try:
            while not self.stop.is_set():
                config = _poll_host(lambda: parse_settings(self.context), _SETTINGS_UNAVAILABLE)
                self._apply_settings(config)
                now = monotonic()
                self._refresh_flag(now)
                work: list[Callable[[], None]] = []
                if now >= last_metrics + config.metrics_interval_seconds:
                    last_metrics = now
                    work.append(self._metrics_tick)
                if now >= last_logs + config.log_poll_interval_seconds:
                    last_logs = now
                    work.extend((self._file_tick, self._event_tick, self._bridge_tick))
                if config.validation_error:
                    if now >= next_settings_warning:
                        _LOG.warning("OTLP exports are paused: %s", config.validation_error)
                        next_settings_warning = now + _INVALID_SETTINGS_LOG_SECONDS
                else:
                    work.append(self._reconcile_tick)
                    for tick in work:
                        if self.stop.is_set():
                            break
                        try:
                            tick()
                        except Exception:  # noqa: BLE001 - isolate unexpected collector errors.
                            _LOG.warning(
                                "Telemetry tick failed: %s", getattr(tick, "__name__", "collector")
                            )
                wake = min(
                    now + _SETTINGS_SECONDS,
                    last_metrics + config.metrics_interval_seconds,
                    last_logs + config.log_poll_interval_seconds,
                    self.next_flag,
                )
                self.stop.wait(max(0.0, wake - monotonic()))
        finally:
            self._flush()


class Plugin:
    """Dispatcharr OpenTelemetry plugin."""

    name: str = str(MANIFEST["name"])
    version: str = VERSION
    description: str = str(MANIFEST["description"])
    author: str = str(MANIFEST["author"])
    help_url: str = str(MANIFEST["help_url"])
    fields: ClassVar[list[dict[str, Any]]] = list(MANIFEST.get("fields", []))
    actions: ClassVar[list[dict[str, Any]]] = list(MANIFEST.get("actions", []))

    def __init__(self) -> None:
        self._lock = Lock()
        self._generation: _Generation | None = None
        self._stopped = False
        self._hooks = traces.InProcessTracingHooks()
        self._hooks.start()

    def on_leader_acquired(self, context: dict[str, Any]) -> None:
        """Reserve a generation, then ask Dispatcharr to start the only service."""
        start_service = context.get("start_service")
        if not callable(start_service):
            return
        with self._lock:
            if self._stopped or self._generation is not None:
                return
            generation = self._generation = _Generation(self._lock)
        try:
            start_service(
                lambda host_stop: self._run_service(_ServiceStop(host_stop, generation), context),
                name="otlp",
            )
        except Exception:  # noqa: BLE001 - report failure without exposing host exception text.
            with self._lock:
                if self._generation is generation:
                    self._release_leader()
            raise RuntimeError("Could not start the telemetry service.") from None

    def _release_leader(self) -> None:
        # Caller holds _lock. Retired targets cannot publish a flag or save a cursor.
        if generation := self._generation:
            generation.active = False
            set_inprocess_enabled(generation.redis, False)
            self._generation = None

    def on_leader_lost(self, context: dict[str, Any]) -> None:
        """Release the local lease after Dispatcharr signals and joins the service."""
        with self._lock:
            self._release_leader()

    def stop(self, context: dict[str, Any]) -> None:
        """Release any owned lease and disconnect this worker's hooks on unload."""
        with self._lock:
            self._stopped = True
            self._release_leader()
        self._hooks.stop()

    def run(self, action: str, params: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
        """Probe the configured collector on request. No profiles are exposed."""
        if action != "test_connection":
            return {"status": "error", "message": "Unknown plugin action."}
        try:
            return otlp.test_connection(
                _poll_host(lambda: parse_settings(context), _SETTINGS_UNAVAILABLE)
            )
        except Exception:  # noqa: BLE001 - never pass through backend or settings exceptions.
            return {"status": "error", "message": "Could not test the OTLP connection."}

    @staticmethod
    def _run_service(stop: _ServiceStop, context: dict[str, Any]) -> None:
        if stop.is_set():
            return
        try:
            _LeaderService(context, stop).run()
        except Exception:  # noqa: BLE001 - Dispatcharr logs escaped exceptions.
            raise RuntimeError("The telemetry service stopped with an error.") from None
