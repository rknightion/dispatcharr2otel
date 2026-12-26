"""Reconstruct bounded playback and ingestion traces from Dispatcharr events."""

from __future__ import annotations

import hashlib
from collections import OrderedDict
from dataclasses import dataclass, field, replace
from time import monotonic, time_ns
from typing import TYPE_CHECKING

from .. import _dispatcharr
from .. import _semconv as sc
from ..otlp import Attributes, AttrValue, SpanData, SpanEventData
from ._inproc import InProcessTracingHooks, redis_pipeline
from .logs import without_attribute_urls

if TYPE_CHECKING:
    from .logs import SystemEventData

__all__ = ["InProcessTracingHooks", "TraceCorrelator", "without_span_urls"]

_MAX_CHANNELS = 256
_MAX_CLIENTS = 512
_MAX_EVENTS = 128
_MAX_REPLAY = 2000  # One complete SystemEvent poll; no pending poll is evicted.
_RECONCILE_SECONDS = 60
_INTERNAL = 1
_SERVER = 2
_STATUS_ERROR = 2

_ANNOTATIONS = frozenset(
    {"stream_switch", "channel_failover", "channel_buffering", "channel_reconnect", "channel_error"}
)
_ATOMIC = {
    "m3u_refresh": sc.SPAN_DISPATCHARR_M3U_REFRESH,
    "m3u_error": sc.SPAN_DISPATCHARR_M3U_ERROR,
    "m3u_download": sc.SPAN_DISPATCHARR_M3U_DOWNLOAD,
    "epg_refresh": sc.SPAN_DISPATCHARR_EPG_REFRESH,
    "epg_error": sc.SPAN_DISPATCHARR_EPG_ERROR,
    "epg_download": sc.SPAN_DISPATCHARR_EPG_DOWNLOAD,
    "vod_start": sc.SPAN_DISPATCHARR_VOD_START,
    "vod_stop": sc.SPAN_DISPATCHARR_VOD_STOP,
    "recording_start": sc.SPAN_DISPATCHARR_RECORDING_START,
    "recording_end": sc.SPAN_DISPATCHARR_RECORDING_END,
}
_CHANNEL_ATTRS = frozenset(
    {
        sc.ATTR_DISPATCHARR_CHANNEL_UUID,
        sc.ATTR_DISPATCHARR_CHANNEL_NAME,
        sc.ATTR_DISPATCHARR_STREAM_ID,
    }
)
_CLIENT_ATTRS = _CHANNEL_ATTRS | {
    sc.ATTR_DISPATCHARR_CLIENT_ID,
    sc.ATTR_CLIENT_ADDRESS,
    sc.ATTR_USER_AGENT_ORIGINAL,
    sc.ATTR_USER_NAME,
    sc.ATTR_DISPATCHARR_CLIENT_BYTES_SENT,
}
_FAILOVER_ATTRS = _CHANNEL_ATTRS | {
    sc.ATTR_DISPATCHARR_STREAM_PREVIOUS_ID,
    sc.ATTR_DISPATCHARR_EVENT_REASON,
    sc.ATTR_DISPATCHARR_EVENT_DURATION,
    sc.ATTR_DISPATCHARR_STREAM_RECONNECT_ATTEMPT,
    sc.ATTR_ERROR_TYPE,
}


def _hash_id(text: str, size: int) -> bytes:
    identity = hashlib.sha256(text.encode()).digest()[:size]
    return identity if any(identity) else bytes(size - 1) + b"\x01"


def _span_id(trace_id: bytes, event_id: int, role: str) -> bytes:
    return _hash_id(f"{trace_id.hex()}:{event_id}:{role}", 8)


def _start_time(event: SystemEventData) -> int:
    elapsed = dict(event.attributes).get(sc.ATTR_DISPATCHARR_EVENT_DURATION, 0)
    if isinstance(elapsed, (float, int)) and not isinstance(elapsed, bool) and elapsed > 0:
        return max(0, event.time_unix_nano - int(elapsed * 1_000_000_000))
    return event.time_unix_nano


def _select(attrs: Attributes, allowed: frozenset[str]) -> Attributes:
    return tuple((name, value) for name, value in attrs if name in allowed)


@dataclass(frozen=True)
class CorrelatedEvent:
    """A log link and the spans that closed on the first processing of this event."""

    trace_id: bytes = b""
    span_id: bytes = b""
    spans: tuple[SpanData, ...] = ()


@dataclass
class _Channel:
    trace_id: bytes
    span_id: bytes
    start_ns: int
    saw_start: bool = False
    attributes: dict[str, AttrValue] = field(default_factory=dict)
    events: list[SpanEventData] = field(default_factory=list)
    clients: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class _Client:
    span_id: bytes
    start_ns: int
    attributes: Attributes


class TraceCorrelator:
    """Own open sessions and the replay window for exactly one leader generation."""

    def __init__(self, instance_id: str, *, monotonic_now: float | None = None) -> None:
        self._instance_id = instance_id
        self.last_trace_event_id = 0
        self._links: OrderedDict[int, CorrelatedEvent] = OrderedDict()
        self._channels: OrderedDict[str, _Channel] = OrderedDict()
        self._clients: OrderedDict[tuple[str, str], _Client] = OrderedDict()
        self._next_reconcile = (
            monotonic() if monotonic_now is None else monotonic_now
        ) + _RECONCILE_SECONDS

    def consume(self, event: SystemEventData) -> CorrelatedEvent:
        """Process a new event once, or return its cached link without new spans."""
        if event.id <= self.last_trace_event_id:
            return self._links.get(event.id, CorrelatedEvent())
        result = self._consume_new(event)
        self.last_trace_event_id = event.id
        self._links[event.id] = CorrelatedEvent(result.trace_id, result.span_id)
        if len(self._links) > _MAX_REPLAY:
            self._links.popitem(last=False)
        return result

    def _trace_id(self, subject: str, event_id: int) -> bytes:
        return _hash_id(f"{self._instance_id}:{subject}:{event_id}", 16)

    def _consume_new(self, event: SystemEventData) -> CorrelatedEvent:
        if name := _ATOMIC.get(event.type):
            trace_id = self._trace_id(event.channel_uuid or event.type, event.id)
            span_id = _span_id(trace_id, event.id, name)
            attrs = event.attributes
            error = sc.ATTR_ERROR_TYPE in dict(attrs) or (
                dict(attrs).get(sc.ATTR_DISPATCHARR_RECORDING_OUTCOME)
                == sc.VALUE_DISPATCHARR_RECORDING_OUTCOME_FAILED
            )
            span = SpanData(
                trace_id,
                span_id,
                b"",
                name,
                _INTERNAL,
                _start_time(event),
                event.time_unix_nano,
                attrs,
                status_code=_STATUS_ERROR if error else 0,
            )
            return CorrelatedEvent(trace_id, span_id, (span,))
        key = event.channel_uuid
        if not key:
            return CorrelatedEvent()
        spans: list[SpanData] = []
        if event.type == "channel_start" and key in self._channels:
            spans.extend(
                self._close_channel(
                    key,
                    event.time_unix_nano,
                    sc.VALUE_DISPATCHARR_SESSION_CLOSE_REASON_CHANNEL_STOP,
                )
            )
        channel = self._channels.get(key)
        if channel is None:
            if len(self._channels) >= _MAX_CHANNELS:
                evicted = next(iter(self._channels))
                # The registry has no capacity close reason. Omit it rather than invent one.
                spans.extend(self._close_channel(evicted, event.time_unix_nano))
            trace_id = self._trace_id(key, event.id)
            channel = _Channel(
                trace_id,
                _span_id(trace_id, event.id, "channel"),
                _start_time(event),
                saw_start=event.type == "channel_start",
            )
            self._channels[key] = channel
        self._channels.move_to_end(key)
        channel.attributes.update(_select(event.attributes, _CHANNEL_ATTRS))
        span_id = channel.span_id
        if event.type in _ANNOTATIONS:
            if len(channel.events) < _MAX_EVENTS:
                channel.events.append(
                    SpanEventData(
                        event.time_unix_nano, sc.SYSTEM_EVENT_NAMES[event.type], event.attributes
                    )
                )
            if event.type in {"channel_failover", "channel_error"}:
                span_id = _span_id(channel.trace_id, event.id, "failover")
                attrs = dict(_select(event.attributes, _FAILOVER_ATTRS))
                attrs.setdefault(sc.ATTR_ERROR_TYPE, "failover")
                spans.append(
                    SpanData(
                        channel.trace_id,
                        span_id,
                        channel.span_id,
                        sc.SPAN_DISPATCHARR_STREAM_FAILOVER,
                        _INTERNAL,
                        _start_time(event),
                        event.time_unix_nano,
                        tuple(attrs.items()),
                        status_code=_STATUS_ERROR,
                    )
                )
                if event.type == "channel_error":
                    channel.attributes[sc.ATTR_ERROR_TYPE] = attrs[sc.ATTR_ERROR_TYPE]
        elif event.type in {"client_connect", "client_disconnect"}:
            client = dict(event.attributes).get(sc.ATTR_DISPATCHARR_CLIENT_ID)
            if isinstance(client, str) and client:
                span_id = self._client_event(key, client, channel, event, spans)
        elif event.type == "channel_stop":
            if not channel.saw_start:
                channel.start_ns = min(channel.start_ns, _start_time(event))
            spans.extend(
                self._close_channel(
                    key,
                    event.time_unix_nano,
                    sc.VALUE_DISPATCHARR_SESSION_CLOSE_REASON_CHANNEL_STOP,
                )
            )
        return CorrelatedEvent(channel.trace_id, span_id, tuple(spans))

    def _client_event(
        self,
        key: str,
        client_id: str,
        channel: _Channel,
        event: SystemEventData,
        spans: list[SpanData],
    ) -> bytes:
        keypair = (key, client_id)
        attrs = _select(event.attributes, _CLIENT_ATTRS)
        client = self._clients.get(keypair)
        if event.type == "client_disconnect":
            if client is None:
                client = _Client(
                    _span_id(channel.trace_id, event.id, "client"), _start_time(event), attrs
                )
            else:
                self._clients.pop(keypair)
                channel.clients.discard(client_id)
            spans.append(self._client_span(channel, client, event.time_unix_nano, attrs))
        else:
            if client is None:
                if len(self._clients) >= _MAX_CLIENTS:
                    (old_key, old_id), oldest = self._clients.popitem(last=False)
                    old_channel = self._channels[old_key]
                    old_channel.clients.discard(old_id)
                    spans.append(self._client_span(old_channel, oldest, event.time_unix_nano))
                client = _Client(
                    _span_id(channel.trace_id, event.id, "client"), event.time_unix_nano, attrs
                )
                self._clients[keypair] = client
                channel.clients.add(client_id)
            self._clients.move_to_end(keypair)
        return client.span_id

    @staticmethod
    def _client_span(
        channel: _Channel, client: _Client, now_ns: int, attrs: Attributes = ()
    ) -> SpanData:
        merged = channel.attributes | dict(client.attributes) | dict(attrs)
        return SpanData(
            channel.trace_id,
            client.span_id,
            channel.span_id,
            sc.SPAN_DISPATCHARR_CLIENT_SESSION,
            _INTERNAL,
            client.start_ns,
            max(client.start_ns, now_ns),
            _select(tuple(merged.items()), _CLIENT_ATTRS),
        )

    def _close_channel(self, key: str, now_ns: int, reason: str = "") -> list[SpanData]:
        channel = self._channels.pop(key)
        spans = [
            self._client_span(channel, self._clients.pop((key, client)), now_ns)
            for client in sorted(channel.clients)
        ]
        if reason:
            channel.attributes[sc.ATTR_DISPATCHARR_SESSION_CLOSE_REASON] = reason
        spans.append(
            SpanData(
                channel.trace_id,
                channel.span_id,
                b"",
                sc.SPAN_DISPATCHARR_CHANNEL_SESSION,
                _SERVER,
                channel.start_ns,
                max(channel.start_ns, now_ns),
                tuple(channel.attributes.items()),
                tuple(channel.events),
                _STATUS_ERROR if sc.ATTR_ERROR_TYPE in channel.attributes else 0,
            )
        )
        return spans

    def restrict_source_urls(self) -> None:
        """Scrub open sessions without changing correlation keys or span IDs."""
        for channel in self._channels.values():
            channel.attributes = dict(without_attribute_urls(tuple(channel.attributes.items())))
            channel.events = [
                replace(event, attributes=without_attribute_urls(event.attributes))
                for event in channel.events
            ]
        for key, client in self._clients.items():
            self._clients[key] = replace(
                client, attributes=without_attribute_urls(client.attributes)
            )

    def reconcile(
        self,
        redis_client: _dispatcharr.RedisClient | None,
        *,
        monotonic_now: float | None = None,
        now_ns: int | None = None,
    ) -> tuple[SpanData, ...]:
        """Every 60s close only confirmed absent channels, never on Redis failure."""
        now = monotonic() if monotonic_now is None else monotonic_now
        if now < self._next_reconcile:
            return ()
        self._next_reconcile = now + _RECONCILE_SECONDS
        if not self._channels:
            return ()
        keys = tuple(self._channels)
        try:
            prefix = _dispatcharr.load_channel_metadata().prefix
            with redis_pipeline(redis_client) as pipe:
                for key in keys:
                    pipe.exists(f"{prefix}:channel:{key}:metadata")
                present = pipe.execute()
        except Exception:  # noqa: BLE001 - Redis and the optional live proxy cannot take down collection.
            return ()
        if len(present) != len(keys) or any(
            type(count) is not int or count not in (0, 1) for count in present
        ):
            return ()
        end = time_ns() if now_ns is None else now_ns
        return tuple(
            span
            for key, count in zip(keys, present, strict=True)
            if not count
            for span in self._close_channel(
                key, end, sc.VALUE_DISPATCHARR_SESSION_CLOSE_REASON_RECONCILED_ABSENT
            )
        )

    def flush(self, *, now_ns: int | None = None) -> tuple[SpanData, ...]:
        """Close open client and channel spans once; the caller owns the shutdown deadline."""
        end = time_ns() if now_ns is None else now_ns
        return tuple(
            span
            for key in tuple(self._channels)
            for span in self._close_channel(
                key, end, sc.VALUE_DISPATCHARR_SESSION_CLOSE_REASON_LEADER_HANDOFF
            )
        )


def without_span_urls(spans: tuple[SpanData, ...]) -> tuple[SpanData, ...]:
    """Apply a stricter opt-out without touching spans' IDs or the correlator."""
    return tuple(
        replace(
            span,
            attributes=without_attribute_urls(span.attributes),
            events=tuple(
                replace(event, attributes=without_attribute_urls(event.attributes))
                for event in span.events
            ),
        )
        for span in spans
    )
