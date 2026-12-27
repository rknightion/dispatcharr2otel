"""Bounded OTLP/HTTP binary protobuf encoding and synchronous export."""

from __future__ import annotations

import errno
import gzip
import logging
import ssl
import time
from bisect import bisect_left
from collections.abc import Buffer, Callable, Iterable, Iterator, Sequence
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import UTC
from email.message import Message
from email.utils import parsedate_to_datetime
from functools import partial
from http.client import HTTPConnection, HTTPException, HTTPResponse, HTTPSConnection
from io import BufferedReader, RawIOBase
from socket import SocketIO, gaierror, socket
from struct import error as StructError
from struct import pack
from typing import Final, Literal, Never, Protocol
from urllib import request
from urllib.error import HTTPError, URLError

from . import _semconv as sem
from ._dispatcharr import require_outbound_network
from ._metadata import VERSION
from .config import (
    SIGNALS,
    RuntimeConfig,
    Signal,
    _base_transport_error,
    _client_tls_error,
    _effective_headers,
    _endpoint_error,
    _signal_transport_error,
)

DEFAULT_METRICS_PATH = "/v1/metrics"
DEFAULT_LOGS_PATH = "/v1/logs"
DEFAULT_TRACES_PATH = "/v1/traces"
_SIGNAL_PATHS: Final[dict[Signal, str]] = {
    "metrics": DEFAULT_METRICS_PATH,
    "logs": DEFAULT_LOGS_PATH,
    "traces": DEFAULT_TRACES_PATH,
}
DEFAULT_PROFILES_PATH = "/v1development/profiles"

MAX_PROTOBUF_BYTES: Final = 1_000_000
_MAX_RESPONSE_BYTES: Final = 65_536
_RETRY_DELAY: Final = 0.5
_RETRYABLE: Final = frozenset({429, 502, 503, 504})
# One warning per signal and cause in this window keeps a dead receiver from flooding the log.
_FAILURE_LOG_INTERVAL: Final = 300.0
_LOG = logging.getLogger(__name__)

# Bucket boundaries of every duration histogram, in seconds.
DURATION_BOUNDS: Final = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.075,
    0.1,
    0.25,
    0.5,
    0.75,
    1.0,
    2.5,
    5.0,
    7.5,
    10.0,
)

AttrValue = str | int | float | bool
Attributes = tuple[tuple[str, AttrValue], ...]
DropReason = Literal["http_4xx", "http_5xx", "network", "timeout", "redis_overflow", "oversized"]


class StopEvent(Protocol):
    def is_set(self) -> bool: ...
    def wait(self, timeout: float, /) -> bool: ...


@dataclass(frozen=True)
class MetricDataPoint:
    attributes: Attributes
    time_unix_nano: int
    value: int | float
    start_time_unix_nano: int = 0
    # Set for a histogram point only, where `value` is the sum of the observations.
    bucket_counts: tuple[int, ...] = ()


@dataclass(frozen=True)
class MetricSeries:
    name: str
    description: str
    unit: str
    kind: Literal["gauge", "sum", "histogram"]
    datapoints: tuple[MetricDataPoint, ...]
    is_monotonic: bool = False


@dataclass(frozen=True)
class LogRecordData:
    time_unix_nano: int
    severity_number: int
    severity_text: str
    body: str
    attributes: Attributes
    event_name: str = ""
    trace_id: bytes = b""
    span_id: bytes = b""
    observed_time_unix_nano: int = 0


@dataclass(frozen=True)
class SpanEventData:
    time_unix_nano: int
    name: str
    attributes: Attributes


@dataclass(frozen=True)
class SpanData:
    trace_id: bytes
    span_id: bytes
    parent_span_id: bytes
    name: str
    kind: int
    start_time_unix_nano: int
    end_time_unix_nano: int
    attributes: Attributes
    events: tuple[SpanEventData, ...] = ()
    status_code: int = 0
    status_message: str = ""


def observe_duration[Key](
    histograms: dict[Key, tuple[tuple[int, ...], float]], key: Key, seconds: float
) -> None:
    """Add one duration to the cumulative bucket counts and sum held for a key."""
    counts, total = histograms.get(key, ((0,) * (len(DURATION_BOUNDS) + 1), 0.0))
    bucket = bisect_left(DURATION_BOUNDS, seconds)  # Upper bounds are inclusive.
    counts = (*counts[:bucket], counts[bucket] + 1, *counts[bucket + 1 :])
    histograms[key] = counts, total + seconds


def signal_url(base_endpoint: str, signal_path: str) -> str:
    """Join an OTLP/HTTP base endpoint and signal path without duplicate slashes."""
    return f"{base_endpoint.rstrip('/')}/{signal_path.lstrip('/')}"


# Field numbers and wire types follow opentelemetry-proto v1.10.0.
# The tests pin independent fixtures against that revision's .proto definitions.
def _varint(value: int) -> bytes:
    if not 0 <= value < 1 << 64:
        raise ValueError("Invalid unsigned protobuf integer.")
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return bytes(result)


def _message(field: int, data: bytes | bytearray) -> bytes:
    return _varint(field << 3 | 2) + _varint(len(data)) + data


def _bytes(field: int, value: bytes) -> bytes:
    return _message(field, value) if value else b""


def _text(field: int, value: str) -> bytes:
    return _bytes(field, value.encode("utf-8"))


def _uint(field: int, value: int) -> bytes:
    return _varint(field << 3) + _varint(value) if value else b""


def _fixed64(field: int, value: int) -> bytes:
    return _varint(field << 3 | 1) + pack("<Q", value) if value else b""


def _any_value(value: AttrValue) -> bytes:
    # Oneof values must retain their type even for empty string, zero or false.
    if isinstance(value, str):
        return _message(1, value.encode("utf-8"))
    if isinstance(value, bool):
        return b"\x10" + _varint(int(value))
    if isinstance(value, int):
        if not -(1 << 63) <= value < 1 << 63:
            raise ValueError("Invalid signed protobuf integer.")
        return b"\x18" + _varint(value % (1 << 64))
    return b"\x21" + pack("<d", value)


def _attributes(field: int, attributes: Attributes) -> bytes:
    return b"".join(
        _message(field, _text(1, key) + _message(2, _any_value(value))) for key, value in attributes
    )


def _histogram_point(point: MetricDataPoint) -> bytes:
    return (
        _fixed64(2, point.start_time_unix_nano)
        + _fixed64(3, point.time_unix_nano)
        + _fixed64(4, sum(point.bucket_counts))
        + b"\x29"
        + pack("<d", point.value)
        + _message(6, pack(f"<{len(point.bucket_counts)}Q", *point.bucket_counts))
        + _message(7, pack(f"<{len(DURATION_BOUNDS)}d", *DURATION_BOUNDS))
        + _attributes(9, point.attributes)
    )


def _point(point: MetricDataPoint) -> bytes:
    if point.bucket_counts:
        return _histogram_point(point)
    value = (
        b"\x31" + pack("<q", point.value)
        if isinstance(point.value, int)
        else b"\x21" + pack("<d", point.value)
    )
    return (
        _fixed64(2, point.start_time_unix_nano)
        + _fixed64(3, point.time_unix_nano)
        + value
        + _attributes(7, point.attributes)
    )


@dataclass(frozen=True)
class _MetricGroup:
    metadata: bytes
    field: int
    suffix: bytes

    def encode(self, points: bytes | bytearray) -> bytes:
        return _message(2, self.metadata + _message(self.field, points + self.suffix))

    def size(self, points_size: int) -> int:
        return _message_size(len(self.metadata) + _message_size(points_size + len(self.suffix)))


def _metric_group(series: MetricSeries) -> _MetricGroup:
    metadata = _text(1, series.name) + _text(2, series.description) + _text(3, series.unit)
    if series.kind == "gauge":
        return _MetricGroup(metadata, 5, b"")
    if series.kind == "histogram":
        return _MetricGroup(metadata, 9, _uint(2, 2))  # Cumulative temporality.
    return _MetricGroup(metadata, 7, _uint(2, 2) + _uint(3, int(series.is_monotonic)))


def _log(record: LogRecordData) -> bytes:
    return (
        _fixed64(1, record.time_unix_nano)
        + _uint(2, record.severity_number)
        + _text(3, record.severity_text)
        + _message(5, _any_value(record.body))
        + _attributes(6, record.attributes)
        + _bytes(9, record.trace_id)
        + _bytes(10, record.span_id)
        + _fixed64(11, record.observed_time_unix_nano)
        + _text(12, record.event_name)
    )


def _span_event(event: SpanEventData) -> bytes:
    return (
        _fixed64(1, event.time_unix_nano) + _text(2, event.name) + _attributes(3, event.attributes)
    )


def _span(span: SpanData) -> bytes:
    status = _text(2, span.status_message) + _uint(3, span.status_code)
    return (
        _bytes(1, span.trace_id)
        + _bytes(2, span.span_id)
        + _bytes(4, span.parent_span_id)
        + _text(5, span.name)
        + _uint(6, span.kind)
        + _fixed64(7, span.start_time_unix_nano)
        + _fixed64(8, span.end_time_unix_nano)
        + _attributes(9, span.attributes)
        + b"".join(_message(11, _span_event(event)) for event in span.events)
        + _bytes(15, status)
    )


def _message_size(body_size: int) -> int:
    # All length-delimited wrapper field numbers in the chunk size calculation fit one byte.
    return 1 + max(1, (body_size.bit_length() + 6) // 7) + body_size


class _Envelope:
    def __init__(self, resource_attrs: Attributes, schema_url: str) -> None:
        self.resource = _message(1, _attributes(1, resource_attrs))
        self.schema = _text(3, schema_url)
        self.scope = _message(1, _text(1, "dispatcharr2otel") + _text(2, VERSION))

    def size(self, items_size: int) -> int:
        scope_size = _message_size(len(self.scope) + items_size + len(self.schema))
        return _message_size(len(self.resource) + scope_size + len(self.schema))

    def encode(self, items: bytes | bytearray) -> bytes:
        if not items:
            return b""  # Empty Export*ServiceRequest, not an empty resource envelope.
        scope = _message(2, self.scope + items + self.schema)
        return _message(1, self.resource + scope + self.schema)


def encode_metrics_request(
    resource_attrs: Attributes,
    series_list: Sequence[MetricSeries],
    schema_url: str = sem.SCHEMA_URL,
) -> bytes:
    """Encode one metrics request, without transport chunking or compression."""
    items = (
        _metric_group(series).encode(
            b"".join(_message(1, _point(point)) for point in series.datapoints)
        )
        for series in series_list
        if series.datapoints
    )
    return _Envelope(resource_attrs, schema_url).encode(b"".join(items))


def encode_logs_request(
    resource_attrs: Attributes, records: Sequence[LogRecordData], schema_url: str = sem.SCHEMA_URL
) -> bytes:
    """Encode one logs request, without transport chunking or compression."""
    return _Envelope(resource_attrs, schema_url).encode(
        b"".join(_message(2, _log(r)) for r in records)
    )


def encode_traces_request(
    resource_attrs: Attributes, spans: Sequence[SpanData], schema_url: str = sem.SCHEMA_URL
) -> bytes:
    """Encode one traces request, without transport chunking or compression."""
    return _Envelope(resource_attrs, schema_url).encode(
        b"".join(_message(2, _span(s)) for s in spans)
    )


def _metric_items(
    series_list: Sequence[MetricSeries],
) -> Iterator[tuple[_MetricGroup | None, bytes]]:
    for series in series_list:
        group = _metric_group(series)
        for point in series.datapoints:
            yield group, _message(1, _point(point))


@dataclass
class _ChunkBuffer:
    envelope: _Envelope
    count: int = 0
    entries: bytearray = field(default_factory=bytearray)
    group: _MetricGroup | None = None
    points: bytearray = field(default_factory=bytearray)

    def size_with(self, group: _MetricGroup | None, item: bytes) -> int:
        if group is None:
            size = len(self.entries) + len(item)
        elif group is self.group:
            size = len(self.entries) + group.size(len(self.points) + len(item))
        else:
            size = len(self.entries) + group.size(len(item))
            if self.group is not None:
                size += self.group.size(len(self.points))
        return self.envelope.size(size)

    def add(self, group: _MetricGroup | None, item: bytes) -> None:
        if group is not self.group:
            self.flush_group()
            self.group = group
        if group is None:
            self.entries.extend(item)
        else:
            self.points.extend(item)
        self.count += 1

    def flush_group(self) -> None:
        if self.group is not None:
            self.entries.extend(self.group.encode(self.points))
            self.group = None
            self.points.clear()

    def encode(self) -> bytes:
        self.flush_group()
        return self.envelope.encode(self.entries)


def _chunks(
    envelope: _Envelope, items: Iterable[tuple[_MetricGroup | None, bytes]], limit: int
) -> Iterator[tuple[bytes | None, int]]:
    buffer = _ChunkBuffer(envelope)
    for group, item in items:
        if buffer.size_with(group, item) > MAX_PROTOBUF_BYTES:
            if buffer.count:
                yield buffer.encode(), buffer.count
                buffer = _ChunkBuffer(envelope)
            if buffer.size_with(group, item) > MAX_PROTOBUF_BYTES:
                yield None, 1  # Do not silently skip an item and ACK the following cursors.
                return
        buffer.add(group, item)
        if buffer.count == limit:
            yield buffer.encode(), buffer.count
            buffer = _ChunkBuffer(envelope)
    if buffer.count:
        yield buffer.encode(), buffer.count


@dataclass(frozen=True)
class ExportOperationStats:
    """Durations of the export attempts of one signal. `error_type` is empty on success."""

    signal: Signal
    error_type: str
    bucket_counts: tuple[int, ...]
    total_seconds: float


@dataclass(frozen=True)
class ExportDropStats:
    signal: Signal
    reason: DropReason
    count: int


@dataclass(frozen=True)
class ExportItemStats:
    """Items the receiver accepted, or refused in a partial success when `error_type` is set."""

    signal: Signal
    count: int
    error_type: str = ""


@dataclass(frozen=True)
class ExporterStats:
    start_time_unix_nano: int
    operations: tuple[ExportOperationStats, ...] = ()
    dropped: tuple[ExportDropStats, ...] = ()
    exported: tuple[ExportItemStats, ...] = ()
    auth_paused: bool = False  # At least one signal is paused.
    rejected_items: int = 0
    oversized_items: int = 0


@dataclass(frozen=True)
class ExportSignalStatus:
    """Times of completed delivery attempts, in Unix seconds. Never records inputs."""

    last_success: int | None = None
    last_failure: int | None = None
    failure_code: str | None = None


@dataclass(frozen=True)
class _Attempt:
    ok: bool = False
    reason: DropReason | None = None
    status: int | None = None
    retryable: bool = False
    rejected: int = 0
    retry_after: float = 0.0
    # Diagnostic sub-cause of a "network" failure; the drop reason stays "network".
    detail: str | None = None


def _remaining_timeout(deadline: float, timeout: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError
    return min(timeout, remaining)


class _DeadlineReader(RawIOBase):
    def __init__(self, raw: RawIOBase, sock: socket, remaining: Callable[[], float]) -> None:
        self._raw = raw
        self._sock = sock
        self._remaining = remaining

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Buffer) -> int | None:
        self._sock.settimeout(self._remaining())
        return self._raw.readinto(buffer)

    def close(self) -> None:
        try:
            self._raw.close()
        finally:
            super().close()

    def fileno(self) -> int:
        return self._raw.fileno()


def _response_with_deadline(remaining: Callable[[], float]) -> type[HTTPResponse]:
    class DeadlineResponse(HTTPResponse):
        def __init__(self, sock: socket, debuglevel: int = 0, method: str | None = None) -> None:
            super().__init__(sock, debuglevel, method=method)
            # Install before HTTPResponse.begin() parses anything. CPython's raw SocketIO
            # does one recv_into per readinto and keeps the socket alive after urllib
            # closes the connection. Keep that reference and the normal HTTP parser.
            fp = self.fp
            if not isinstance(fp, BufferedReader) or not isinstance(fp.raw, SocketIO):
                self.close()
                raise HTTPException("Unexpected OTLP response stream.")
            self.fp = BufferedReader(_DeadlineReader(fp.detach(), sock, remaining))

    return DeadlineResponse


def _deadline_connection(
    host: str,
    port: int | None = None,
    timeout: float = 2.0,
    source_address: tuple[str, int] | None = None,
    blocksize: int = 8192,
    *,
    deadline: float,
    context: ssl.SSLContext | None = None,
) -> HTTPConnection:
    # Dispatcharr exposes the constructors as guarded callables, not classes.
    connection = (
        HTTPConnection(
            host, port, timeout=timeout, source_address=source_address, blocksize=blocksize
        )
        if context is None
        else HTTPSConnection(
            host,
            port,
            timeout=timeout,
            source_address=source_address,
            blocksize=blocksize,
            context=context,
        )
    )
    remaining = partial(_remaining_timeout, deadline, timeout)
    hooks = vars(connection)
    connect: Callable[..., socket] = hooks["_create_connection"]
    send = connection.send

    def connect_with_deadline(address, _timeout, source_address) -> socket:
        # Keep DNS/address fallback in CPython's connector and refresh the timeout
        # on the TCP socket before HTTPSConnection performs its verified handshake.
        sock = connect(address, remaining(), source_address)
        if context is not None:
            try:
                sock.settimeout(remaining())
            except OSError:
                sock.close()
                raise
        return sock

    def send_with_deadline(data) -> None:
        # http.client sends the request headers and bytes body separately.
        if connection.sock is None and connection.auto_open:
            connection.connect()
        if connection.sock is not None:
            connection.sock.settimeout(remaining())
        send(data)

    # Install only on this connection, including the reader used before begin().
    hooks.update(_create_connection=connect_with_deadline, send=send_with_deadline)
    connection.response_class = _response_with_deadline(remaining)
    return connection


class _ExportRequest(request.Request):
    deadline: float | None = None


class _OtlpHandler(request.HTTPHandler, request.HTTPSHandler):
    # build_opener replaces both default handlers; all exports use guarded constructors.
    def __init__(self, tls: ssl.SSLContext) -> None:
        super().__init__(context=tls)
        self._tls = tls

    def http_open(self, req: request.Request):
        if isinstance(req, _ExportRequest) and req.deadline is not None:
            return self.do_open(partial(_deadline_connection, deadline=req.deadline), req)
        return self.do_open(HTTPConnection, req)

    def https_open(self, req: request.Request):
        if isinstance(req, _ExportRequest) and req.deadline is not None:
            connection = partial(_deadline_connection, deadline=req.deadline, context=self._tls)
            return self.do_open(connection, req)
        return self.do_open(HTTPSConnection, req, context=self._tls)


def _reject_key_password() -> Never:
    # Providing a callback prevents OpenSSL's default interactive password prompt.
    raise ValueError("Encrypted TLS client keys are not supported.")


class _NoRedirect(request.HTTPRedirectHandler):
    # Decline before parsing Location. The default error handler raises for the original response.
    def http_error_302(self, req, fp, code, msg, headers) -> None:
        return None

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


def _read_varint(body: bytes, offset: int) -> tuple[int, int]:
    value = 0
    for shift in range(0, 64, 7):
        if offset == len(body):
            break
        byte = body[offset]
        offset += 1
        value |= (byte & 127) << shift
        if byte < 128 and value < (1 << 64):
            return value, offset
    raise ValueError("Invalid OTLP response.")


def _response_fields(body: bytes) -> Iterator[tuple[int, int, int | bytes]]:
    offset = 0
    while offset < len(body):
        tag, offset = _read_varint(body, offset)
        field, wire = tag >> 3, tag & 7
        if not field or field >= 1 << 29:
            raise ValueError("Invalid OTLP response.")
        if wire == 0:
            value, offset = _read_varint(body, offset)
            yield field, wire, value
            continue
        if wire == 2:
            size, offset = _read_varint(body, offset)
        elif wire in {1, 5}:
            size = 8 if wire == 1 else 4
        else:
            raise ValueError("Invalid OTLP response.")
        if offset + size > len(body):
            raise ValueError("Invalid OTLP response.")
        yield field, wire, body[offset : offset + size]
        offset += size


def _rejected_items(body: bytes) -> int:
    # All three v1.10.0 Export*ServiceResponse messages carry partial_success (1),
    # with rejected count (1) and a text message (2). Never use the message in diagnostics.
    # For duplicate fields, protobuf's singular scalar semantics are last value wins.
    rejected = 0
    for number, wire, nested in _response_fields(body):
        if (number, wire) == (1, 2) and isinstance(nested, bytes):
            for child_number, child_wire, value in _response_fields(nested):
                if (child_number, child_wire) == (1, 0) and isinstance(value, int):
                    if value >= 1 << 63:
                        raise ValueError("Invalid OTLP response.")
                    rejected = value
    return rejected


def _retry_after_seconds(headers: Message) -> float:
    values = headers.get_all("Retry-After")
    if not values or len(values) != 1 or not isinstance(values[0], str):
        return 0.0
    value = values[0].strip(" \t")
    if not value.isascii() or not value.isprintable():
        return 0.0
    if value.isdecimal():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except ValueError:
        return 0.0
    # The obsolete asctime HTTP-date form has no zone but is still UTC.
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, when.timestamp() - time.time())


_NETWORK_CAUSES: Final = {
    "dns": "DNS lookup failed",
    "tls_verify": "TLS certificate verification failed",
    "tls": "TLS handshake failed",
    "refused": "connection refused",
    "reset": "connection reset",
    "unreachable": "network unreachable",
    "blocked": "outbound network blocked by Dispatcharr",
    "ca_bundle": "the CA bundle could not be loaded",
    "client_tls": "the TLS client certificate or key could not be loaded",
    "invalid_response": "invalid or truncated response",
}


def _network_detail(error: BaseException) -> str | None:
    """Classify a connection failure by exception type and errno only, never its text."""
    if isinstance(error, URLError) and isinstance(error.reason, BaseException):
        error = error.reason
    if isinstance(error, gaierror):
        return "dns"
    if isinstance(error, ssl.SSLCertVerificationError):
        return "tls_verify"
    if isinstance(error, ssl.SSLError):
        return "tls"
    if isinstance(error, ConnectionRefusedError):
        return "refused"
    if isinstance(error, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
        return "reset"
    if isinstance(error, PermissionError):
        return "blocked"
    if isinstance(error, OSError) and error.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH):
        return "unreachable"
    return None


def _failure_cause(result: _Attempt) -> tuple[str, str] | None:
    """Return a fixed rate-limit key and a message built only from status, reason and counts.

    None means the attempt was abandoned for shutdown, which is not a failure to report.
    """
    if result.status in (401, 403):
        return (
            f"http_{result.status}",
            f"HTTP {result.status}, the receiver rejected the credentials",
        )
    if result.status == 429:
        return "http_429", "HTTP 429, the receiver is rate limiting"
    if result.rejected:
        return "rejected", f"the receiver rejected {result.rejected} items"
    if result.status is not None:
        return f"http_{result.status}", f"HTTP {result.status}"
    if result.reason == "timeout":
        return "timeout", "timed out"
    if result.reason == "network":
        if result.detail in _NETWORK_CAUSES:
            return f"network_{result.detail}", _NETWORK_CAUSES[result.detail]
        return "network", "network error"
    return None


def delivery_failure_message(code: str) -> str | None:
    """Render a persisted cause code without returning arbitrary Redis text."""
    if code.startswith("network_"):
        return _NETWORK_CAUSES.get(code.removeprefix("network_"))
    if code.startswith("http_"):
        status = code.removeprefix("http_")
        if len(status) == 3 and status.isascii() and status.isdecimal() and status[0] != "0":
            cause = _failure_cause(_Attempt(status=int(status)))
            return cause[1] if cause else None
    if code == "rejected":
        return "the receiver rejected items"
    if code in {"network", "timeout"}:
        cause = _failure_cause(_Attempt(reason="network" if code == "network" else "timeout"))
        return cause[1] if cause else None
    return None


def _http_failure(status: int, headers: Message) -> _Attempt:
    reason: DropReason = "http_5xx" if status >= 500 else "http_4xx" if status >= 400 else "network"
    return _Attempt(
        reason=reason,
        status=status,
        retryable=status in _RETRYABLE,
        retry_after=_retry_after_seconds(headers) if status in (429, 503) else 0.0,
    )


class OtlpHttpExporter:
    """One synchronous exporter per leader generation. Not shared across threads."""

    def __init__(self, config: RuntimeConfig, resource_attrs: Attributes = ()) -> None:
        self._config = config
        self._resource_attrs = resource_attrs
        self._opener: request.OpenerDirector | None = None
        self._auth_paused_signals: set[Signal] = set()
        self._deferred: dict[Signal, tuple[float, DropReason]] = {}
        self._started = time.time_ns()
        self._operations: dict[tuple[Signal, str], tuple[tuple[int, ...], float]] = {}
        self._exported: dict[tuple[Signal, str], int] = {}
        self._dropped: dict[tuple[Signal, DropReason], int] = {}
        self._rejected = 0
        self._oversized = 0
        self._failure_logged: dict[tuple[Signal, str], float] = {}
        self._unrecovered: set[Signal] = set()
        self._delivery = {signal: ExportSignalStatus() for signal in SIGNALS}

    def update_config(self, config: RuntimeConfig, resource_attrs: Attributes) -> None:
        """Replace settings and resource; only a settings change clears auth pauses."""
        if config != self._config:
            self._auth_paused_signals.clear()
            # New settings deserve a fresh verdict, such as a second wrong credential.
            self._failure_logged.clear()
            self._opener = None
        if config.otlp_endpoint != self._config.otlp_endpoint:
            self._deferred.clear()
        else:
            for signal in SIGNALS:
                if config.endpoint_override(signal) != self._config.endpoint_override(signal):
                    self._deferred.pop(signal, None)
        self._config = config
        self._resource_attrs = resource_attrs

    def stats_snapshot(self) -> ExporterStats:
        """Return immutable counters and timings, with no inputs or response text."""
        return ExporterStats(
            self._started,
            tuple(
                ExportOperationStats(*key, *value)
                for key, value in sorted(self._operations.items())
            ),
            tuple(ExportDropStats(*key, count) for key, count in sorted(self._dropped.items())),
            tuple(
                ExportItemStats(signal, count, error_type)
                for (signal, error_type), count in sorted(self._exported.items())
            ),
            bool(self._auth_paused_signals),
            self._rejected,
            self._oversized,
        )

    def delivery_snapshot(self) -> tuple[bool, dict[Signal, ExportSignalStatus]]:
        """Return whether any signal is paused and the last completed delivery attempts."""
        return bool(self._auth_paused_signals), self._delivery.copy()

    def export_metrics(self, series: Sequence[MetricSeries], stop_event: StopEvent) -> bool:
        """Return True when every chunk finishes, including OTLP partial-success responses."""
        return self._export(
            "metrics",
            _metric_items(series),
            sum(len(s.datapoints) for s in series),
            500,
            stop_event,
        )

    def export_logs(
        self,
        records: Sequence[LogRecordData],
        stop_event: StopEvent,
        *,
        on_chunk_ack: Callable[[int], None] | None = None,
    ) -> bool:
        """On each finished chunk call on_chunk_ack with the cumulative exclusive index."""
        return self._export(
            "logs",
            ((None, _message(2, _log(r))) for r in records),
            len(records),
            500,
            stop_event,
            on_chunk_ack=on_chunk_ack,
        )

    def export_traces(
        self,
        spans: Sequence[SpanData],
        stop_event: StopEvent,
        *,
        deadline_seconds: float | None = None,
        max_retries: int = 1,
        on_chunk_ack: Callable[[int], None] | None = None,
    ) -> bool:
        """Export spans with a shared deadline and cumulative ACKs, as for logs."""
        return self._export(
            "traces",
            ((None, _message(2, _span(s))) for s in spans),
            len(spans),
            256,
            stop_event,
            on_chunk_ack=on_chunk_ack,
            deadline_seconds=deadline_seconds,
            max_retries=max_retries,
        )

    def _validation_error(self, signal: Signal) -> str | None:
        config = self._config
        if error := config.validation_error or _client_tls_error(
            config.otlp_client_certificate, config.otlp_client_key
        ):
            return error
        override = config.endpoint_override(signal)
        if override:
            if error := _endpoint_error(override, setting=f"otlp_{signal}_endpoint") or (
                _endpoint_error(config.otlp_endpoint) if config.otlp_endpoint else None
            ):
                return error
        elif error := _endpoint_error(config.otlp_endpoint):
            return error
        return _base_transport_error(
            config.otlp_endpoint, config.otlp_headers
        ) or _signal_transport_error(
            signal,
            config.otlp_endpoint,
            config.otlp_headers,
            override,
            config.headers_override(signal),
        )

    def _export(
        self,
        signal: Signal,
        items: Iterable[tuple[_MetricGroup | None, bytes]],
        count: int,
        limit: int,
        stop_event: StopEvent,
        *,
        on_chunk_ack: Callable[[int], None] | None = None,
        deadline_seconds: float | None = None,
        max_retries: int = 1,
    ) -> bool:
        if not count:
            return True
        if self._validation_error(signal) or stop_event.is_set():
            return False
        if signal in self._auth_paused_signals:
            self._drop(signal, "http_4xx", count)
            return False
        if deferred := self._deferred.get(signal):
            not_before, reason = deferred
            if time.monotonic() < not_before:
                self._drop(signal, reason, count)
                return False
            del self._deferred[signal]
        deadline = None if deadline_seconds is None else time.monotonic() + deadline_seconds
        acknowledged = 0
        try:
            envelope = _Envelope(self._resource_attrs, sem.SCHEMA_URL)
        except (UnicodeError, ValueError, StructError):
            return False
        chunks = _chunks(envelope, items, limit)
        while not stop_event.is_set():
            if deadline is not None and not time.monotonic() < deadline:
                self._drop(signal, "timeout", count - acknowledged)
                return False
            try:
                payload, size = next(chunks)
            except StopIteration:
                return acknowledged == count
            except (UnicodeError, ValueError, StructError):
                return False
            if payload is None:
                self._oversized += size
                self._drop(signal, "oversized", size)
                return False
            if stop_event.is_set():
                return False
            attempt = self._send(signal, payload, stop_event, deadline, max_retries)
            if not attempt.ok and not attempt.rejected:
                if attempt.reason is not None:
                    self._drop(signal, attempt.reason, count - acknowledged)
                return False
            acknowledged += size
            if attempt.rejected:  # OTLP partial_success: MUST NOT retry; acknowledge and carry on.
                self._rejected += attempt.rejected
                rejected = min(attempt.rejected, size)
                self._count_exported(signal, "rejected", rejected)
                self._count_exported(signal, "", size - rejected)
            else:
                self._count_exported(signal, "", size)
            if on_chunk_ack is not None:
                on_chunk_ack(acknowledged)
            if acknowledged == count:
                return True
        return False

    def _count_exported(self, signal: Signal, error_type: str, count: int) -> None:
        if count:
            key = (signal, error_type)
            self._exported[key] = self._exported.get(key, 0) + count

    def record_bridge_overflow(self, saturated_drains: int) -> None:
        """Count saturated in-process Redis drains, not estimated dropped spans."""
        if saturated_drains:
            self._drop("traces", "redis_overflow", saturated_drains)

    def _drop(self, signal: Signal, reason: DropReason, count: int) -> None:
        key = (signal, reason)
        self._dropped[key] = self._dropped.get(key, 0) + count

    def _log_outcome(self, signal: Signal, result: _Attempt) -> None:
        """Log an export's final outcome: a warning per signal and cause per window, and one
        recovery line after each warning, so a flapping receiver stays within the window too."""
        if result.ok:
            if signal in self._unrecovered:
                self._unrecovered.discard(signal)
                _LOG.info("OTLP %s exports are succeeding again", signal)
            return
        if (cause := _failure_cause(result)) is None:
            return
        key, message = cause
        now = time.monotonic()
        last = self._failure_logged.get((signal, key))
        if last is not None and now - last < _FAILURE_LOG_INTERVAL:
            return
        self._failure_logged[(signal, key)] = now
        self._unrecovered.add(signal)
        if result.status in (401, 403):
            message += "; this signal is paused until the OTLP settings change"
        _LOG.warning("OTLP %s export failed: %s", signal, message)

    def _send(
        self,
        signal: Signal,
        payload: bytes,
        stop_event: StopEvent,
        deadline: float | None,
        max_retries: int,
    ) -> _Attempt:
        started = time.monotonic()
        result = self._send_attempts(signal, payload, stop_event, deadline, max_retries)
        # One observation per export, retries included. A cancelled send has no outcome.
        error_type = result.reason or ("rejected" if result.rejected else "")
        if result.ok or error_type:
            elapsed = time.monotonic() - started
            observe_duration(self._operations, (signal, error_type), elapsed)
        if result.ok:
            self._delivery[signal] = replace(
                self._delivery[signal], last_success=time.time_ns() // 1_000_000_000
            )
        elif cause := _failure_cause(result):
            self._delivery[signal] = replace(
                self._delivery[signal],
                last_failure=time.time_ns() // 1_000_000_000,
                failure_code=cause[0],
            )
        self._log_outcome(signal, result)
        return result

    def _send_attempts(
        self,
        signal: Signal,
        payload: bytes,
        stop_event: StopEvent,
        deadline: float | None,
        max_retries: int,
    ) -> _Attempt:
        data = self._compress(payload)
        retries = int(max_retries > 0)
        for attempt_index in range(1 + retries):
            if stop_event.is_set():
                return _Attempt()
            started = time.monotonic()
            if deadline is not None and not started < deadline:
                return _Attempt(reason="timeout")
            result = self._post(signal, data, deadline=deadline, stop_event=stop_event)
            finished = time.monotonic()
            if result.ok and deadline is not None and finished >= deadline:
                result = _Attempt(reason="timeout")
            if result.status in (401, 403):
                self._auth_paused_signals.add(signal)
            if result.retry_after > 0 and result.reason is not None:
                # Remember backpressure even on the last attempt, without extending the wait.
                self._deferred[signal] = (finished + result.retry_after, result.reason)
                if result.retry_after > _RETRY_DELAY:
                    return result
            if not result.retryable or attempt_index == retries:
                return result
            if deadline is not None and deadline - time.monotonic() <= _RETRY_DELAY:
                return result
            if stop_event.is_set() or stop_event.wait(_RETRY_DELAY):
                return result
        return _Attempt()  # The bounded loop always returns on its final attempt.

    def _compress(self, payload: bytes) -> bytes:
        if self._config.otlp_compression == "gzip":
            return gzip.compress(payload, compresslevel=1, mtime=0)
        return payload

    def _post(
        self,
        signal: Signal,
        data: bytes,
        *,
        deadline: float | None = None,
        stop_event: StopEvent | None = None,
        probe: bool = False,
    ) -> _Attempt:
        config = self._config
        if self._opener is None:
            try:
                tls = ssl.create_default_context(cafile=config.otlp_ca_bundle or None)
            except (OSError, ValueError):
                return _Attempt(reason="network", detail="ca_bundle")
            if config.otlp_client_certificate:
                try:
                    tls.load_cert_chain(
                        config.otlp_client_certificate,
                        config.otlp_client_key,
                        password=_reject_key_password,
                    )
                except (OSError, ValueError):
                    return _Attempt(reason="network", detail="client_tls")
            # urlopen's default redirect handler follows POST redirects as GETs. An
            # isolated opener avoids leaking headers and falsely ACKing a redirect.
            self._opener = request.build_opener(
                request.ProxyHandler({}), _OtlpHandler(tls), _NoRedirect()
            )
        try:
            base = config.otlp_endpoint
            override = config.endpoint_override(signal)
            url = override or signal_url(base, _SIGNAL_PATHS[signal])
            signal_headers, _ = _effective_headers(
                base, config.otlp_headers, override, config.headers_override(signal)
            )
            headers = dict(signal_headers)
            headers["Content-Type"] = "application/x-protobuf"
            if config.otlp_compression == "gzip":
                headers["Content-Encoding"] = "gzip"
            req = _ExportRequest(
                url,
                data=data,
                headers=headers,
                method="POST",
            )
            req.deadline = deadline
            require_outbound_network()
            if stop_event is not None and stop_event.is_set():
                return _Attempt()
            timeout = self._config.export_timeout_seconds
            if deadline is not None:
                timeout = _remaining_timeout(deadline, timeout)
            with self._opener.open(req, timeout=timeout) as response:
                if not 200 <= response.status < 300:
                    return _http_failure(response.status, response.headers)
                if probe:
                    return _Attempt(ok=True)
                # Inspect only the bounded protobuf ACK, not the diagnostic text.
                body = bytearray()
                while len(body) <= _MAX_RESPONSE_BYTES and response.length != 0:
                    if stop_event is not None and stop_event.is_set():
                        return _Attempt()
                    if deadline is not None and time.monotonic() >= deadline:
                        return _Attempt(reason="timeout")
                    fragment = response.read1(_MAX_RESPONSE_BYTES + 1 - len(body))
                    if not fragment:
                        if response.length:  # read1() can return EOF before Content-Length.
                            return _Attempt(
                                reason="network", retryable=True, detail="invalid_response"
                            )
                        break
                    body.extend(fragment)
                if len(body) > _MAX_RESPONSE_BYTES:
                    return _Attempt(reason="network", detail="invalid_response")
                rejected = _rejected_items(bytes(body))
                return _Attempt(ok=not rejected, rejected=rejected)
        except HTTPError as error:
            with suppress(OSError):
                error.close()
            return _http_failure(error.code, error.headers)
        except URLError as error:
            if isinstance(error.reason, TimeoutError):
                return _Attempt(reason="timeout", retryable=True)
            return _Attempt(
                reason="network",
                retryable=not isinstance(error.reason, ssl.SSLError),
                detail=_network_detail(error),
            )
        except TimeoutError:
            return _Attempt(reason="timeout", retryable=True)
        except (ssl.SSLError, PermissionError, ValueError) as error:
            return _Attempt(reason="network", detail=_network_detail(error))
        except (OSError, HTTPException) as error:
            return _Attempt(reason="network", retryable=True, detail=_network_detail(error))


def test_connection(config: RuntimeConfig) -> dict[str, str]:
    """POST an empty metrics request, returning a fixed, secret-free diagnostic."""
    exporter = OtlpHttpExporter(config)
    if error := exporter._validation_error("metrics"):
        return {"status": "error", "message": error}
    result = exporter._post("metrics", exporter._compress(b""), probe=True)
    if result.ok:
        return {
            "status": "ok",
            "message": (
                "The collector accepted an empty OTLP metrics request. This test does not resume "
                "exports paused after an authentication failure. They resume on a settings change "
                "or plugin reload."
            ),
        }
    cause = _failure_cause(result)
    detail = cause[1] if cause else "unknown failure"
    return {"status": "error", "message": f"The OTLP metrics request failed: {detail}."}
