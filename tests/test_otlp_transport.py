"""OTLP/protobuf conformance fixtures and HTTP boundary tests on loopback."""

from __future__ import annotations

import builtins
import errno
import gzip
import logging
import socket
import ssl
import subprocess
from collections import deque
from collections.abc import Generator, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from shutil import which
from struct import unpack
from threading import Event, Thread
from time import monotonic, sleep
from types import SimpleNamespace
from typing import Any, ClassVar, Self
from urllib.error import URLError

import pytest

from dispatcharr2otel import __version__, _semconv, otlp
from dispatcharr2otel.config import RuntimeConfig, parse_settings
from dispatcharr2otel.otlp import (
    ExportDropStats,
    ExportOperationStats,
    LogRecordData,
    MetricDataPoint,
    MetricSeries,
    OtlpHttpExporter,
    SpanData,
    SpanEventData,
    _Attempt,
    encode_logs_request,
    encode_metrics_request,
    encode_traces_request,
)
from dispatcharr2otel.otlp import (
    test_connection as probe_connection,
)

# libprotoc 35.1 --encode of the corresponding Export*ServiceRequest textproto
# using opentelemetry-proto v1.10.0 (ca839c51f706f5d53bfb46f06c3e90c3af3a52c6):
# https://github.com/open-telemetry/opentelemetry-proto/tree/ca839c51f706f5d53bfb46f06c3e90c3af3a52c6/opentelemetry/proto
# The textproto values are the synthetic samples below, with scope.version omitted
# so a plugin release does not require regenerating the fixtures.
_METRICS_WIRE = bytes.fromhex(
    "0ad5020a1f0a1d0a0c736572766963652e6e616d65120d0a0b64697370617463686172721296020a120a1064697370"
    "61746368617272326f74656c12a5010a0f73796e7468657469632e67617567651207412067617567651a01312a85010a6f"
    "19140000000000000021000000000000f43f3a120a0c746573742e626f6f6c65616e120210003a1b0a0c746573742e696e"
    "7465676572120b1880ffffffffffffffff013a170a0a746573742e666c6f617412092100000000000000003a110a0b746573"
    "742e737472696e6712020a000a1219140000000000000031f9ffffffffffffff123d0a0d73796e7468657469632e73756d"
    "1205412073756d1a0242793a210a1b110a00000000000000191400000000000000310900000000000000100218011a1968"
    "747470733a2f2f736368656d612e6578616d706c652f76311a1968747470733a2f2f736368656d612e6578616d706c652f7631"
)
_LOGS_WIRE = bytes.fromhex(
    "0ad9010a1f0a1d0a0c736572766963652e6e616d65120d0a0b6469737061746368617272129a010a120a1064697370"
    "61746368617272326f74656c1269091400000000000000100d1a045741524e2a100a0e73796e74686574696320626f6479"
    "320e0a08746573742e6c6f67120210014a10303132333435363738396162636465665208303132333435363759150000"
    "0000000000620f73796e7468657469632e6576656e741a1968747470733a2f2f736368656d612e6578616d706c652f7631"
    "1a1968747470733a2f2f736368656d612e6578616d706c652f7631"
)
_TRACES_WIRE = bytes.fromhex(
    "0a98020a1f0a1d0a0c736572766963652e6e616d65120d0a0b646973706174636861727212d9010a120a1064697370"
    "61746368617272326f74656c12a7010a103031323334353637383961626364656612083031323334353637220837363534"
    "333231302a0e73796e7468657469632e7370616e3002390a00000000000000411e000000000000004a170a0a746573742e"
    "747261636512090a076578616d706c655a2c091400000000000000120f73796e7468657469632e6576656e741a100a0a7465"
    "73742e6576656e74120210017a14121073796e7468657469632073746174757318021a1968747470733a2f2f736368656d"
    "612e6578616d706c652f76311a1968747470733a2f2f736368656d612e6578616d706c652f7631"
)
_PARTIAL_REJECTION = bytes.fromhex("0a190801121573796e7468657469632d626f64792d63616e617279")
_WARNING_ONLY = bytes.fromhex("0a17121573796e7468657469632d626f64792d63616e617279")

_RESOURCE: otlp.Attributes = (("service.name", "dispatcharr"),)
_FIXTURE_SCHEMA = "https://schema.example/v1"
_GAUGE = MetricSeries(
    "synthetic.gauge",
    "A gauge",
    "1",
    "gauge",
    (
        MetricDataPoint(
            (
                ("test.boolean", False),
                ("test.integer", -128),
                ("test.float", 0.0),
                ("test.string", ""),
            ),
            20,
            1.25,
        ),
        MetricDataPoint((), 20, -7),
    ),
)
_SUM = MetricSeries("synthetic.sum", "A sum", "By", "sum", (MetricDataPoint((), 20, 9, 10),), True)
_LOG = LogRecordData(
    20,
    13,
    "WARN",
    "synthetic body",
    (("test.log", True),),
    "synthetic.event",
    b"0123456789abcdef",
    b"01234567",
    21,
)
_SPAN = SpanData(
    b"0123456789abcdef",
    b"01234567",
    b"76543210",
    "synthetic.span",
    2,
    10,
    30,
    (("test.trace", "example"),),
    (SpanEventData(20, "synthetic.event", (("test.event", True),)),),
    2,
    "synthetic status",
)


def _length_fields(packet: bytes, number: int) -> list[bytes]:
    """Read only the length-delimited fields needed to navigate protobuf envelopes."""
    cursor = 0

    def varint() -> int:
        nonlocal cursor
        result = 0
        for shift in range(0, 70, 7):
            octet = packet[cursor]
            cursor += 1
            result |= (octet & 127) << shift
            if octet < 128:
                return result
        pytest.fail("Invalid protobuf varint")

    values = []
    while cursor < len(packet):
        field_no, wire = divmod(varint(), 8)
        if wire == 2:
            size = varint()
            if field_no == number:
                values.append(packet[cursor : cursor + size])
            cursor += size
        else:
            assert field_no != number, "Expected a length-delimited field"
            if wire == 0:
                varint()
            else:
                cursor += {1: 8, 5: 4}[wire]
    assert cursor == len(packet)
    return values


def _assert_fixture(actual: bytes, upstream: bytes) -> None:
    (resource,) = _length_fields(actual, 1)
    (expected_resource,) = _length_fields(upstream, 1)
    (scope,) = _length_fields(resource, 2)
    (expected_scope,) = _length_fields(expected_resource, 2)
    (instrumentation,) = _length_fields(scope, 1)
    (expected_instrumentation,) = _length_fields(expected_scope, 1)
    assert _length_fields(resource, 1) == _length_fields(expected_resource, 1)
    assert _length_fields(scope, 2) == _length_fields(expected_scope, 2)
    assert _length_fields(resource, 3) == _length_fields(expected_resource, 3)
    assert _length_fields(scope, 3) == _length_fields(expected_scope, 3)
    assert _length_fields(instrumentation, 1) == _length_fields(expected_instrumentation, 1)
    assert _length_fields(instrumentation, 2) == [__version__.encode()]


def test_metrics_wire_matches_pinned_upstream_fixture() -> None:
    _assert_fixture(
        encode_metrics_request(_RESOURCE, [_GAUGE, _SUM], _FIXTURE_SCHEMA), _METRICS_WIRE
    )


def test_histogram_encodes_inclusive_bucket_bounds() -> None:
    held: dict[str, tuple[tuple[int, ...], float]] = {}
    for seconds in (0.005, 0.006, 60.0):
        otlp.observe_duration(held, "one", seconds)
    counts, total = held["one"]
    point = otlp.MetricDataPoint((("k", "v"),), 2, total, 1, counts)
    payload = encode_metrics_request(
        _RESOURCE, [otlp.MetricSeries("h", "", "s", "histogram", (point,))], _FIXTURE_SCHEMA
    )
    (resource,) = _length_fields(payload, 1)
    (scope,) = _length_fields(resource, 2)
    (metric,) = _length_fields(scope, 2)
    (histogram,) = _length_fields(metric, 9)
    assert histogram.endswith(b"\x10\x02")  # Cumulative temporality.
    (encoded,) = _length_fields(histogram, 1)
    (buckets,) = _length_fields(encoded, 6)
    (bounds,) = _length_fields(encoded, 7)
    expected = [1, 1, *[0] * (len(otlp.DURATION_BOUNDS) - 2), 1]
    assert list(unpack(f"<{len(buckets) // 8}Q", buckets)) == expected
    assert list(unpack(f"<{len(bounds) // 8}d", bounds)) == list(otlp.DURATION_BOUNDS)


def test_logs_wire_matches_pinned_upstream_fixture() -> None:
    _assert_fixture(encode_logs_request(_RESOURCE, [_LOG], _FIXTURE_SCHEMA), _LOGS_WIRE)


def test_traces_wire_matches_pinned_upstream_fixture() -> None:
    _assert_fixture(encode_traces_request(_RESOURCE, [_SPAN], _FIXTURE_SCHEMA), _TRACES_WIRE)


@dataclass
class WireServer:
    endpoint: str = ""
    received: list[tuple[str, dict[str, str], bytes]] = field(default_factory=list)
    responses: deque[tuple[int, bytes, dict[str, str]]] = field(default_factory=deque)
    header_delay: float = 0.0
    header_trickle_interval: float = 0.0
    body_delay: float = 0.0

    def reply(self, status: int, body: bytes = b"", **headers: str) -> None:
        self.responses.append((status, body, headers))

    def config(self, **settings: Any) -> RuntimeConfig:
        return parse_settings(
            {"settings": {"otlp_endpoint": self.endpoint, "otlp_compression": "none", **settings}}
        )

    def exporter(self) -> OtlpHttpExporter:
        return OtlpHttpExporter(self.config(), _RESOURCE)


@contextmanager
def _wire_server(tls: ssl.SSLContext | None = None) -> Generator[WireServer]:
    wire = WireServer()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass  # Do not emit URLs, headers or peer metadata even during a failing test.

        def do_POST(self) -> None:
            path = self.path
            if path is None:
                return
            headers = {name.lower(): value for name, value in self.headers.items()}
            wire.received.append(
                (path, headers, self.rfile.read(int(headers.get("content-length", "0"))))
            )
            status, body, extra = wire.responses.popleft() if wire.responses else (200, b"", {})
            if wire.header_delay:
                sleep(wire.header_delay)
            self.send_response(status)
            self.send_header("Content-Type", "application/x-protobuf")
            if "Content-Length" not in extra:
                self.send_header("Content-Length", str(len(body)))
            for name, value in extra.items():
                self.send_header(name, value)
            with suppress(BrokenPipeError, ConnectionResetError):
                if wire.header_trickle_interval:
                    self.flush_headers()
                    self.wfile.write(b"X-Synthetic: ")
                    for _ in range(7):
                        sleep(wire.header_trickle_interval)
                        self.wfile.write(b"a")
                    self.wfile.write(b"\r\n")
                self.end_headers()
                if wire.body_delay:
                    sleep(wire.body_delay)
                self.wfile.write(body)

        def do_GET(self) -> None:
            # Should only be reached by an accidental use of urllib's default redirect handler.
            self.do_POST()

    with ThreadingHTTPServer(("localhost", 0), Handler) as server:
        scheme = "http"
        if tls is not None:
            server.socket = tls.wrap_socket(server.socket, server_side=True)
            scheme = "https"
        wire.endpoint = f"{scheme}://localhost:{server.server_port}/otlp"
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield wire
        finally:
            server.shutdown()
            thread.join(timeout=2)


@pytest.fixture
def wire_server() -> Iterator[WireServer]:
    with _wire_server() as wire:
        yield wire


def _signal_items(payload: bytes) -> list[bytes]:
    (resource,) = _length_fields(payload, 1)
    (scope,) = _length_fields(resource, 2)
    assert _length_fields(resource, 3) == _length_fields(scope, 3) == [_semconv.SCHEMA_URL.encode()]
    return _length_fields(scope, 2)


def _metric_counts(payload: bytes) -> list[tuple[str, int]]:
    counts = []
    for metric in _signal_items(payload):
        (name,) = _length_fields(metric, 1)
        (points,) = _length_fields(metric, 5) + _length_fields(metric, 7)
        counts.append((name.decode(), len(_length_fields(points, 1))))
    return counts


def test_signal_endpoints_route_only_their_own_payload_and_scope_headers() -> None:
    with _wire_server() as metrics, _wire_server() as logs, _wire_server() as traces:
        config = metrics.config(
            otlp_metrics_endpoint=metrics.endpoint + "/incoming/metrics/",
            otlp_logs_endpoint=logs.endpoint.replace("localhost", socket.gethostbyname("localhost"))
            + "/v1/logs",
            otlp_traces_endpoint=traces.endpoint + "/span%20data",
            otlp_headers="Authorization=Bearer base-canary,X-Base=base-canary",
            otlp_traces_headers="Authorization=Bearer traces-canary",
        )
        exporter = OtlpHttpExporter(config, _RESOURCE)
        assert probe_connection(config)["status"] == "ok"
        assert exporter.export_metrics([_GAUGE], Event())
        assert exporter.export_logs([_LOG], Event())
        assert exporter.export_traces([_SPAN], Event())

    (probe, metric) = metrics.received
    (log,) = logs.received
    (trace,) = traces.received
    assert probe[0] == metric[0] == "/otlp/incoming/metrics/"
    assert probe[1]["authorization"] == metric[1]["authorization"] == "Bearer base-canary"
    assert probe[2] == b""
    assert _metric_counts(metric[2]) == [("synthetic.gauge", 2)]
    assert log[0] == "/otlp/v1/logs"
    assert "authorization" not in log[1] and "x-base" not in log[1]
    (log_item,) = _signal_items(log[2])
    assert _length_fields(log_item, 12) == [b"synthetic.event"]
    assert trace[0] == "/otlp/span%20data"
    assert trace[1]["authorization"] == "Bearer traces-canary" and "x-base" not in trace[1]
    (span_item,) = _signal_items(trace[2])
    assert _length_fields(span_item, 5) == [b"synthetic.span"]


def test_base_endpoint_fallback_and_override_without_base(wire_server: WireServer) -> None:
    config = wire_server.config(otlp_metrics_endpoint=" ", otlp_headers="X-Base=base-canary")
    exporter = OtlpHttpExporter(config, _RESOURCE)
    assert exporter.export_metrics([_GAUGE], Event())
    assert exporter.export_logs([_LOG], Event())
    assert exporter.export_traces([_SPAN], Event())
    assert [path for path, _, _ in wire_server.received] == [
        "/otlp/v1/metrics",
        "/otlp/v1/logs",
        "/otlp/v1/traces",
    ]
    assert all(headers.get("x-base") == "base-canary" for _, headers, _ in wire_server.received)

    standalone = wire_server.config(
        otlp_endpoint="",
        otlp_metrics_endpoint=wire_server.endpoint + "/metrics",
        otlp_headers="X-Base=base-canary",
        enable_logs=False,
        enable_traces=False,
    )
    assert probe_connection(standalone)["status"] == "ok"
    path, headers, _ = wire_server.received[-1]
    assert path == "/otlp/metrics" and "x-base" not in headers


def test_signal_endpoint_change_discards_backpressure_from_old_receiver(
    wire_server: WireServer,
) -> None:
    exporter = wire_server.exporter()
    wire_server.reply(429, **{"Retry-After": "60"})
    assert not exporter.export_metrics([_GAUGE], Event())
    exporter.update_config(
        wire_server.config(otlp_metrics_endpoint=wire_server.endpoint + "/replacement"), _RESOURCE
    )
    assert exporter.export_metrics([_GAUGE], Event())
    assert [path for path, _, _ in wire_server.received] == [
        "/otlp/v1/metrics",
        "/otlp/replacement",
    ]


def test_metric_chunks_split_datapoints_not_series_and_fill_next_series(
    wire_server: WireServer,
) -> None:
    large = replace(_GAUGE, datapoints=(_GAUGE.datapoints[0],) * 999)
    residual = replace(_SUM, datapoints=_SUM.datapoints * 2)
    assert wire_server.exporter().export_metrics([large, residual], Event())
    assert [path for path, _, _ in wire_server.received] == ["/otlp/v1/metrics"] * 3
    assert [_metric_counts(data) for _, _, data in wire_server.received] == [
        [(large.name, 500)],
        [(large.name, 499), (residual.name, 1)],
        [(residual.name, 1)],
    ]


def test_log_chunks_have_500_record_cap(wire_server: WireServer) -> None:
    acks: list[int] = []
    assert wire_server.exporter().export_logs([_LOG] * 1001, Event(), on_chunk_ack=acks.append)
    assert acks == [500, 1000, 1001]
    assert [len(_signal_items(body)) for _, _, body in wire_server.received] == [500, 500, 1]


def test_trace_chunks_have_256_span_cap(wire_server: WireServer) -> None:
    assert wire_server.exporter().export_traces([_SPAN] * 513, Event())
    assert [path for path, _, _ in wire_server.received] == ["/otlp/v1/traces"] * 3
    assert [len(_signal_items(body)) for _, _, body in wire_server.received] == [256, 256, 1]


@pytest.mark.parametrize("signal", ["metrics", "traces"])
def test_byte_cap_includes_metric_and_span_wrappers(wire_server: WireServer, signal: str) -> None:
    exporter = wire_server.exporter()
    attrs: otlp.Attributes = (("test.large", "a" * 16_384),)
    if signal == "metrics":
        point = replace(_SUM.datapoints[0], attributes=attrs)
        series = replace(_SUM, datapoints=(point,) * 72)
        assert exporter.export_metrics([series], Event())
        counts = [sum(n for _, n in _metric_counts(data)) for _, _, data in wire_server.received]
    else:
        span = replace(_SPAN, attributes=attrs)
        assert exporter.export_traces([span] * 72, Event())
        counts = [len(_signal_items(data)) for _, _, data in wire_server.received]
    assert counts == [60, 12]
    assert all(len(data) <= 1_000_000 for _, _, data in wire_server.received)


def test_byte_cap_applies_before_compression_and_chunks_greedily(wire_server: WireServer) -> None:
    records = [replace(_LOG, body=f"{i:03}" + "a" * (16_384 - 3)) for i in range(500)]
    exporter = OtlpHttpExporter(wire_server.config(otlp_compression="gzip"), _RESOURCE)
    assert exporter.export_logs(records, Event())
    bodies = []
    for path, headers, compressed in wire_server.received:
        assert path == "/otlp/v1/logs"
        assert (
            headers["content-type"] == "application/x-protobuf"
            and headers["content-encoding"] == "gzip"
        )
        payload = gzip.decompress(compressed)
        assert len(payload) <= 1_000_000
        bodies.extend(
            _length_fields(_length_fields(record, 5)[0], 1)[0] for record in _signal_items(payload)
        )
    assert [len(_signal_items(gzip.decompress(data))) for _, _, data in wire_server.received] == [
        60
    ] * 8 + [20]
    assert [body[:3] for body in bodies] == [f"{i:03}".encode() for i in range(500)]


def test_exact_byte_limit_is_accepted_but_oversize_record_is_not_acknowledged(
    wire_server: WireServer,
) -> None:
    record = replace(_LOG, body="a" * 999_500)
    base_length = len(encode_logs_request(_RESOURCE, [record]))
    edge = replace(record, body=record.body + "a" * (1_000_000 - base_length))
    oversized = replace(edge, body=edge.body + "a")
    exporter = wire_server.exporter()
    acks: list[int] = []
    assert not exporter.export_logs([edge, oversized, _LOG], Event(), on_chunk_ack=acks.append)
    assert [len(data) for _, _, data in wire_server.received] == [1_000_000]
    assert acks == [1]
    assert exporter.stats_snapshot().oversized_items == 1


@dataclass
class StopProbe:
    stopped: bool = False
    cancel_on_wait: bool = False
    waits: list[float] = field(default_factory=list)

    def is_set(self) -> bool:
        return self.stopped

    def wait(self, timeout: float) -> bool:
        self.waits.append(timeout)
        self.stopped |= self.cancel_on_wait
        return self.stopped


@pytest.mark.parametrize(
    ("status", "retry"),
    [(429, True), (502, True), (503, True), (504, True), (400, False), (500, False)],
)
def test_retryable_statuses_get_at_most_one_retry_and_abort_rest_of_tick(
    wire_server: WireServer, status: int, retry: bool
) -> None:
    for _ in range(2 if retry else 1):
        wire_server.reply(status, b"synthetic-body-canary")
    exporter = wire_server.exporter()
    stop = StopProbe()
    acks: list[int] = []
    assert not exporter.export_logs([_LOG] * 501, stop, on_chunk_ack=acks.append)
    assert stop.waits == ([0.5] if retry else [])
    assert not acks
    assert len(wire_server.received) == (2 if retry else 1)
    assert len({payload for _, _, payload in wire_server.received}) == 1
    stats = exporter.stats_snapshot()
    (attempts,) = stats.operations
    assert isinstance(attempts, ExportOperationStats)
    assert (attempts.signal, attempts.error_type, sum(attempts.bucket_counts)) == (
        "logs",
        "http_4xx" if status < 500 else "http_5xx",
        1,  # One export operation, whether or not it retried.
    )
    assert not stats.exported
    assert stats.dropped == (
        ExportDropStats("logs", "http_4xx" if status < 500 else "http_5xx", 501),
    )
    assert "synthetic-body-canary" not in repr(stats)


@pytest.mark.parametrize(
    ("status", "retry_after"), [(429, "60"), (503, "Thu, 01 Jan 1970 00:17:40 GMT")]
)
def test_retry_after_defers_only_throttled_signal_until_eligible(
    wire_server: WireServer, monkeypatch: pytest.MonkeyPatch, status: int, retry_after: str
) -> None:
    now = 50.0
    monkeypatch.setattr(
        otlp,
        "time",
        SimpleNamespace(monotonic=lambda: now, time=lambda: 1_000.0, time_ns=otlp.time.time_ns),
    )
    wire_server.reply(status, **{"Retry-After": retry_after})
    exporter = wire_server.exporter()
    stop = StopProbe()
    acks: list[int] = []

    assert not exporter.export_logs([_LOG], stop, on_chunk_ack=acks.append)
    assert [path for path, _, _ in wire_server.received] == ["/otlp/v1/logs"]
    assert stop.waits == [] and acks == []

    now = 109.0
    assert not exporter.export_logs([_LOG], stop, on_chunk_ack=acks.append)
    assert exporter.export_metrics([_GAUGE], stop)
    assert [path for path, _, _ in wire_server.received] == ["/otlp/v1/logs", "/otlp/v1/metrics"]
    assert stop.waits == [] and acks == []

    now = 110.0
    assert exporter.export_logs([_LOG], stop, on_chunk_ack=acks.append)
    assert [path for path, _, _ in wire_server.received] == [
        "/otlp/v1/logs",
        "/otlp/v1/metrics",
        "/otlp/v1/logs",
    ]
    assert wire_server.received[-1][2] == wire_server.received[0][2]
    assert stop.waits == [] and acks == [1]


@pytest.mark.parametrize(("status", "retry_after"), [(429, "0"), (503, "-60"), (502, "60")])
def test_retry_after_keeps_short_retry_without_applicable_delay(
    wire_server: WireServer, status: int, retry_after: str
) -> None:
    wire_server.reply(status, **{"Retry-After": retry_after})
    stop = StopProbe()
    assert wire_server.exporter().export_logs([_LOG], stop)
    assert [path for path, _, _ in wire_server.received] == ["/otlp/v1/logs"] * 2
    assert stop.waits == [0.5]


def test_retry_after_from_final_attempt_still_defers_traces(
    wire_server: WireServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 50.0
    monkeypatch.setattr(otlp.time, "monotonic", lambda: now)
    wire_server.reply(503)
    wire_server.reply(503, **{"Retry-After": "60"})
    exporter = wire_server.exporter()
    stop = StopProbe()
    assert not exporter.export_traces([_SPAN], stop, deadline_seconds=1.5)
    assert stop.waits == [0.5] and len(wire_server.received) == 2
    assert not exporter.export_traces([_SPAN], stop, deadline_seconds=1.5, max_retries=0)
    assert len(wire_server.received) == 2

    now = 110.0
    assert not exporter.export_traces([_SPAN], StopProbe(stopped=True))
    assert not exporter.export_traces([_SPAN], stop, deadline_seconds=0)
    assert len(wire_server.received) == 2
    assert exporter.export_traces([_SPAN], stop, deadline_seconds=1.5, max_retries=0)
    assert stop.waits == [0.5] and len(wire_server.received) == 3


def test_a_retry_can_ack_the_chunk_but_a_later_failure_cannot(wire_server: WireServer) -> None:
    wire_server.reply(429)
    wire_server.reply(200)
    wire_server.reply(400)
    exporter = wire_server.exporter()
    stop = StopProbe()
    acks: list[int] = []
    assert not exporter.export_logs([_LOG] * 1001, stop, on_chunk_ack=acks.append)
    assert acks == [500] and stop.waits == [0.5]
    assert [len(_signal_items(data)) for _, _, data in wire_server.received] == [500, 500, 500]
    assert exporter.stats_snapshot().dropped == (ExportDropStats("logs", "http_4xx", 501),)


@pytest.mark.parametrize("status", [401, 403])
def test_auth_pause_only_blocks_the_failed_signal(wire_server: WireServer, status: int) -> None:
    with _wire_server() as logs:
        settings = {
            "otlp_logs_endpoint": logs.endpoint + "/v1/logs",
            "otlp_logs_headers": "Authorization=Bearer auth-canary",
            "otlp_headers": "Authorization=Bearer metrics-canary",
        }
        exporter = OtlpHttpExporter(wire_server.config(**settings), _RESOURCE)
        logs.reply(status)
        stop = StopProbe()
        assert not exporter.export_logs([_LOG], stop)
        assert exporter.stats_snapshot().auth_paused

        settings["otlp_logs_headers"] = "authorization=Bearer auth-canary"
        exporter.update_config(wire_server.config(**settings), ())
        assert not exporter.export_logs([_LOG], stop)
        assert [path for path, _, _ in logs.received] == ["/otlp/v1/logs"]
        assert not stop.waits
        assert exporter.export_metrics([_GAUGE], stop), (
            "Healthy metrics must export while logs are paused"
        )
        ((metric_path, metric_headers, _),) = wire_server.received
        assert metric_path == "/otlp/v1/metrics"
        assert metric_headers["authorization"] == "Bearer metrics-canary"
        assert exporter.stats_snapshot().auth_paused
        assert "auth-canary" not in repr(exporter.stats_snapshot())

        settings["otlp_logs_headers"] = "Authorization=Bearer replacement-canary"
        exporter.update_config(wire_server.config(**settings), _RESOURCE)
        assert exporter.export_logs([_LOG], stop)
        assert not exporter.stats_snapshot().auth_paused
        assert [path for path, _, _ in logs.received] == ["/otlp/v1/logs", "/otlp/v1/logs"]
        assert logs.received[-1][1]["authorization"] == "Bearer replacement-canary"


def test_export_failures_are_logged_with_their_cause_once_per_window(
    wire_server: WireServer, caplog: pytest.LogCaptureFixture
) -> None:
    exporter = OtlpHttpExporter(
        wire_server.config(otlp_headers="Authorization=Bearer log-canary"), _RESOURCE
    )
    stop = StopProbe()
    caplog.set_level(logging.INFO, logger="dispatcharr2otel.otlp")
    wire_server.reply(500)
    wire_server.reply(500)
    assert not exporter.export_metrics([_GAUGE], stop)
    assert not exporter.export_metrics([_GAUGE], stop)
    wire_server.reply(429, **{"Retry-After": "60"})
    assert not exporter.export_logs([_LOG], stop)
    assert exporter.export_traces([_SPAN], stop)
    wire_server.reply(401)
    assert not exporter.export_traces([_SPAN], stop)
    messages = [(record.levelno, record.getMessage()) for record in caplog.records]
    assert messages == [
        (logging.WARNING, "OTLP metrics export failed: HTTP 500"),
        (logging.WARNING, "OTLP logs export failed: HTTP 429, the receiver is rate limiting"),
        (
            logging.WARNING,
            (
                "OTLP traces export failed: HTTP 401, the receiver rejected the credentials;"
                " this signal is paused until the OTLP settings change"
            ),
        ),
    ]
    assert "log-canary" not in caplog.text and wire_server.endpoint not in caplog.text
    exporter.update_config(wire_server.config(otlp_headers="Authorization=Bearer new"), _RESOURCE)
    assert exporter.export_traces([_SPAN], stop)
    assert caplog.records[-1].getMessage() == "OTLP traces exports are succeeding again"


def test_export_failure_logging_keys_on_cause_and_skips_retries_and_shutdown(
    wire_server: WireServer, caplog: pytest.LogCaptureFixture
) -> None:
    exporter = wire_server.exporter()
    caplog.set_level(logging.INFO, logger="dispatcharr2otel.otlp")
    wire_server.reply(503)
    assert exporter.export_metrics([_GAUGE], StopProbe())
    assert not caplog.records
    wire_server.reply(200, _PARTIAL_REJECTION)
    assert exporter.export_logs([_LOG], StopProbe())
    wire_server.reply(200, bytes.fromhex("0a190802121573796e7468657469632d626f64792d63616e617279"))
    assert exporter.export_logs([_LOG], StopProbe())
    assert [record.getMessage() for record in caplog.records] == [
        "OTLP logs export failed: the receiver rejected 1 items"
    ]
    # An attempt abandoned for shutdown has neither status nor reason and is not a failure.
    exporter._log_outcome("traces", _Attempt())
    assert len(caplog.records) == 1
    for token in ("first-wrong", "second-wrong"):
        exporter.update_config(
            wire_server.config(otlp_headers=f"Authorization=Bearer {token}"), _RESOURCE
        )
        wire_server.reply(401)
        assert not exporter.export_metrics([_GAUGE], StopProbe())
    assert [record.getMessage() for record in caplog.records[1:]] == [
        (
            "OTLP metrics export failed: HTTP 401, the receiver rejected the credentials;"
            " this signal is paused until the OTLP settings change"
        )
    ] * 2


def test_stop_prevents_send_retry_and_later_chunks(wire_server: WireServer) -> None:
    exporter = wire_server.exporter()
    assert not exporter.export_logs([_LOG], StopProbe(stopped=True))
    assert not wire_server.received
    wire_server.reply(503)
    waiting = StopProbe(cancel_on_wait=True)
    assert not exporter.export_logs([_LOG], waiting)
    assert len(wire_server.received) == 1 and waiting.waits == [0.5]
    event = Event()
    acks: list[int] = []

    def ack_and_stop(through: int) -> None:
        acks.append(through)
        event.set()

    assert not exporter.export_logs([_LOG] * 501, event, on_chunk_ack=ack_and_stop)
    assert acks == [500]
    assert len(wire_server.received) == 2


@pytest.mark.parametrize(
    ("error", "cause"),
    [
        (URLError(socket.gaierror(-2, "canary-host")), "DNS lookup failed"),
        (
            URLError(ssl.SSLCertVerificationError(1, "canary-cert")),
            "TLS certificate verification failed",
        ),
        (URLError(ssl.SSLError(1, "canary-tls")), "TLS handshake failed"),
        (URLError(ConnectionRefusedError(111, "canary-refused")), "connection refused"),
        (ConnectionResetError(104, "canary-reset"), "connection reset"),
        (URLError(OSError(errno.EHOSTUNREACH, "canary-route")), "network unreachable"),
        (PermissionError("canary-sandbox"), "outbound network blocked by Dispatcharr"),
        (URLError(OSError(errno.EIO, "canary-other")), "network error"),
    ],
)
def test_network_failures_log_a_safe_named_cause(
    wire_server: WireServer,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: BaseException,
    cause: str,
) -> None:
    exporter = wire_server.exporter()
    caplog.set_level(logging.WARNING, logger="dispatcharr2otel.otlp")

    def fail(opener: object, req: object, *, timeout: float) -> None:
        raise error

    monkeypatch.setattr(otlp.request.OpenerDirector, "open", fail)
    assert not exporter.export_traces([_SPAN], StopProbe(), max_retries=0)
    assert [record.getMessage() for record in caplog.records] == [
        f"OTLP traces export failed: {cause}"
    ]
    assert "canary" not in caplog.text
    # The published drop reason stays "network"; only the log names the sub-cause.
    assert [drop.reason for drop in exporter.stats_snapshot().dropped] == ["network"]


def test_unloadable_ca_bundle_is_named(
    wire_server: WireServer, caplog: pytest.LogCaptureFixture, tmp_path
) -> None:
    exporter = OtlpHttpExporter(
        wire_server.config(otlp_ca_bundle=str(tmp_path / "missing.pem")), _RESOURCE
    )
    caplog.set_level(logging.WARNING, logger="dispatcharr2otel.otlp")
    assert not exporter.export_traces([_SPAN], StopProbe(), max_retries=0)
    assert [record.getMessage() for record in caplog.records] == [
        "OTLP traces export failed: the CA bundle could not be loaded"
    ]


def test_mutual_tls_exports_and_rejects_encrypted_client_key_without_prompt(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    executable = which("openssl")
    assert executable, "The local TLS fixture requires the OpenSSL CLI."

    def openssl(*args: str) -> None:
        subprocess.run(
            (executable, *args),
            cwd=tmp_path,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=True,
            timeout=10,
        )

    openssl(
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-subj",
        "/CN=Synthetic test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-addext",
        "subjectKeyIdentifier=hash",
        "-keyout",
        "ca.key",
        "-out",
        "ca.pem",
    )
    (tmp_path / "leaf.ext").write_text(
        "[server]\nauthorityKeyIdentifier=keyid\nsubjectAltName=DNS:localhost\n"
        "extendedKeyUsage=serverAuth\n"
        "[client]\nauthorityKeyIdentifier=keyid\nextendedKeyUsage=clientAuth\n",
        encoding="utf-8",
    )
    for role in ("server", "client"):
        openssl(
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            f"/CN={role}",
            "-keyout",
            f"{role}.key",
            "-out",
            f"{role}.csr",
        )
        openssl(
            "x509",
            "-req",
            "-in",
            f"{role}.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-days",
            "2",
            "-out",
            f"{role}.pem",
            "-extfile",
            "leaf.ext",
            "-extensions",
            role,
        )
    openssl(
        "pkey",
        "-in",
        "client.key",
        "-aes-256-cbc",
        "-passout",
        "pass:synthetic",
        "-out",
        "encrypted-key-canary.pem",
    )
    ca = tmp_path / "ca.pem"
    server = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cafile=str(ca))
    server.verify_mode = ssl.CERT_REQUIRED
    server.load_cert_chain(tmp_path / "server.pem", tmp_path / "server.key")
    with _wire_server(server) as wire:
        context = {
            "data_dir": tmp_path,
            "settings": {"otlp_endpoint": wire.endpoint, "otlp_ca_bundle": str(ca)},
        }
        exporter = OtlpHttpExporter(parse_settings(context), _RESOURCE)
        assert not exporter.export_traces([_SPAN], Event(), max_retries=0)
        assert not wire.received

        context["settings"].update(
            otlp_client_certificate="client.pem", otlp_client_key="client.key"
        )
        exporter.update_config(parse_settings(context), _RESOURCE)
        assert exporter.export_traces([_SPAN], Event(), deadline_seconds=2, max_retries=0)
        assert [path for path, _, _ in wire.received] == ["/otlp/v1/traces"]

        capfd.readouterr()
        context["settings"]["otlp_client_key"] = "encrypted-key-canary.pem"
        result = probe_connection(parse_settings(context))
        assert result["status"] == "error" and "TLS client certificate or key" in result["message"]
        assert "encrypted-key-canary" not in result["message"]
        assert not capfd.readouterr().err
        assert [path for path, _, _ in wire.received] == ["/otlp/v1/traces"]


def test_trace_flush_passes_remaining_deadline_and_never_retries_when_disabled(
    wire_server: WireServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    exporter = wire_server.exporter()
    stop = StopProbe()
    timeouts: list[float] = []

    def network_timeout(opener: object, req: object, *, timeout: float) -> None:
        timeouts.append(timeout)
        raise URLError(TimeoutError("synthetic-timeout-canary"))

    # Use a constant monotonic clock so setting up TLS cannot make the assertion flaky.
    monkeypatch.setattr(otlp.time, "monotonic", lambda: 50.0)
    monkeypatch.setattr(otlp.request.OpenerDirector, "open", network_timeout)
    assert not exporter.export_traces([_SPAN], stop, deadline_seconds=0)
    assert timeouts == []
    assert not exporter.export_traces([_SPAN], stop, deadline_seconds=1.5, max_retries=0)
    assert timeouts == [1.5] and stop.waits == []
    assert not exporter.export_traces([_SPAN], stop, deadline_seconds=0.49)
    assert timeouts == [1.5, pytest.approx(0.49)] and stop.waits == []
    assert not exporter.export_traces([_SPAN], stop)
    assert timeouts[-2:] == [2.0, 2.0] and stop.waits == [0.5]
    assert "synthetic-timeout-canary" not in repr(exporter.stats_snapshot())


def test_trace_deadline_bounds_body_read_after_delayed_headers(wire_server: WireServer) -> None:
    exporter = wire_server.exporter()
    stop = StopProbe()
    assert exporter.export_traces([_SPAN], stop)  # Warm the opener outside the real budget.
    wire_server.header_delay = 0.35
    wire_server.body_delay = 0.55
    wire_server.reply(200, _WARNING_ONLY)

    started = monotonic()
    ack = exporter.export_traces([_SPAN], stop, deadline_seconds=0.65, max_retries=0)
    elapsed = monotonic() - started

    assert not ack, "The final response fragment arrived after the shared trace deadline"
    assert elapsed < 0.83, "The body read used the original socket timeout"
    assert exporter.stats_snapshot().dropped == (ExportDropStats("traces", "timeout", 1),)
    assert len(wire_server.received) == 2 and stop.waits == []


def test_trace_deadline_bounds_trickled_response_headers(wire_server: WireServer) -> None:
    exporter = wire_server.exporter()
    stop = StopProbe()
    assert exporter.export_traces([_SPAN], stop)  # Warm the opener outside the real budget.
    # Every fragment arrives inside the socket inactivity timeout, but the header
    # line takes at least 1.26s to finish. Allow scheduling slack around 0.65s.
    wire_server.header_trickle_interval = 0.18
    wire_server.reply(200, _WARNING_ONLY)

    acks: list[int] = []
    started = monotonic()
    ack = exporter.export_traces(
        [_SPAN], stop, deadline_seconds=0.65, max_retries=0, on_chunk_ack=acks.append
    )
    elapsed = monotonic() - started

    assert not ack and acks == []
    assert elapsed < 0.95, "Reading trickled headers outlasted the shared trace deadline"
    assert exporter.stats_snapshot().dropped == (ExportDropStats("traces", "timeout", 1),)
    assert [path for path, _, _ in wire_server.received] == ["/otlp/v1/traces"] * 2
    assert stop.waits == []


def test_https_trace_deadline_refreshes_timeout_before_verified_handshake(
    wire_server: WireServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 50.0
    connect = socket.create_connection
    handshakes: list[tuple[str, float | None]] = []

    def slow_tcp(*args, **kwargs):
        nonlocal now
        sock = connect(*args, **kwargs)
        now += 0.25  # Simulate time spent opening TCP, without sleeping.
        return sock

    def wrap_socket(context: ssl.SSLContext, sock: socket.socket, *, server_hostname: str):
        assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
        handshakes.append((server_hostname, sock.gettimeout()))
        return sock  # Intercept at the start of the handshake; the loopback peer speaks HTTP.

    monkeypatch.setattr(socket, "create_connection", slow_tcp)
    monkeypatch.setattr(ssl.SSLContext, "wrap_socket", wrap_socket)
    monkeypatch.setattr(
        otlp,
        "time",
        SimpleNamespace(monotonic=lambda: now, time_ns=otlp.time.time_ns),
    )
    wire_server.endpoint = wire_server.endpoint.replace("http://", "https://", 1)
    exporter = wire_server.exporter()
    acks: list[int] = []
    assert exporter.export_traces(
        [_SPAN], Event(), deadline_seconds=0.625, max_retries=0, on_chunk_ack=acks.append
    )
    assert handshakes == [("localhost", 0.375)]
    assert [path for path, _, _ in wire_server.received] == ["/otlp/v1/traces"]
    assert acks == [1]


def test_partial_rejections_and_warnings_are_acked_without_retry(
    wire_server: WireServer,
) -> None:
    wire_server.reply(200, _PARTIAL_REJECTION)
    wire_server.reply(200, _WARNING_ONLY)
    exporter = wire_server.exporter()
    stop = StopProbe()
    acks: list[int] = []
    assert exporter.export_logs([_LOG], stop, on_chunk_ack=acks.append)
    assert acks == [1] and len(wire_server.received) == 1 and stop.waits == []
    assert exporter.stats_snapshot().rejected_items == 1
    assert exporter.stats_snapshot().exported == (otlp.ExportItemStats("logs", 1, "rejected"),)
    assert exporter.export_logs([_LOG], stop, on_chunk_ack=acks.append)
    assert acks == [1, 1] and len(wire_server.received) == 2
    assert exporter.stats_snapshot().rejected_items == 1
    assert exporter.stats_snapshot().exported == (
        otlp.ExportItemStats("logs", 1, ""),
        otlp.ExportItemStats("logs", 1, "rejected"),
    )


def test_partial_rejection_acks_chunk_counts_once_and_continues_batch(
    wire_server: WireServer, caplog: pytest.LogCaptureFixture
) -> None:
    wire_server.reply(200, _PARTIAL_REJECTION)
    wire_server.reply(200, _WARNING_ONLY)
    exporter = wire_server.exporter()
    stop = StopProbe()
    acks: list[int] = []
    caplog.set_level(logging.INFO, logger="dispatcharr2otel.otlp")
    assert exporter.export_logs([_LOG] * 501, stop, on_chunk_ack=acks.append)
    assert acks == [500, 501]
    assert len(wire_server.received) == 2 and stop.waits == []
    stats = exporter.stats_snapshot()
    assert stats.rejected_items == 1
    assert stats.exported == (
        otlp.ExportItemStats("logs", 500, ""),
        otlp.ExportItemStats("logs", 1, "rejected"),
    )
    assert [record.getMessage() for record in caplog.records] == [
        "OTLP logs export failed: the receiver rejected 1 items",
        "OTLP logs exports are succeeding again",
    ]
    _, delivery = exporter.delivery_snapshot()
    assert delivery["logs"].failure_code == "rejected"
    assert delivery["logs"].last_failure is not None
    assert delivery["logs"].last_success is not None


def test_truncated_body_is_not_an_empty_ack(wire_server: WireServer) -> None:
    wire_server.reply(200, b"", **{"Content-Length": "10"})
    wire_server.reply(200, b"", **{"Content-Length": "10"})
    acks: list[int] = []
    stop = StopProbe()
    assert not wire_server.exporter().export_logs([_LOG], stop, on_chunk_ack=acks.append)
    assert acks == [] and stop.waits == [0.5]


def test_redirect_neither_sends_second_request_nor_acks(wire_server: WireServer) -> None:
    wire_server.reply(
        302, b"synthetic-redirect-canary", Location=wire_server.endpoint + "/elsewhere"
    )
    exporter = OtlpHttpExporter(
        wire_server.config(otlp_headers="Authorization=Bearer auth-canary"), _RESOURCE
    )
    acks: list[int] = []
    stop = StopProbe()
    assert not exporter.export_logs([_LOG], stop, on_chunk_ack=acks.append)
    assert [path for path, _, _ in wire_server.received] == ["/otlp/v1/logs"]
    assert acks == [] and stop.waits == []


@pytest.mark.parametrize("compression", ["gzip", "none"])
def test_connection_posts_an_empty_metrics_request_and_hides_errors(
    wire_server: WireServer, compression: str, capsys: pytest.CaptureFixture[str]
) -> None:
    config = wire_server.config(
        otlp_headers="Authorization=Bearer auth-canary", otlp_compression=compression
    )
    wire_server.reply(204)
    wire_server.reply(403, b"synthetic-body-canary")
    assert probe_connection(config)["status"] == "ok"
    result = probe_connection(config)
    assert result["status"] == "error"
    for path, headers, raw in wire_server.received:
        assert path == "/otlp/v1/metrics"
        assert headers["content-type"] == "application/x-protobuf"
        assert headers["authorization"] == "Bearer auth-canary"
        if compression == "gzip":
            assert headers["content-encoding"] == "gzip" and gzip.decompress(raw) == b""
        else:
            assert "content-encoding" not in headers and raw == b""
    assert len(wire_server.received) == 2
    public = repr(result) + repr(capsys.readouterr())
    assert "auth-canary" not in public and "synthetic-body-canary" not in public
    assert wire_server.endpoint not in public


def test_transport_respects_dispatcharr_outbound_capability(
    wire_server: WireServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_import = builtins.__import__
    requested: list[str] = []

    def deny(capability: str) -> None:
        requested.append(capability)
        raise PermissionError("synthetic-capability-canary")

    def runtime_import(name, *args, **kwargs):
        if name == "apps.plugins.context":
            return SimpleNamespace(require_plugin_capability=deny)
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", runtime_import)
    result = probe_connection(wire_server.config())
    assert result["status"] == "error" and not wire_server.received
    assert requested == ["outbound_network"]
    assert "synthetic-capability-canary" not in repr(result)


def test_ca_loading_error_uses_a_fixed_public_message(
    wire_server: WireServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    loaded: list[str] = []

    def missing_ca(*, cafile: str) -> None:
        loaded.append(cafile)
        raise FileNotFoundError("synthetic-ca-error-canary")

    monkeypatch.setattr(otlp.ssl, "create_default_context", missing_ca)
    config = parse_settings(
        {
            "data_dir": "/synthetic",
            "settings": {
                "otlp_endpoint": wire_server.endpoint,
                "otlp_ca_bundle": "synthetic-ca-path-canary.pem",
            },
        }
    )
    result = probe_connection(config)
    assert result["status"] == "error" and not wire_server.received
    assert loaded == ["/synthetic/synthetic-ca-path-canary.pem"]
    assert "synthetic-ca-" not in repr(result)


class _StubOkResponse:
    status = 200
    length = 0
    headers: ClassVar[dict[str, str]] = {}

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        pass


@pytest.mark.parametrize("use_parse_settings", [True, False])
def test_non_loopback_http_with_headers_is_blocked_in_exporter_and_test_connection(
    monkeypatch: pytest.MonkeyPatch, use_parse_settings: bool
) -> None:
    attempted: list[str] = []

    def fake_open(opener: object, req: otlp.request.Request, *, timeout: float) -> _StubOkResponse:
        attempted.append(req.full_url)
        return _StubOkResponse()

    monkeypatch.setattr(otlp.request.OpenerDirector, "open", fake_open)

    def make_config(
        *,
        otlp_endpoint: str = "",
        otlp_headers: str = "",
        otlp_logs_endpoint: str = "",
        otlp_logs_headers: str = "",
    ) -> RuntimeConfig:
        if use_parse_settings:
            return parse_settings(
                {
                    "settings": {
                        "otlp_endpoint": otlp_endpoint,
                        "otlp_headers": otlp_headers,
                        "otlp_logs_endpoint": otlp_logs_endpoint,
                        "otlp_logs_headers": otlp_logs_headers,
                        "otlp_compression": "none",
                    }
                }
            )
        return RuntimeConfig(
            otlp_endpoint=otlp_endpoint,
            otlp_headers=(("authorization", otlp_headers.split("=", 1)[1]),)
            if otlp_headers
            else (),
            otlp_logs_endpoint=otlp_logs_endpoint,
            otlp_logs_headers=(("authorization", otlp_logs_headers.split("=", 1)[1]),)
            if otlp_logs_headers
            else (),
            otlp_compression="none",
        )

    base_config = make_config(
        otlp_endpoint="http://collector.example:4318",
        otlp_headers="Authorization=Bearer base-secret-canary",
    )
    probe = probe_connection(base_config)
    assert probe["status"] == "error"
    assert "OTLP/HTTP base endpoint" in probe["message"]
    assert "OTLP headers" in probe["message"]
    assert "HTTPS" in probe["message"]
    assert "base-secret-canary" not in probe["message"]
    assert "collector.example" not in probe["message"]

    base_exporter = OtlpHttpExporter(base_config, _RESOURCE)
    assert not base_exporter.export_metrics([_GAUGE], StopProbe())
    assert not base_exporter.export_logs([_LOG], StopProbe())
    assert not base_exporter.export_traces([_SPAN], StopProbe())

    logs_override_config = make_config(
        otlp_endpoint="https://collector.example:4318",
        otlp_logs_endpoint="http://logs.example:4318/v1/logs",
        otlp_logs_headers="Authorization=Bearer logs-secret-canary",
    )
    logs_exporter = OtlpHttpExporter(logs_override_config, _RESOURCE)
    assert not logs_exporter.export_logs([_LOG], StopProbe())

    same_origin_config = make_config(
        otlp_endpoint="http://collector.example:4318",
        otlp_headers="Authorization=Bearer inherited-secret-canary",
        otlp_logs_endpoint="http://collector.example:4318/custom/logs",
    )
    same_origin_exporter = OtlpHttpExporter(same_origin_config, _RESOURCE)
    assert not same_origin_exporter.export_logs([_LOG], StopProbe())
    assert not attempted


def test_non_loopback_http_accepted_cases_send_expected_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[tuple[str, dict[str, str]]] = []

    def fake_open(opener: object, req: otlp.request.Request, *, timeout: float) -> _StubOkResponse:
        sent.append((req.full_url, {k.lower(): v for k, v in req.header_items()}))
        return _StubOkResponse()

    monkeypatch.setattr(otlp.request.OpenerDirector, "open", fake_open)

    # Remote https:// with base headers + different-origin http:// logs override without headers.
    mixed = parse_settings(
        {
            "settings": {
                "otlp_endpoint": "https://collector.example:4318",
                "otlp_headers": "Authorization=Bearer base-canary",
                "otlp_logs_endpoint": "http://logs.example:4318/v1/logs",
                "otlp_compression": "none",
            }
        }
    )
    assert mixed.validation_error is None
    assert probe_connection(mixed)["status"] == "ok"
    exporter = OtlpHttpExporter(mixed, _RESOURCE)
    assert exporter.export_metrics([_GAUGE], StopProbe())
    assert exporter.export_logs([_LOG], StopProbe())
    assert sent[0][0] == "https://collector.example:4318/v1/metrics"
    assert sent[0][1]["authorization"] == "Bearer base-canary"
    assert sent[1][0] == "https://collector.example:4318/v1/metrics"
    assert sent[1][1]["authorization"] == "Bearer base-canary"
    assert sent[2][0] == "http://logs.example:4318/v1/logs"
    assert "authorization" not in sent[2][1]

    # Remote http:// without headers.
    sent.clear()
    plain = parse_settings(
        {
            "settings": {
                "otlp_endpoint": "http://collector.example:4318",
                "otlp_compression": "none",
            }
        }
    )
    assert plain.validation_error is None
    assert probe_connection(plain)["status"] == "ok"
    assert OtlpHttpExporter(plain, _RESOURCE).export_metrics([_GAUGE], StopProbe())
    assert [url for url, _ in sent] == ["http://collector.example:4318/v1/metrics"] * 2
    assert all("authorization" not in headers for _, headers in sent)

    # Loopback http:// (localhost, 127.0.0.1, [::1]) with headers.
    for host in ("localhost", "127.0.0.1", "[::1]"):
        sent.clear()
        loopback = parse_settings(
            {
                "settings": {
                    "otlp_endpoint": f"http://{host}:4318",
                    "otlp_headers": "Authorization=Bearer loopback-canary",
                    "otlp_compression": "none",
                }
            }
        )
        assert loopback.validation_error is None
        assert probe_connection(loopback)["status"] == "ok"
        assert OtlpHttpExporter(loopback, _RESOURCE).export_metrics([_GAUGE], StopProbe())
        assert [url for url, _ in sent] == [f"http://{host}:4318/v1/metrics"] * 2
        assert all(headers["authorization"] == "Bearer loopback-canary" for _, headers in sent)
