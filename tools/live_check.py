"""Validate synthetic Dispatcharr telemetry with the pinned Weaver OTLP receiver."""

from __future__ import annotations

import json
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from collections import Counter
from contextlib import ExitStack
from http.client import HTTPConnection, HTTPException
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from typing import cast
from unittest.mock import patch

from dispatcharr2otel import _dispatcharr
from dispatcharr2otel.config import RuntimeConfig
from dispatcharr2otel.identity import ClientIdentityResolver
from dispatcharr2otel.otlp import (
    DURATION_BOUNDS,
    ExportDropStats,
    ExporterStats,
    ExportItemStats,
    ExportOperationStats,
    SpanData,
    encode_logs_request,
    encode_metrics_request,
    encode_traces_request,
)
from dispatcharr2otel.signals import logs, metrics, traces
from dispatcharr2otel.signals._inproc import drain_inprocess_spans, set_inprocess_enabled
from tools import live_check_fixtures as fixture

ROOT = Path(__file__).resolve().parents[1]
LOOPBACK = "127.0.0.1"
INSTANCE = "example-instance"
FILE_BODY = "Synthetic playback log"
SPAN_KINDS = {
    "channel.session": "server",
    "client.session": "internal",
    "stream.failover": "internal",
    "m3u.refresh": "internal",
    "m3u.error": "internal",
    "m3u.download": "internal",
    "epg.refresh": "internal",
    "epg.error": "internal",
    "epg.download": "internal",
    "vod.start": "internal",
    "vod.stop": "internal",
    "recording.start": "internal",
    "recording.end": "internal",
    "django.request": "server",
    "celery.publish": "producer",
    "celery.process": "consumer",
}
SPAN_EVENTS = (
    "stream.switch",
    "channel.failover",
    "channel.buffering",
    "channel.reconnect",
    "channel.error",
)


class CheckError(RuntimeError):
    """A failed synthetic wire check."""


def _worker_spans(redis: fixture.Redis) -> tuple[SpanData, ...]:
    signals = {
        name: fixture.Signal()
        for name in (
            "request_started",
            "request_finished",
            "got_request_exception",
            "before_task_publish",
            "task_prerun",
            "task_postrun",
            "task_failure",
        )
    }
    with patch.object(_dispatcharr, "get_redis_client", return_value=redis):
        hooks = traces.InProcessTracingHooks(redis_provider=_dispatcharr.get_redis_client)
        if not set_inprocess_enabled(_dispatcharr.get_redis_client(), True):
            raise CheckError("Could not enable the synthetic worker bridge")
        try:
            if not hooks.start(signals=signals):
                raise CheckError("Could not register synthetic worker signals")
            signals["request_started"].send(
                environ={"REQUEST_METHOD": "GET", "PATH_INFO": "/api/channels/"}
            )
            headers: dict[str, str] = {}
            task_name = "apps.channels.tasks.example"
            signals["before_task_publish"].send(
                sender=task_name, headers=headers, routing_key="celery"
            )
            signals["request_finished"].send()
            task = SimpleNamespace(
                name=task_name,
                request=SimpleNamespace(headers=headers, delivery_info={"routing_key": "celery"}),
            )
            signals["task_prerun"].send(task_id="example-task", task=task)
            signals["task_failure"].send(
                task_id="example-task", exception=ValueError("Example task failure")
            )
            signals["task_postrun"].send(task_id="example-task", state="FAILURE")
            return drain_inprocess_spans(_dispatcharr.get_redis_client()).spans
        finally:
            hooks.stop()


def _payloads(directory: Path) -> tuple[dict[str, bytes], dict[str, Counter[str]]]:
    config = RuntimeConfig(
        include_channel_info=True,
        include_user_stats=True,
        enable_inprocess_traces=True,
        include_integration_packet_slapper=True,
        include_integration_stream_usage=True,
        deployment_environment="test",
    )
    resource = config.resource_attributes(dispatcharr_version="0.34.1", instance_id=INSTANCE)
    redis = fixture.Redis()
    path = directory / "dispatcharr.log"
    path.write_text(f"2026-01-01 00:00:00,000 INFO example.logger {FILE_BODY}\n", encoding="utf-8")
    with (
        patch.object(_dispatcharr, "load_models", return_value=fixture.models()),
        patch.object(_dispatcharr, "count_related", fixture.count_related),
        patch.object(_dispatcharr, "dispatcharr_version", return_value="0.34.1"),
        patch.object(_dispatcharr, "close_old_connections"),
        patch.object(_dispatcharr, "get_redis_client", return_value=redis),
        patch.object(
            _dispatcharr,
            "load_channel_metadata",
            return_value=_dispatcharr.ProxyMetadata(
                "live", cast("type[_dispatcharr.MetadataFields]", fixture.FIELDS)
            ),
        ),
        patch.object(_dispatcharr, "build_timeshift_stats_data", return_value=fixture.TIMESHIFT),
    ):
        series = metrics.collect_metrics(
            config,
            ClientIdentityResolver(),
            ExporterStats(
                fixture.NOW * 10**9,
                (ExportOperationStats("logs", "", (7,) + (0,) * len(DURATION_BOUNDS), 0.02),),
                (
                    ExportDropStats("traces", "timeout", 11),
                    ExportDropStats("traces", "redis_overflow", 1),
                ),
                tuple(ExportItemStats(signal, 5) for signal in ("metrics", "logs", "traces")),
            ),
            Event(),
            metrics.CollectorStats(fixture.NOW * 10**9, errors={("users", "ValueError"): 1}),
        )
        events = logs.SystemEventPoller().poll(
            None,
            start_from_end=False,
            include_source_urls=False,
            correlator=traces.TraceCorrelator(INSTANCE),
        )
    file_tailer = logs.LogFileTailer(path)
    file_batch = file_tailer.poll(
        logs.FileCursor(None, 0),
        start_from_end=False,
        include_source_urls=False,
    )
    file_batch = file_tailer.poll(
        file_batch.checkpoint,
        start_from_end=False,
        include_source_urls=False,
    )
    records = file_batch.records + events.records
    spans = events.spans + _worker_spans(redis)
    return {
        "metrics": encode_metrics_request(resource, series),
        "logs": encode_logs_request(resource, records),
        "traces": encode_traces_request(resource, spans),
    }, {
        "metric": Counter(item.name for item in series),
        "data_point": Counter({item.name: len(item.datapoints) for item in series}),
        "log": Counter(record.event_name for record in records),
        "span": Counter(span.name for span in spans),
    }


def _matchers(path: Path) -> None:
    # V2 finds metrics and named log events by name. Spans have no natural
    # match. Span events and nameless file logs use attribute groups, not signals.
    entries = []
    for name, kind in SPAN_KINDS.items():
        entries.append(f'''[[live-check.matchers]]
id = "span.{name}"
sample_type = "span"
when = 'name == "dispatcharr.{name}" && kind == "{kind}"'
signal = "dispatcharr.{name}"
''')
    for name in SPAN_EVENTS:
        entries.append(f"""[[live-check.matchers]]
id = "annotation.{name}"
sample_type = "span_event"
when = 'name == "dispatcharr.{name}"'
attribute_groups = ["wire.dispatcharr.{name}"]
""")
    entries.append("""[[live-check.matchers]]
id = "dispatcharr.resource"
sample_type = "resource"
strict_attribute_groups = ["wire.dispatcharr.resource"]

[[live-check.matchers]]
id = "container.log"
sample_type = "log"
when = 'event_name == ""'
strict_attribute_groups = ["dispatcharr.log.container"]
""")
    path.write_text("\n".join(entries), encoding="utf-8")


def _ports() -> tuple[int, int]:
    with socket.socket() as data, socket.socket() as admin:
        for listener in (data, admin):
            listener.bind((LOOPBACK, 0))
        return data.getsockname()[1], admin.getsockname()[1]


def _http(port: int, path: str, body: bytes | None = None) -> bytes:
    connection = HTTPConnection(LOOPBACK, port, timeout=5)
    try:
        headers = {"Content-Type": "application/x-protobuf"} if path.startswith("/v1/") else {}
        connection.request("GET" if body is None else "POST", path, body=body, headers=headers)
        with connection.getresponse() as response:
            if not 200 <= response.status < 300:
                raise CheckError(f"Weaver {path}: HTTP {response.status}")
            limit = 16 * 1024 * 1024
            data = response.read(limit + 1)
            if len(data) > limit:
                raise CheckError(f"Weaver {path}: response exceeds {limit} bytes")
            return data
    finally:
        connection.close()


def _ready(process: subprocess.Popen, port: int) -> None:
    deadline = time.monotonic() + 25
    while process.poll() is None and time.monotonic() < deadline:
        try:
            _http(port, "/health")
        except (OSError, HTTPException):
            time.sleep(0.1)
        else:
            return
    raise CheckError("Weaver did not become healthy on loopback")


def _reap(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.terminate()
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=2)


def _advices(node):
    if isinstance(node, list):
        for item in node:
            yield from _advices(item)
    elif isinstance(node, dict):
        if "all_advice" in node:
            yield from node["all_advice"]
        for key, child in node.items():
            if key != "all_advice":
                yield from _advices(child)


def _validate(report, sent: dict[str, Counter[str]]) -> None:
    samples = report["samples"]
    stats = report["statistics"]
    count = stats["advice_level_counts"].get("violation", 0)
    violations = [finding for finding in _advices(samples) if finding["level"] == "violation"]
    if count or violations:
        details = "\n".join(
            f"{finding.get('signal_name') or finding.get('signal_type')}: "
            f"{finding['id']}: {finding['message']}"
            for finding in violations
        )
        raise CheckError(f"Weaver SemConv violations ({count} reported):\n{details}")
    counts = stats["total_entities_by_type"]
    if not samples or counts.get("resource") != 3 or counts.get("instrumentation_scope") != 3:
        raise CheckError("Weaver did not receive the three Resource and scope envelopes")
    by_name = {}
    for kind, field, definitions in (
        ("metric", "name", "metrics"),
        ("log", "event_name", "events"),
        ("span", "name", "spans"),
    ):
        items = [sample[kind] for sample in samples if kind in sample]
        received = Counter(item.get(field, "") for item in items)
        if not received or received != sent[kind] or counts.get(kind) != len(items):
            raise CheckError(
                f"Weaver {kind} receipt differs: sent {sent[kind]}, received {received}"
            )
        expected = {
            name
            for name in stats[f"seen_registry_{definitions}"]
            if name.startswith(("dispatcharr.", "io.m7kni.", "otel.sdk."))
        }
        if definitions == "spans" and expected != {f"dispatcharr.{name}" for name in SPAN_KINDS}:
            raise CheckError("Weaver span definitions and name/kind matchers differ")
        named = received.keys() - {""}
        if not expected or named != expected:
            raise CheckError(
                f"Weaver {kind} coverage: missing {sorted(expected - named)}, "
                f"unexpected {sorted(named - expected)}"
            )
        for item in items:
            name = item.get(field, "")
            match = item["live_check_result"]["match_info"]
            if name and (match.get("signal") != name or match["unmatched"]):
                raise CheckError(f"Weaver {kind} {name} did not match its definition")
            if (
                kind == "log"
                and not name
                and (
                    item["body"] != FILE_BODY
                    or not any(entry["matcher"] == "container.log" for entry in match["entries"])
                )
            ):
                raise CheckError("Weaver did not match the tailed container log")
        by_name[kind] = {item.get(field, ""): item for item in items}
    points = {name: len(item["data_points"]) for name, item in by_name["metric"].items()}
    if points != sent["data_point"] or counts.get("data_point") != sum(points.values()):
        raise CheckError("Weaver metric data point receipt differs from the encoded snapshot")
    _validate_examples(by_name["metric"], by_name["span"])
    logs_seen = [sample["log"] for sample in samples if "log" in sample]
    if sum(not item.get("event_name") for item in logs_seen) != 1:
        raise CheckError("Expected one tailed container log in addition to named SystemEvents")
    annotations = Counter(
        event["name"]
        for sample in samples
        if "span" in sample
        for event in sample["span"]["span_events"]
    )
    if annotations != Counter(f"dispatcharr.{name}" for name in SPAN_EVENTS):
        raise CheckError(f"Weaver playback span annotations differ: {annotations}")
    matchers = stats["matchers"]
    if len(matchers) != len(SPAN_KINDS) + len(SPAN_EVENTS) + 2:
        raise CheckError("Weaver report is missing matcher statistics")
    for matcher in matchers:
        if not matcher["matched"] or matcher["errors"]:
            raise CheckError(f"Weaver matcher did not apply cleanly: {matcher}")
    summary = ", ".join(
        f"{counts[kind]} {kind}" for kind in ("metric", "data_point", "log", "span")
    )
    print(f"Weaver received and checked {summary} samples; zero SemConv violations.")


def _attrs(item):
    return {attr["name"]: attr["value"] for attr in item["attributes"]}


def _validate_examples(metric, span) -> None:
    # A merged metric name alone would let a whole proxy mode or queue disappear.
    for name, key, expected in (
        (
            "stream.transfer",
            "dispatcharr.stream.type",
            {"live": 1000, "vod": 150, "timeshift": 500},
        ),
        ("celery.queue.depth", "messaging.destination.name", {"celery": 9, "plugins": 4, "dvr": 2}),
    ):
        points = metric[f"dispatcharr.{name}"]["data_points"]
        found = {_attrs(point).get(key): point["value"] for point in points}
        if found != expected or len(points) != len(expected):
            raise CheckError(f"Weaver dispatcharr.{name}: expected {expected}, got {found}")
    request = span["dispatcharr.django.request"]
    publish = span["dispatcharr.celery.publish"]
    process = span["dispatcharr.celery.process"]
    if not (
        request["span_id"] == publish["parent_span_id"]
        and publish["span_id"] == process["parent_span_id"]
        and request["trace_id"] == publish["trace_id"] == process["trace_id"]
    ):
        raise CheckError("Weaver Django and Celery spans did not preserve the propagated trace")
    for item, operation in ((publish, "send"), (process, "process")):
        attrs = _attrs(item)
        if (
            attrs.get("messaging.system.name") != "celery"
            or attrs.get("messaging.operation.type") != operation
        ):
            raise CheckError(
                f"Weaver {item['name']} did not preserve the Celery system and operation"
            )


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="dispatcharr-weaver-") as temp, ExitStack() as cleanup:
        directory = Path(temp)
        matchers = directory / "weaver.toml"
        _matchers(matchers)
        otlp, admin = _ports()
        transcript = directory / "weaver.log"
        try:
            # Match the canonical definitions. Add only matcher groups for wire
            # samples that have no equivalent SemConv signal definition.
            registry = shutil.copytree(ROOT / "registry", directory / "registry")
            shutil.copyfile(ROOT / "tools/live_check_groups.yaml", registry / "wire-groups.yaml")
            payloads, sent = _payloads(directory)
            with transcript.open("wb") as output:
                process = subprocess.Popen(
                    [
                        str(ROOT / ".tools/weaver"),
                        "registry",
                        "live-check",
                        "--v2",
                        "--registry",
                        "registry/",
                        "--config",
                        str(matchers),
                        "--otlp-grpc-address",
                        LOOPBACK,
                        "--otlp-grpc-port",
                        "0",
                        "--otlp-http-port",
                        str(otlp),
                        "--admin-port",
                        str(admin),
                        "--format",
                        "json",
                        "--output",
                        "http",
                    ],
                    cwd=directory,
                    stdin=subprocess.DEVNULL,
                    stdout=output,
                    stderr=output,
                )
            cleanup.callback(_reap, process)
            _ready(process, admin)
            for signal_name, body in payloads.items():
                if (
                    not body
                    or not sent[{"metrics": "metric", "logs": "log", "traces": "span"}[signal_name]]
                ):
                    raise CheckError(f"Missing synthetic {signal_name} payload")
                _http(otlp, f"/v1/{signal_name}", body)
            _http(admin, "/stop", b"")
            report = json.loads(_http(admin, "/report"))
            _http(admin, "/shutdown", b"")
            _validate(report, sent)
            if exit_code := process.wait(timeout=5):
                raise CheckError(f"Weaver exited {exit_code}")
        except (
            CheckError,
            HTTPException,
            OSError,
            ValueError,
            KeyError,
            TypeError,
            subprocess.TimeoutExpired,
        ) as error:
            print(f"Wire check failed: {error}", file=sys.stderr)
            if transcript.exists():
                with transcript.open("rb") as output:
                    print(output.read(16_384).decode(errors="replace"), file=sys.stderr)
            return 1
    return 0


def _terminated(_number, _frame):
    # Unwind the ExitStack on CI cancellation as well as ordinary failure.
    raise SystemExit(128 + signal.SIGTERM)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _terminated)
    raise SystemExit(main())
