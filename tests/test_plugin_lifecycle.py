"""Exercise the manifest v2 entrypoint with host edges and a loopback OTLP receiver."""

from __future__ import annotations

import json
import logging
import socket
from collections import deque
from collections.abc import Callable, Iterator
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from time import monotonic, sleep
from types import SimpleNamespace
from typing import Any

import pytest

from dispatcharr2otel import Plugin, __version__, _dispatcharr
from dispatcharr2otel import plugin as runtime
from dispatcharr2otel.otlp import DEFAULT_METRICS_PATH, StopEvent, signal_url
from dispatcharr2otel.signals import _inproc, logs
from tools.live_check_fixtures import Signal

_SOURCE = "https://source.example/path"
_HOST_ERROR = "synthetic-host-error-canary"
_STAMP = datetime(2026, 1, 1, tzinfo=UTC)
_CHANNEL = "7f28081a-87a8-4eae-8d42-1eebbffe4320"
_FILE_LINE = f"2026-01-01 00:00:00,000 INFO example file-record {_SOURCE}\n".encode()
_BRIDGE_ENVELOPE = json.dumps(
    {
        "trace_id_hex": "12" * 16,
        "span_id_hex": "23" * 8,
        "parent_span_id_hex": "",
        "name": "dispatcharr.django.request",
        "kind": 2,
        "start_ns": 1,
        "end_ns": 2,
        "status_code": 0,
        "attributes": {"http.request.method": "GET", "url.path": "/api/channels/"},
    }
)
_Target = Callable[[StopEvent], None]


@dataclass
class _Receiver:
    endpoint: str = ""
    received: list[tuple[str, bytes]] = field(default_factory=list)
    statuses: deque[int] = field(default_factory=deque)
    bodies: deque[bytes] = field(default_factory=deque)
    delay: tuple[float, float] | None = None

    @property
    def signals(self) -> list[str]:
        return [path.rsplit("/", 1)[-1] for path, _ in self.received]


@pytest.fixture
def receiver() -> Iterator[_Receiver]:
    wire = _Receiver()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def do_POST(self) -> None:
            wire.received.append((self.path, self.rfile.read(int(self.headers["Content-Length"]))))
            status = wire.statuses.popleft() if wire.statuses else 204
            headers, body = wire.delay or (0.0, 0.0)
            response = (
                wire.bodies.popleft() if wire.bodies else (b"\x0a\x00" if wire.delay else b"")
            )
            if headers:
                sleep(headers)
            with suppress(BrokenPipeError, ConnectionResetError):
                self.send_response(status)
                self.send_header("Content-Length", str(len(response)))
                self.end_headers()
                if body:
                    sleep(body)
                self.wfile.write(response)

    with ThreadingHTTPServer(("localhost", 0), Handler) as server:
        wire.endpoint = f"http://localhost:{server.server_port}"
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield wire
        finally:
            server.shutdown()
            thread.join(timeout=2)


@dataclass
class _Redis:
    flag: str | None = None
    operations: list[tuple[str, int | None]] = field(default_factory=list)
    envelopes: list[str] = field(default_factory=list)
    drained: int = 0
    now: float = 0
    status: tuple[float, str] | None = None

    def get(self, key: str) -> str | None:
        assert key == "dispatcharr2otel:exporter_status"
        if self.status and self.now < self.status[0]:
            return self.status[1]
        return None

    def set(self, key: str, value: str, *, ex: int) -> bool:
        if key == "dispatcharr2otel:exporter_status":
            self.status = (self.now + ex, value)
            return True
        assert key == "dispatcharr2otel:inproc_enabled"
        self.flag = value
        self.operations.append(("set", ex))
        return True

    def delete(self, key: str) -> int:
        assert key == "dispatcharr2otel:inproc_enabled"
        self.flag = None
        self.operations.append(("delete", None))
        return 1

    def eval(self, script: str, keys: int, key: str, expected: str) -> int:
        assert keys == 1 and key == "dispatcharr2otel:exporter_status"
        if self.get(key) == expected:
            self.status = None
            return 1
        return 0

    def pipeline(self, *, transaction: bool) -> Any:
        assert transaction
        return self

    def __enter__(self) -> Any:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def llen(self, key: str) -> int:
        return 0

    def lrange(self, key: str, start: int, end: int) -> None:
        pass

    def ltrim(self, key: str, start: int, end: int) -> None:
        pass

    def execute(self) -> list[Any]:
        size = len(self.envelopes)
        batch, self.envelopes = self.envelopes[:2048], self.envelopes[2048:]
        self.drained += 1
        return [size, batch, True]


class _Query:
    def __init__(self, data: list[dict[str, Any]]) -> None:
        self.data = data
        self.reads: list[int] = []
        self.failure = False

    def filter(self, *, id__gt: int) -> Any:
        self.reads.append(id__gt)
        if self.failure:
            raise RuntimeError(_HOST_ERROR)
        return _Query([row for row in self.data if row["id"] > id__gt])

    def order_by(self, field: str) -> Any:
        assert field == "id"
        return self

    def values(self, *fields: str) -> list[dict[str, Any]]:
        return [{name: row[name] for name in fields} for row in self.data]


def _row(id_: int, kind: str = "m3u_refresh") -> dict[str, Any]:
    return {
        "id": id_,
        "event_type": kind,
        "timestamp": _STAMP,
        "channel_id": _CHANNEL,
        "channel_name": "Example channel",
        "details": {"account_name": f"example-{id_} {_SOURCE}"},
    }


@dataclass
class _Runtime:
    directory: Path
    file: Path
    receiver: _Receiver
    query: _Query
    redis: _Redis = field(default_factory=_Redis)
    cleaned: list[str] = field(default_factory=list)
    settings_reads: list[str] = field(default_factory=list)
    targets: list[_Target] = field(default_factory=list)
    settings: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.settings.update(
            otlp_endpoint=self.receiver.endpoint,
            otlp_compression="none",
            enable_metrics=False,
            start_from_end=False,
        )

    def context(self, **overrides: Any) -> dict[str, Any]:
        return {
            "data_dir": self.directory,
            "get_settings": self.read_settings,
            "start_service": self.start_service,
            **overrides,
        }

    def read_settings(self) -> dict[str, Any]:
        self.settings_reads.append("settings")
        return self.settings

    def start_service(self, target: _Target, *, name: str) -> None:
        assert name == "otlp"
        self.targets.append(target)

    def cursors(self) -> tuple[int | None, int, int | None]:
        state = json.loads((self.directory / "state.json").read_text(encoding="utf-8"))
        return state["log_inode"], state["log_offset"], state["last_system_event_id"]


@pytest.fixture
def host(tmp_path: Path, receiver: _Receiver, monkeypatch: pytest.MonkeyPatch) -> _Runtime:
    host = _Runtime(tmp_path, tmp_path / "dispatcharr.log", receiver, _Query([]))
    models = SimpleNamespace(SystemEvent=SimpleNamespace(objects=host.query))
    monkeypatch.setattr(_dispatcharr, "load_models", lambda: models)
    monkeypatch.setattr(_dispatcharr, "close_old_connections", lambda: host.cleaned.append("db"))
    monkeypatch.setattr(_dispatcharr, "get_redis_client", lambda: host.redis)
    monkeypatch.setattr(_dispatcharr, "dispatcharr_version", lambda: "0.34.1")
    tailer = logs.LogFileTailer(host.file)
    monkeypatch.setattr(logs, "LogFileTailer", lambda: tailer)
    return host


@dataclass
class _Clock:
    """Step only the poll schedule; HTTP timeouts always use the real clock."""

    after_ticks: deque[Callable[[], None]]
    now: float = 0
    stopped: bool = False

    def is_set(self) -> bool:
        return self.stopped

    def wait(self, timeout: float, /) -> bool:
        self.now += timeout
        self.after_ticks.popleft()()
        self.stopped = not self.after_ticks
        return self.stopped


def _drive(
    target: _Target, monkeypatch: pytest.MonkeyPatch, *after_ticks: Callable[[], None]
) -> None:
    clock = _Clock(deque(after_ticks))
    monkeypatch.setattr(runtime, "monotonic", lambda: clock.now)
    target(clock)
    assert not clock.after_ticks


def test_plugin_metadata_matches_package_version() -> None:
    plugin = Plugin()
    assert plugin.version == __version__
    assert plugin.name == "Dispatcharr2OTel"
    assert isinstance(plugin.fields, list) and plugin.fields
    assert [action["id"] for action in plugin.actions] == ["test_connection", "exporter_status"]


def test_reacquire_ignores_a_stale_host_target_and_reserves_one_service(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    instance = Plugin()
    context = host.context()
    host.settings.update(enable_inprocess_traces=True, enable_logs=False, enable_traces=True)
    instance.on_leader_acquired(context)
    instance.on_leader_acquired(context)
    (stale,) = host.targets
    instance.on_leader_lost(context)
    instance.on_leader_acquired(context)
    _, current = host.targets

    # A delayed target from the prior lease has no right to read settings or touch state.
    stale(_Clock(deque([lambda: None])))
    assert host.settings_reads == [] and not (host.directory / "state.json").exists()
    instance.on_leader_acquired(context)
    assert host.targets == [stale, current]
    _drive(current, monkeypatch, lambda: None)
    assert host.redis.flag == "1" and host.redis.operations == [("set", 60)]
    Plugin().stop(context)  # A follower cannot delete the elected leader's key.
    assert host.redis.flag == "1"
    instance.on_leader_lost(context)
    instance.stop(context)
    assert host.redis.operations == [("set", 60), ("delete", None)]


def test_failed_service_start_releases_generation_without_exposing_host_error(
    host: _Runtime,
) -> None:
    instance = Plugin()

    def fail(*args: object, **kwargs: object) -> None:
        raise RuntimeError(_HOST_ERROR)

    with pytest.raises(RuntimeError, match=r"^Could not start the telemetry service\.$"):
        instance.on_leader_acquired(host.context(start_service=fail))
    instance.on_leader_acquired(host.context())
    assert len(host.targets) == 1
    instance.stop(host.context())


def test_run_checks_connection_on_the_wire_and_has_no_profile_action(
    host: _Runtime,
) -> None:
    plugin = Plugin()
    assert plugin.run("test_connection", {}, {"settings": {}})["status"] == "error"
    assert plugin.run("test_connection", {}, host.context())["status"] == "ok"
    assert host.receiver.received == [("/v1/metrics", b"")]
    assert plugin.run("capture_profile", {}, {"settings": {"enable_on_demand_profiles": True}}) == {
        "status": "error",
        "message": "Unknown plugin action.",
    }
    assert plugin.run("does_not_exist", {}, {"settings": {}})["status"] == "error"


@pytest.mark.parametrize(
    ("failure", "cause"),
    [("refused", "connection refused"), ("dns", "DNS lookup failed"), ("404", "HTTP 404")],
)
def test_otlp_diagnostics_connection_failure(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch, failure: str, cause: str
) -> None:
    host.settings["otlp_headers"] = "Authorization=Bearer synthetic-header-canary"
    with socket.socket() as not_listening:
        if failure == "refused":
            not_listening.bind(("localhost", 0))
            address, port = not_listening.getsockname()
            host.settings["otlp_endpoint"] = f"http://{address}:{port}/synthetic-path"
        elif failure == "dns":

            def fail_lookup(*args: object, **kwargs: object) -> Any:
                raise socket.gaierror(socket.EAI_NONAME, _HOST_ERROR)

            monkeypatch.setattr(socket, "getaddrinfo", fail_lookup)
            host.settings["otlp_endpoint"] = "http://synthetic.invalid/synthetic-path"
        else:
            host.settings["otlp_endpoint"] += "/synthetic-path"
            host.receiver.statuses.append(404)
        result = Plugin().run("test_connection", {}, host.context())

    assert result["status"] == "error"
    assert cause in result["message"]
    assert all(
        marker not in result["message"]
        for marker in ("http://", "synthetic-path", "synthetic-header-canary", _HOST_ERROR)
    )


@pytest.mark.parametrize("suffix", ["/v1/metrics", "/v1/logs/", "/v1/traces"])
def test_otlp_diagnostics_signal_suffix(host: _Runtime, suffix: str) -> None:
    host.settings["otlp_endpoint"] += "/synthetic-prefix" + suffix
    result = Plugin().run("test_connection", {}, host.context())
    assert result["status"] == "error"
    assert suffix.rstrip("/") in result["message"] and "base URL" in result["message"]
    assert "synthetic-prefix" not in result["message"]
    assert not host.receiver.received


def test_otlp_diagnostics_warning_not_repeated_on_every_tick(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    host.settings["otlp_headers"] = "synthetic-header-canary"
    host.file.write_bytes(_FILE_LINE)
    instance = Plugin()
    context = host.context()
    instance.on_leader_acquired(context)
    (target,) = host.targets
    try:
        _drive(target, monkeypatch, lambda: None, lambda: None, lambda: None)
    finally:
        instance.stop(context)

    warnings = [
        record.getMessage() for record in caplog.records if record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert "OTLP headers" in warnings[0] and "paused" in warnings[0]
    assert "otlp_headers" not in warnings[0]
    assert "synthetic-header-canary" not in caplog.text
    assert not host.receiver.received


def test_otlp_diagnostics_probe_success_does_not_resume_auth_pause(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    host.file.write_bytes(_FILE_LINE)
    host.receiver.statuses.append(401)
    instance = Plugin()
    context = host.context()
    instance.on_leader_acquired(context)
    (target,) = host.targets
    results: list[dict[str, Any]] = []

    def probe() -> None:
        assert host.receiver.signals == ["logs"]
        results.append(instance.run("test_connection", {}, context))

    try:
        _drive(target, monkeypatch, probe, lambda: None)
    finally:
        instance.stop(context)

    assert host.receiver.signals == ["logs", "metrics"]
    (result,) = results
    assert result["status"] == "ok"
    assert "settings change" in result["message"] and "plugin reload" in result["message"]


def test_exporter_status_reports_delivery_and_auth_pause_to_a_different_worker(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    host.file.write_bytes(_FILE_LINE)
    host.settings["otlp_headers"] = "Authorization=Bearer synthetic-header-canary"
    host.receiver.statuses.extend([204, 401])
    follower = Plugin()
    leader = Plugin()
    context = host.context()
    leader.on_leader_acquired(context)
    (target,) = host.targets

    def delivered() -> None:
        result = follower.run("exporter_status", {}, {})
        assert result["status"] == "ok" and result["auth_paused"] is False
        assert result["signals"]["logs"]["last_success"] > 0
        assert result["signals"]["logs"]["last_failure"] is None
        with host.file.open("ab") as stream:
            stream.write(_FILE_LINE)

    def rejected() -> None:
        result = follower.run("exporter_status", {}, {})
        assert result["status"] == "ok" and result["auth_paused"] is True
        assert result["signals"].keys() == {"metrics", "logs", "traces"}
        log_status = result["signals"]["logs"]
        assert 0 < log_status["last_success"] <= log_status["last_failure"]
        assert "HTTP 401" in log_status["failure_cause"]
        assert "One or more OTLP signals are paused" in result["message"]
        assert "HTTP 401" in result["message"]
        assert "synthetic-header-canary" not in repr((host.redis.status, result))
        assert host.receiver.endpoint not in repr((host.redis.status, result))
        assert host.receiver.signals == ["logs", "logs"]  # The status action does not probe.

    try:
        _drive(target, monkeypatch, delivered, rejected)
        leader.on_leader_lost(context)
        result = follower.run("exporter_status", {}, {})
        assert result["status"] == "error" and "unavailable" in result["message"]
    finally:
        leader.stop(context)
        follower.stop({})


def test_exporter_status_is_unavailable_without_a_fresh_snapshot(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    leader, follower = Plugin(), Plugin()
    context = host.context()
    assert "unavailable" in follower.run("exporter_status", {}, {})["message"]
    leader.on_leader_acquired(context)
    (target,) = host.targets
    try:
        _drive(target, monkeypatch, lambda: None)
        assert follower.run("exporter_status", {}, {})["status"] == "ok"
        key = "dispatcharr2otel:exporter_status"
        snapshot = json.loads(host.redis.get(key) or "{}")
        host.redis.now += 60  # Simulate a lost worker without a teardown callback.
        result = follower.run("exporter_status", {}, {})
        assert result["status"] == "error" and "unavailable" in result["message"]

        snapshot["signals"]["logs"].update(last_failure=1, failure_code=_HOST_ERROR)
        host.redis.set(key, json.dumps(snapshot), ex=1)
        result = follower.run("exporter_status", {}, {})
        assert result["status"] == "error" and _HOST_ERROR not in repr(result)
    finally:
        leader.stop(context)
        follower.stop({})


def test_file_and_event_acks_keep_independent_durable_progress_and_only_retry_remainders(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    host.file.write_bytes(_FILE_LINE * 501)
    inode = host.file.stat().st_ino
    host.query.data.extend(_row(i) for i in range(1, 502))
    host.receiver.statuses.extend([204, 500, 204, 500, 204, 204, 204, 500, 204, 204])
    host.settings["include_source_urls"] = True
    instance = Plugin()
    instance.on_leader_acquired(host.context())
    (target,) = host.targets

    # Let the event POST succeed, but fail its durable write until the final tick.
    real_replace = runtime.StateStore.save
    deny_final = True

    def save(store: runtime.StateStore, state: runtime.StateData) -> bool:
        if deny_final and state.last_system_event_id == 501:
            return False
        return real_replace(store, state)

    monkeypatch.setattr(runtime.StateStore, "save", save)

    def after_first() -> None:
        assert host.cursors() == (inode, 500 * len(_FILE_LINE), None)
        assert host.receiver.signals == ["logs", "logs", "traces", "traces"]
        assert all(_SOURCE.encode() in body for _, body in host.receiver.received)
        host.settings["include_source_urls"] = False

    def after_second() -> None:
        assert host.cursors() == (inode, 501 * len(_FILE_LINE), 500)
        assert host.receiver.signals[4:] == ["logs", "traces", "logs", "logs"]
        file_retry, trace_retry, event_first, event_last = (
            b for _, b in host.receiver.received[4:]
        )
        assert file_retry.count(b"file-record") == 1
        assert trace_retry.count(b"dispatcharr.m3u.refresh") == 245
        assert event_first.count(b"dispatcharr.m3u.refresh") >= 500
        assert b"[REDACTED_URL]" in event_last
        assert all(
            _SOURCE.encode() not in b for b in (file_retry, trace_retry, event_first, event_last)
        )
        host.settings["include_source_urls"] = (
            True  # Previously redacted pending data stays redacted.
        )

    def after_third() -> None:
        nonlocal deny_final
        assert host.cursors() == (inode, 501 * len(_FILE_LINE), 500)
        assert host.receiver.signals[8:] == ["logs"]
        assert host.receiver.received[8] == host.receiver.received[7]
        assert host.query.reads == [0, 500]
        with host.file.open("ab") as f:
            f.write(_FILE_LINE)
        deny_final = False

    def after_fourth() -> None:
        assert host.receiver.signals[9:] == ["logs"]
        assert b"file-record" in host.receiver.received[9][1]
        assert host.cursors() == (inode, 502 * len(_FILE_LINE), 501)
        assert host.query.reads == [0, 500]

    _drive(target, monkeypatch, after_first, after_second, after_third, after_fourth)
    instance.on_leader_lost(host.context())
    instance.stop(host.context())


def test_bridge_retains_destructive_drain_on_failure_and_refreshes_only_on_cadence(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    host.settings.update(enable_inprocess_traces=True, enable_logs=False, enable_traces=True)
    host.redis.envelopes = [_BRIDGE_ENVELOPE, *(["null"] * 4095)]
    host.receiver.statuses.extend([500, 204])
    instance = Plugin()
    instance.on_leader_acquired(host.context())
    (target,) = host.targets

    def failed() -> None:
        assert host.receiver.signals == ["traces"]
        assert b"dispatcharr.django.request" in host.receiver.received[0][1]
        assert host.redis.drained == 1 and host.redis.operations == [("set", 60)]

    def delivered() -> None:
        assert host.receiver.received == [host.receiver.received[0]] * 2
        assert host.redis.drained == 1 and host.redis.operations == [("set", 60)]
        host.settings["enable_metrics"] = True

    def drain_again() -> None:
        assert host.redis.drained == 2 and host.redis.operations == [("set", 60)]
        assert not host.redis.envelopes

    def refreshed() -> None:
        assert host.redis.operations == [("set", 60)] * 2
        assert host.receiver.signals == ["traces", "traces", "metrics"]
        assert b"redis_overflow" in host.receiver.received[2][1]
        assert host.cursors() == (None, 0, 0)  # A bridge ACK is not an event ACK.

    _drive(target, monkeypatch, failed, delivered, drain_again, refreshed)
    instance.stop(host.context())
    assert host.redis.flag is None and host.redis.operations[-1] == ("delete", None)


def test_disabling_traces_stops_inprocess_capture_and_export(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    host.settings.update(enable_inprocess_traces=True, enable_logs=False, enable_traces=False)
    host.redis.flag = "1"
    host.redis.envelopes = [_BRIDGE_ENVELOPE]
    instance = Plugin()
    instance.on_leader_acquired(host.context())
    (target,) = host.targets
    try:
        _drive(target, monkeypatch, lambda: None)
        assert host.receiver.signals == []
        assert host.redis.flag is None
        assert host.redis.drained == 0
        assert host.redis.operations == [("delete", None)]
    finally:
        instance.stop(host.context())


def test_disabling_traces_discards_pending_bridge_spans(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    host.settings.update(enable_inprocess_traces=True, enable_logs=False, enable_traces=True)
    host.redis.envelopes = [_BRIDGE_ENVELOPE]
    host.receiver.statuses.append(500)
    instance = Plugin()
    instance.on_leader_acquired(host.context())
    (target,) = host.targets
    observed: list[tuple[list[str], str | None, int]] = []

    def failed_export() -> None:
        observed.append((list(host.receiver.signals), host.redis.flag, host.redis.drained))
        host.settings["enable_traces"] = False
        host.redis.envelopes = [_BRIDGE_ENVELOPE]

    def traces_disabled() -> None:
        observed.append((list(host.receiver.signals), host.redis.flag, host.redis.drained))
        host.redis.envelopes.clear()
        host.settings["enable_traces"] = True

    def reenabled() -> None:
        observed.append((list(host.receiver.signals), host.redis.flag, host.redis.drained))

    try:
        _drive(target, monkeypatch, failed_export, traces_disabled, reenabled)
    finally:
        instance.stop(host.context())

    assert observed == [
        (["traces"], "1", 1),
        (["traces"], None, 1),
        (["traces"], "1", 2),
    ]


def test_traces_only_keeps_event_cursor_until_trace_ack(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    host.settings["enable_logs"] = False
    host.query.data.append(_row(1))
    host.receiver.statuses.extend([500, 204])
    instance = Plugin()
    instance.on_leader_acquired(host.context())
    (target,) = host.targets

    def failed() -> None:
        assert host.cursors() == (None, 0, None)
        assert host.receiver.signals == ["traces"]

    def delivered() -> None:
        assert host.cursors() == (None, 0, 1)
        assert host.receiver.signals == ["traces", "traces"]
        assert host.receiver.received[0] == host.receiver.received[1]
        assert host.query.reads == [0]

    _drive(target, monkeypatch, failed, delivered)
    instance.on_leader_lost(host.context())
    instance.stop(host.context())


@pytest.mark.parametrize("slow_ack", [False, True])
def test_host_stop_flushes_open_spans_with_no_retry_and_clears_leader_flag(
    host: _Runtime, slow_ack: bool
) -> None:
    host.settings.update(enable_logs=False, enable_inprocess_traces=True)
    host.query.data.extend([_row(1), _row(2, "channel_start")])
    instance = Plugin()
    instance.on_leader_acquired(host.context())
    (target,) = host.targets
    entered_wait = Event()

    class HostStop(Event):
        def wait(self, timeout: float | None = None) -> bool:
            entered_wait.set()
            return super().wait(timeout)

    stop = HostStop()
    # Mirror the pinned runner: a native thread and a cooperative host stop token.
    thread = Thread(target=target, args=(stop,), daemon=True)
    thread.start()
    try:
        assert entered_wait.wait(timeout=2)
        assert host.receiver.signals == ["traces"]
        assert host.cursors() == (None, 0, 2) and host.redis.flag == "1"
        if slow_ack:
            host.receiver.delay = (0.85, 1.15)
            host.receiver.statuses.append(200)
        else:
            host.receiver.statuses.append(503)
        started = monotonic()
        stop.set()
        thread.join(timeout=2.75)
        assert not thread.is_alive()
        instance.on_leader_lost(host.context())
        assert monotonic() - started < (1.85 if slow_ack else 3)
        assert host.redis.flag is None
        assert host.receiver.signals == ["traces", "traces"]
        assert b"leader_handoff" in host.receiver.received[1][1]
        assert host.cursors() == (None, 0, 2)
    finally:
        stop.set()
        thread.join(timeout=3)
        instance.stop(host.context())


def test_settings_and_redis_failure_cleanup_do_not_expose_errors_or_stop_siblings(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    host.file.write_bytes(_FILE_LINE)
    host.query.failure = True
    instance = Plugin()

    def get_settings() -> dict[str, Any]:
        settings = host.read_settings()
        if len(host.settings_reads) == 1:
            raise RuntimeError(_HOST_ERROR)
        return settings

    def broken_redis() -> None:
        raise RuntimeError(_HOST_ERROR)

    monkeypatch.setattr(_dispatcharr, "get_redis_client", broken_redis)
    instance.on_leader_acquired(host.context(get_settings=get_settings))
    (target,) = host.targets

    def failed_settings() -> None:
        assert host.receiver.signals == []
        assert host.query.reads == []
        assert host.cleaned == ["db", "db"]  # Failed settings and failed Redis provider.

    def healthy_file() -> None:
        assert host.receiver.signals == ["logs"]
        assert host.cursors()[1:] == (len(_FILE_LINE), None)
        assert host.query.reads == [0]
        assert host.cleaned == ["db"] * 5  # Settings, Redis and SystemEvent failure cleaned up.

    _drive(target, monkeypatch, failed_settings, healthy_file)
    instance.stop(host.context())
    assert "Telemetry tick failed" in caplog.text
    assert _HOST_ERROR not in caplog.text


def test_plugin_installs_and_removes_local_hooks_without_leadership(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    signal = Signal()
    receivers = signal.receivers
    names = {
        "request_started",
        "request_finished",
        "got_request_exception",
        "before_task_publish",
        "task_prerun",
        "task_postrun",
        "task_failure",
    }
    monkeypatch.setattr(_inproc, "_load_signals", lambda: dict.fromkeys(names, signal))
    instance = Plugin()
    assert receivers.keys() == {f"dispatcharr2otel.{name}" for name in names}
    duplicate = Plugin()
    duplicate.stop(host.context())
    assert receivers.keys() == {f"dispatcharr2otel.{name}" for name in names}
    instance.on_leader_lost(host.context())
    assert receivers.keys() == {f"dispatcharr2otel.{name}" for name in names}
    instance.stop(host.context())
    instance.stop(host.context())
    assert not receivers and host.targets == [] and host.redis.operations == []


def test_signal_url_normalises_slashes() -> None:
    assert signal_url("http://collector.example:4318/", DEFAULT_METRICS_PATH) == (
        "http://collector.example:4318/v1/metrics"
    )
    assert signal_url("http://collector.example:4318", "v1/metrics") == (
        "http://collector.example:4318/v1/metrics"
    )


def test_partial_rejection_acks_and_does_not_wedge_delivery(
    host: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    partial_rejection = bytes.fromhex("0a020801")
    first_line = b"2026-01-01 00:00:00,000 INFO example file-record-one\n"
    second_line = b"2026-01-01 00:00:01,000 INFO example file-record-two\n"
    host.file.write_bytes(first_line + second_line)
    inode = host.file.stat().st_ino
    host.query.data.append(_row(1))
    host.receiver.statuses.extend([200, 200, 200])
    host.receiver.bodies.extend([partial_rejection, partial_rejection, partial_rejection])
    instance = Plugin()
    instance.on_leader_acquired(host.context())
    (target,) = host.targets
    snapshots: list[tuple[list[str], tuple[int | None, int, int | None]]] = []

    def capture() -> None:
        snapshots.append((list(host.receiver.signals), host.cursors()))

    try:
        _drive(target, monkeypatch, capture, capture)
    finally:
        instance.on_leader_lost(host.context())
        instance.stop(host.context())

    first_signals, first_cursors = snapshots[0]
    second_signals, second_cursors = snapshots[1]
    assert first_signals == ["logs", "traces", "logs"]
    assert first_cursors[0] == inode and first_cursors[1] >= len(first_line)
    assert first_cursors[2] == 1
    assert second_cursors == (inode, len(first_line) + len(second_line), 1)
    assert second_signals.count("traces") == 1
    assert sum(b"file-record-one" in body for _, body in host.receiver.received) == 1
    assert (
        sum(
            b"dispatcharr.m3u.refresh" in body
            for path, body in host.receiver.received
            if path.endswith("/logs")
        )
        == 1
    )
