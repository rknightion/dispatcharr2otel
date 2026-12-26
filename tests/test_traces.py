from __future__ import annotations

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor, wait
from contextvars import Context
from threading import Event
from types import SimpleNamespace
from uuid import UUID

import pytest

from dispatcharr2otel import _dispatcharr
from dispatcharr2otel.otlp import encode_traces_request
from dispatcharr2otel.signals._inproc import (
    INPROC_ENABLED_KEY,
    INPROC_SPANS_KEY,
    drain_inprocess_spans,
    set_inprocess_enabled,
)
from dispatcharr2otel.signals.logs import SystemEventData
from dispatcharr2otel.signals.traces import (
    InProcessTracingHooks,
    TraceCorrelator,
    without_span_urls,
)
from tools import live_check_fixtures

_NS = 1_000_000_000
_INSTANCE = "example-instance"
_CHANNEL = str(UUID(int=1))
_CLIENT_ID = "dispatcharr.client.id"
_CLOSE_REASON = "dispatcharr.session.close_reason"
_DURATION = "dispatcharr.event.duration"
_TRACEPARENT = "00-" + "12" * 16 + "-" + "23" * 8 + "-01"
_SIGNALS = (
    "request_started",
    "request_finished",
    "got_request_exception",
    "before_task_publish",
    "task_prerun",
    "task_postrun",
    "task_failure",
)


def _event(event_id, event_type, *, channel=_CHANNEL, **attrs):
    return SystemEventData(
        event_id, event_type, (20 + event_id) * _NS, channel, tuple(attrs.items())
    )


def test_playback_replay_keeps_link_without_reopening_sessions_or_emitting_spans():
    tracer = TraceCorrelator(_INSTANCE)
    rows = (
        _event(1, "channel_start", **{"dispatcharr.stream.id": 41}),
        _event(2, "client_connect", **{_CLIENT_ID: "example-client"}),
        _event(
            3,
            "channel_failover",
            **{"dispatcharr.stream.id": 42, "dispatcharr.stream.previous.id": 41},
        ),
        _event(
            4,
            "client_disconnect",
            **{_CLIENT_ID: "example-client", "dispatcharr.client.bytes_sent": 123},
        ),
        _event(5, "channel_stop"),
    )
    start, connect, failover, disconnect, stop = [tracer.consume(row) for row in rows]
    (root,) = stop.spans
    (child,) = disconnect.spans
    (failure,) = failover.spans
    want = hashlib.sha256(f"{_INSTANCE}:{_CHANNEL}:1".encode()).digest()[:16]
    assert root.trace_id == child.trace_id == failure.trace_id == start.trace_id == want
    assert root.name == "dispatcharr.channel.session" and root.kind == 2
    assert child.name == "dispatcharr.client.session" and child.span_id == connect.span_id
    assert child.parent_span_id == failure.parent_span_id == start.span_id == root.span_id
    assert (root.start_time_unix_nano, root.end_time_unix_nano) == (21 * _NS, 25 * _NS)
    assert (child.start_time_unix_nano, child.end_time_unix_nano) == (22 * _NS, 24 * _NS)
    assert dict(root.attributes)[_CLOSE_REASON] == "channel_stop"
    assert dict(child.attributes)["dispatcharr.client.bytes_sent"] == 123
    assert failure.status_code == 2 and dict(failure.attributes)["error.type"] == "failover"
    assert [item.name for item in root.events] == ["dispatcharr.channel.failover"]
    assert root.events[0].attributes == rows[2].attributes
    assert tracer.last_trace_event_id == 5
    for row, result in zip(rows, (start, connect, failover, disconnect, stop), strict=True):
        replay = tracer.consume(row)
        assert (replay.trace_id, replay.span_id) == (result.trace_id, result.span_id)
        assert replay.spans == ()
    assert tracer.flush(now_ns=26 * _NS) == ()
    assert TraceCorrelator(_INSTANCE).consume(rows[0]).span_id == start.span_id


def test_midstream_refresh_and_dvr_are_deterministic():
    tracer = TraceCorrelator(_INSTANCE)
    middle = tracer.consume(_event(11, "channel_reconnect"))
    (close,) = tracer.consume(_event(12, "channel_stop")).spans
    assert (
        close.trace_id
        == middle.trace_id
        == hashlib.sha256(f"{_INSTANCE}:{_CHANNEL}:11".encode()).digest()[:16]
    )
    assert (
        close.span_id == middle.span_id and close.events[0].name == "dispatcharr.channel.reconnect"
    )
    (refresh,) = tracer.consume(_event(13, "m3u_refresh", channel="", **{_DURATION: 4.25})).spans
    assert refresh.name == "dispatcharr.m3u.refresh" and refresh.kind == 1
    assert refresh.end_time_unix_nano - refresh.start_time_unix_nano == 4_250_000_000
    recording = {"dispatcharr.recording.id": 5}
    (begin,) = tracer.consume(_event(14, "recording_start", **recording)).spans
    (end,) = tracer.consume(_event(15, "recording_end", **recording)).spans
    (vod,) = tracer.consume(_event(16, "vod_stop", channel="")).spans
    assert (begin.name, end.name, vod.name) == (
        "dispatcharr.recording.start",
        "dispatcharr.recording.end",
        "dispatcharr.vod.stop",
    )
    assert dict(begin.attributes) == dict(end.attributes) == recording
    assert begin.kind == end.kind == vod.kind == 1


def test_channel_error_failover_span_keeps_reconnect_attempts():
    tracer = TraceCorrelator(_INSTANCE)
    tracer.consume(_event(1, "channel_start", **{"dispatcharr.stream.id": 41}))
    result = tracer.consume(
        _event(
            2,
            "channel_error",
            **{
                "dispatcharr.stream.id": 41,
                "dispatcharr.stream.reconnect.attempt": 3,
                "error.type": "connection_failed",
            },
        )
    )
    (failover,) = result.spans
    assert failover.name == "dispatcharr.stream.failover"
    assert dict(failover.attributes)["dispatcharr.stream.reconnect.attempt"] == 3
    assert dict(failover.attributes)["error.type"] == "connection_failed"


def test_midstream_channel_stop_runtime_moves_start_back():
    tracer = TraceCorrelator(_INSTANCE)
    channel_a = str(UUID(int=101))
    channel_b = str(UUID(int=102))
    channel_c = str(UUID(int=103))

    # Mid-stream session: stop runtime moves the inferred start time back.
    tracer.consume(SystemEventData(1, "channel_reconnect", 100 * _NS, channel_a, ()))
    (span_a,) = tracer.consume(
        SystemEventData(2, "channel_stop", 110 * _NS, channel_a, ((_DURATION, 60.0),))
    ).spans
    assert (span_a.start_time_unix_nano, span_a.end_time_unix_nano) == (50 * _NS, 110 * _NS)

    # Mid-stream session with a shorter stop runtime never moves start forward past observed events.
    tracer.consume(SystemEventData(3, "channel_reconnect", 100 * _NS, channel_b, ()))
    (span_b,) = tracer.consume(
        SystemEventData(4, "channel_stop", 110 * _NS, channel_b, ((_DURATION, 5.0),))
    ).spans
    assert (span_b.start_time_unix_nano, span_b.end_time_unix_nano) == (100 * _NS, 110 * _NS)

    # Explicit channel_start stays authoritative even if channel_stop reports a longer runtime.
    tracer.consume(SystemEventData(5, "channel_start", 100 * _NS, channel_c, ()))
    (span_c,) = tracer.consume(
        SystemEventData(6, "channel_stop", 110 * _NS, channel_c, ((_DURATION, 60.0),))
    ).spans
    assert (span_c.start_time_unix_nano, span_c.end_time_unix_nano) == (100 * _NS, 110 * _NS)


def test_channel_client_and_event_caps_retain_useful_session_trees():
    tracer = TraceCorrelator(_INSTANCE)
    channels = [str(UUID(int=i)) for i in range(1, 258)]
    for i, channel in enumerate(channels[:-1], 1):
        assert tracer.consume(_event(i, "channel_start", channel=channel)).spans == ()
    touched = tracer.consume(_event(257, "stream_switch", channel=channels[0]))
    (evicted,) = tracer.consume(_event(258, "channel_start", channel=channels[-1])).spans
    assert evicted.trace_id == hashlib.sha256(f"{_INSTANCE}:{channels[1]}:2".encode()).digest()[:16]
    assert evicted.trace_id != touched.trace_id
    for i in range(259, 388):
        tracer.consume(
            _event(i, "channel_buffering", channel=channels[0], **{"dispatcharr.stream.id": i})
        )
    for i in range(388, 900):
        assert (
            tracer.consume(_event(i, "client_connect", **{_CLIENT_ID: f"example-client-{i}"})).spans
            == ()
        )
    tracer.consume(_event(900, "client_connect", **{_CLIENT_ID: "example-client-388"}))
    (oldest,) = tracer.consume(
        _event(901, "client_connect", **{_CLIENT_ID: "example-client-901"})
    ).spans
    assert dict(oldest.attributes)[_CLIENT_ID] == "example-client-389"
    handed_off = tracer.flush(now_ns=930 * _NS)
    roots = [span for span in handed_off if not span.parent_span_id]
    children = [span for span in handed_off if span.parent_span_id]
    assert len(roots) == 256 and len(children) == 512
    root = next(span for span in roots if span.trace_id == touched.trace_id)
    assert len(root.events) == 128
    assert root.events[0].name == "dispatcharr.stream.switch"
    assert dict(root.events[-1].attributes)["dispatcharr.stream.id"] == 385
    assert {span.parent_span_id for span in children} == {root.span_id}
    assert dict(root.attributes)[_CLOSE_REASON] == "leader_handoff"
    assert tracer.flush(now_ns=930 * _NS) == ()


class _Redis:
    def __init__(self):
        self.flag = None
        self.flag_reads = 0
        self.flag_ttl = None
        self.span_ttl = None
        self.spans = []
        self.metadata = set()
        self.transactions = []
        self.failed = False

    def __bool__(self):
        return True

    def get(self, name):
        assert name == INPROC_ENABLED_KEY
        self.flag_reads += 1
        if self.failed:
            raise RuntimeError("CANARY_REDIS_ERROR")
        return self.flag

    def set(self, name, value, *, ex):
        assert name == INPROC_ENABLED_KEY
        self.flag, self.flag_ttl = value, ex
        return True

    def delete(self, name):
        assert name == INPROC_ENABLED_KEY
        self.flag = None
        return 1

    def pipeline(self, *, transaction):
        assert transaction is True
        return _Pipeline(self)


class _Pipeline(live_check_fixtures.Pipeline):
    def __init__(self, redis):
        super().__init__({INPROC_SPANS_KEY: redis.spans})
        self.redis = redis

    def execute(self, *, raise_on_error=True):
        if self.redis.failed:
            raise RuntimeError("CANARY_REDIS_ERROR")
        self.redis.transactions.append(tuple(command for command, _ in self.commands))
        return super().execute(raise_on_error=raise_on_error)

    def run_command(self, command, key, *args):
        if command == "exists":
            return int(key in self.redis.metadata)
        assert key == INPROC_SPANS_KEY
        if command == "expire":
            (self.redis.span_ttl,) = args
        try:
            return super().run_command(command, key, *args)
        except ValueError:
            pytest.fail(f"Unexpected Redis command: {command}")


def test_reconciliation_waits_60_seconds_and_never_confuses_redis_failure_with_absence(monkeypatch):
    redis = _Redis()
    live = str(UUID(int=2))
    redis.metadata = {f"live:channel:{live}:metadata"}
    monkeypatch.setattr(
        _dispatcharr, "load_channel_metadata", lambda: SimpleNamespace(prefix="live")
    )
    tracer = TraceCorrelator(_INSTANCE, monotonic_now=0)
    absent = tracer.consume(_event(1, "channel_start"))
    kept = tracer.consume(_event(2, "channel_start", channel=live))
    assert tracer.reconcile(redis, monotonic_now=59, now_ns=60 * _NS) == ()
    assert redis.transactions == []
    redis.failed = True
    assert tracer.reconcile(redis, monotonic_now=60, now_ns=60 * _NS) == ()
    redis.failed = False
    assert tracer.reconcile(redis, monotonic_now=119, now_ns=120 * _NS) == ()
    (reconciled,) = tracer.reconcile(redis, monotonic_now=120, now_ns=120 * _NS)
    assert reconciled.trace_id == absent.trace_id
    assert dict(reconciled.attributes)[_CLOSE_REASON] == "reconciled_absent"
    (handed_off,) = tracer.flush(now_ns=121 * _NS)
    assert handed_off.trace_id == kept.trace_id
    assert dict(handed_off.attributes)[_CLOSE_REASON] == "leader_handoff"


def test_wire_signal_keeps_the_first_receiver_for_a_dispatch_uid():
    signal = live_check_fixtures.Signal()
    calls = []
    signal.connect(lambda **_: calls.append("first"), dispatch_uid="example", weak=False)
    signal.connect(lambda **_: calls.append("second"), dispatch_uid="example", weak=False)
    signal.send()
    assert calls == ["first"], "A duplicate dispatch UID replaced the first receiver"


@pytest.fixture
def worker():
    redis = _Redis()
    clock = SimpleNamespace(seconds=0.0, time_ns=1_000_000_000)
    hooks = InProcessTracingHooks(
        redis_provider=lambda: redis,
        monotonic_clock=lambda: clock.seconds,
        wall_clock=lambda: clock.time_ns,
    )
    signals = {name: live_check_fixtures.Signal() for name in _SIGNALS}
    try:
        assert all(not signal.receivers for signal in signals.values())
        assert hooks.start(signals=signals)
        yield hooks, signals, redis, clock
    finally:
        hooks.stop()


def _request(signals, path="/api/channels/", **extras):
    signals["request_started"].send(environ={"REQUEST_METHOD": "GET", "PATH_INFO": path, **extras})


def test_worker_flag_cache_and_stop_disconnect_only_the_owner(worker):
    hooks, signals, redis, clock = worker
    assert hooks.start(signals=signals)
    duplicate = InProcessTracingHooks(redis_provider=lambda: redis)
    assert not duplicate.start(signals=signals)
    duplicate.stop()
    _request(signals)
    signals["request_finished"].send()
    assert redis.flag_reads == 1 and redis.transactions == []
    assert set_inprocess_enabled(redis, True) and redis.flag_ttl == 60
    clock.seconds = 4.99
    _request(signals)
    signals["request_finished"].send()
    assert redis.flag_reads == 1 and redis.transactions == []
    clock.seconds = 5
    _request(signals)
    signals["request_finished"].send()
    assert redis.flag_reads == 2 and redis.transactions == [("rpush", "ltrim", "expire")]
    assert redis.span_ttl == 300
    (one,) = drain_inprocess_spans(redis).spans
    assert dict(one.attributes) == {"http.request.method": "GET", "url.path": "/api/channels/"}
    assert set_inprocess_enabled(redis, False)
    clock.seconds = 10
    _request(signals)
    signals["request_finished"].send()
    assert redis.flag_reads == 3 and redis.spans == []
    hooks.stop()
    assert all(not signal.receivers for signal in signals.values())
    _request(signals)
    assert redis.flag_reads == 3


@pytest.fixture
def blocked_flag_read(worker, monkeypatch):
    _, _, redis, _ = worker
    entered, release = Event(), Event()
    get = redis.get

    def blocked_get(key):
        value = get(key)
        if not entered.is_set():
            entered.set()
            if not release.wait(timeout=10):
                pytest.fail("test did not release the Redis flag read")
        return value

    monkeypatch.setattr(redis, "get", blocked_get)
    with ThreadPoolExecutor(max_workers=2) as threads:
        try:
            yield threads, entered, release
        finally:
            release.set()


@pytest.mark.parametrize("warm_cache", [False, True])
def test_worker_flag_refresh_does_not_block_peer_signals(worker, blocked_flag_read, warm_cache):
    _, signals, redis, clock = worker
    threads, entered, release = blocked_flag_read
    assert set_inprocess_enabled(redis, True)
    publish = signals["before_task_publish"].send
    if warm_cache:
        # Warm the cache with a real signal before blocking its next read.
        release.set()
        publish(headers={})
        entered.clear()
        release.clear()
        clock.seconds = 60

    owner_headers, peer_headers = {}, {}
    owner = threads.submit(publish, headers=owner_headers)
    assert entered.wait(timeout=2)
    peer = threads.submit(publish, headers=peer_headers)
    assert peer in wait([peer], timeout=2).done, "peer signal waited for the Redis flag refresh"
    peer.result()
    assert not owner.done() and redis.flag_reads == (2 if warm_cache else 1)
    assert peer_headers == {}, "an expired flag must not enable new traces"
    release.set()
    owner.result(timeout=2)
    assert "traceparent" in owner_headers


@pytest.mark.parametrize(
    "signal", ["request_finished", "got_request_exception", "task_postrun", "task_failure"]
)
def test_worker_flag_skips_lookup_without_capture(worker, signal):
    _, signals, redis, _ = worker
    signals[signal].send(task_id="example-task")
    assert redis.flag_reads == 0, f"{signal} read the Redis flag without a capture"


@pytest.mark.parametrize("restart_before_return", [False, True])
def test_worker_flag_discards_read_that_outlives_stop(
    worker, blocked_flag_read, restart_before_return
):
    hooks, signals, redis, _ = worker
    threads, entered, release = blocked_flag_read
    assert set_inprocess_enabled(redis, True)
    headers = {}
    owner = threads.submit(signals["before_task_publish"].send, headers=headers)
    assert entered.wait(timeout=2)
    threads.submit(hooks.stop).result(timeout=2)
    assert all(not signal.receivers for signal in signals.values())
    assert set_inprocess_enabled(redis, False)
    if restart_before_return:
        assert hooks.start(signals=signals)
    release.set()
    owner.result(timeout=2)
    if not restart_before_return:
        assert hooks.start(signals=signals)

    next_headers = {}
    signals["before_task_publish"].send(headers=next_headers)
    assert redis.flag_reads == 2, "late refresh repopulated the cache after stop"
    assert headers == next_headers == {} and redis.spans == []


@pytest.mark.parametrize("include_source_urls", [False, True])
def test_django_celery_and_bridge_keep_w3c_context_but_never_emit_private_payload(
    worker, include_source_urls, caplog
):
    _, signals, redis, clock = worker
    assert set_inprocess_enabled(redis, True)
    context = Context()
    headers = {"authorization": "CANARY_TASK_AUTH"}
    task_name = "apps.channels.tasks.example"
    context.run(
        _request,
        signals,
        "/api/channels/CANARY_DJANGO_PATH?token=CANARY_QUERY",
        HTTP_TRACEPARENT=_TRACEPARENT,
        HTTP_AUTHORIZATION="CANARY_WSGI_AUTH",
        **{"wsgi.input": "CANARY_BODY"},
    )
    # An independent ASGI context must not overwrite the WSGI request.
    other = Context()
    other.run(
        signals["request_started"].send,
        scope={
            "method": "POST",
            "path": "/live/CANARY_USER/CANARY_PASS/1",
            "headers": [(b"authorization", b"CANARY_ASGI_AUTH")],
        },
    )
    other.run(signals["request_finished"].send)
    context.run(
        signals["before_task_publish"].send,
        sender=task_name,
        headers=headers,
        routing_key="plugins",
        body={"secret": "CANARY_TASK_BODY"},
    )
    task = SimpleNamespace(
        name=task_name,
        request=SimpleNamespace(headers=headers, delivery_info={"routing_key": "plugins"}),
    )
    signals["task_prerun"].send(
        task=task, task_id="example-task", kwargs={"token": "CANARY_TASK_ARGS"}
    )
    signals["task_failure"].send(
        task_id="example-task", exception=ValueError("CANARY_CELERY_EXCEPTION")
    )
    clock.time_ns += 10
    signals["task_postrun"].send(
        task_id="example-task", state="FAILURE", retval="CANARY_RETURN_VALUE"
    )
    try:
        raise RuntimeError("CANARY_DJANGO_EXCEPTION")
    except RuntimeError:
        context.run(
            signals["got_request_exception"].send,
            request=SimpleNamespace(body=b"CANARY_REQUEST_BODY"),
        )
    context.run(signals["request_finished"].send)
    assert all("CANARY" not in value for value in redis.spans)
    assert all("CANARY" not in record.message for record in caplog.records)
    asgi, publish, process, wsgi = drain_inprocess_spans(redis).spans
    assert dict(asgi.attributes)["url.path"] == "/[REDACTED]"
    assert dict(wsgi.attributes)["url.path"] == "/api/channels/[REDACTED]"
    assert wsgi.trace_id.hex() == "12" * 16 and wsgi.parent_span_id.hex() == "23" * 8
    assert headers["traceparent"] == f"00-{'12' * 16}-{publish.span_id.hex()}-01"
    assert publish.parent_span_id == wsgi.span_id
    assert (
        publish.trace_id == process.trace_id == wsgi.trace_id
        and process.parent_span_id == publish.span_id
    )
    for span, operation in ((publish, "send"), (process, "process")):
        assert dict(span.attributes) == {
            "messaging.system.name": "celery",
            "messaging.operation.type": operation,
            "messaging.destination.name": "plugins",
            "dispatcharr.celery.task.name": task_name,
            **({"error.type": "ValueError"} if operation == "process" else {}),
        }
    assert dict(process.attributes)["error.type"] == "ValueError"
    assert dict(wsgi.attributes)["error.type"] == "RuntimeError"
    assert process.status_code == wsgi.status_code == 2

    # Inject malformed attrs directly into Redis; no upstream hook is trusted.
    redis.spans.extend(
        [
            json.dumps(
                {
                    "trace_id_hex": wsgi.trace_id.hex(),
                    "span_id_hex": wsgi.span_id.hex(),
                    "parent_span_id_hex": "",
                    "name": "dispatcharr.django.request",
                    "kind": 2,
                    "start_ns": 1,
                    "end_ns": 2,
                    "status_code": 2,
                    "status_message": "CANARY_BRIDGE_EXCEPTION",
                    "attributes": {
                        "http.request.method": {"authorization": ["CANARY_BRIDGE_NESTED"]},
                        "url.path": "/token/CANARY_BRIDGE_PATH",
                        "error.type": "CANARY_BRIDGE_ERROR",
                        "CANARY_ATTRIBUTE_KEY": {"secret": "CANARY_BRIDGE_VALUE"},
                    },
                }
            ),
            "{" + "[" * 10_000,
        ]
    )
    (injected,) = drain_inprocess_spans(redis).spans
    assert dict(injected.attributes) == {
        "http.request.method": "_OTHER",
        "url.path": "/[REDACTED]",
        "error.type": "_OTHER",
    }
    spans = (asgi, publish, process, wsgi, injected)
    payload = encode_traces_request((), spans if include_source_urls else without_span_urls(spans))
    assert b"CANARY" not in payload


def test_bridge_retains_newest_4096_and_drains_oldest_2048_atomically(worker, caplog):
    _, signals, redis, clock = worker
    assert set_inprocess_enabled(redis, True)
    _request(signals, "/api/")
    signals["request_finished"].send()
    first = redis.spans[0]
    redis.spans.extend([first] * 4095)
    _request(signals, "/api/channels/")
    signals["request_finished"].send()
    newest = redis.spans[-1]
    assert newest != first and len(redis.spans) == 4096
    drain = drain_inprocess_spans(redis)
    assert drain.overflow == 1 and len(drain.spans) == 2048 and len(redis.spans) == 2048
    assert all(dict(span.attributes)["url.path"] == "/api/" for span in drain.spans)
    assert redis.transactions[-1] == ("llen", "lrange", "ltrim")
    second = drain_inprocess_spans(redis)
    assert len(second.spans) == 2048 and second.overflow == 0 and redis.spans == []
    assert dict(second.spans[-1].attributes)["url.path"] == "/api/channels/"
    redis.failed = True
    clock.seconds = 5
    _request(signals)
    signals["request_finished"].send()
    assert not drain_inprocess_spans(redis).spans
    assert "CANARY_REDIS_ERROR" not in caplog.text
