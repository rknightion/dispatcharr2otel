"""Opt-in worker signal capture and the bounded, transactional Redis bridge."""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Callable, Mapping, MutableMapping
from contextvars import ContextVar
from dataclasses import dataclass
from secrets import token_bytes
from threading import Lock
from time import monotonic, time_ns
from typing import Any, ClassVar, Protocol, Self, cast

from .. import _dispatcharr
from .. import _semconv as sc
from ..otlp import Attributes, SpanData

INPROC_ENABLED_KEY = "dispatcharr2otel:inproc_enabled"
INPROC_SPANS_KEY = "dispatcharr2otel:inproc_spans"
_ENABLED_TTL = 60
_FLAG_CACHE_SECONDS = 5
_BRIDGE_TTL = 300
_BRIDGE_LIMIT = 4096
_DRAIN_LIMIT = 2048
_MAX_ENVELOPE = 4096
_REQUEST = sc.SPAN_DISPATCHARR_DJANGO_REQUEST
_PUBLISH = sc.SPAN_DISPATCHARR_CELERY_PUBLISH
_PROCESS = sc.SPAN_DISPATCHARR_CELERY_PROCESS
_KINDS = {_REQUEST: 2, _PUBLISH: 4, _PROCESS: 5}
_METHODS = frozenset(
    {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "CONNECT", "TRACE", "QUERY"}
)
_QUEUES = frozenset({"celery", "plugins", "dvr"})
_ERROR_TYPES = frozenset(
    {
        "ValueError",
        "TypeError",
        "RuntimeError",
        "TimeoutError",
        "ConnectionError",
        "PermissionError",
        "_OTHER",
    }
)
_TASK_NAME = re.compile(r"(?:apps|dispatcharr|celery)(?:\.[A-Za-z_][A-Za-z_0-9]*){1,8}")
_TRACEPARENT = re.compile(r"([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-[!-~]+)?")
_STATIC_PATHS = frozenset(
    {
        "/",
        "/api",
        "/api/",
        "/output",
        "/output/",
        "/hdhr",
        "/hdhr/",
        "/admin",
        "/admin/",
        "/swagger",
        "/swagger/",
        "/redoc",
        "/redoc/",
        "/player_api.php",
        "/panel_api.php",
        "/get.php",
        "/xmltv.php",
    }
)
_API_PREFIXES = frozenset({"accounts", "channels", "epg", "m3u", "plugins", "vod"})
_HIDDEN = "/[REDACTED]"


class _Pipeline(Protocol):
    def __enter__(self) -> Self: ...
    def __exit__(self, *exc: object) -> None: ...
    def execute(self) -> list[Any]: ...
    def rpush(self, name: str, value: str, /) -> object: ...
    def ltrim(self, name: str, start: int, end: int, /) -> object: ...
    def expire(self, name: str, seconds: int, /) -> object: ...
    def llen(self, name: str, /) -> object: ...
    def lrange(self, name: str, start: int, end: int, /) -> object: ...
    def exists(self, name: str, /) -> object: ...


def redis_pipeline(client: _dispatcharr.RedisClient | None) -> _Pipeline:
    """Use redis-py transactions, never fall back to non-atomic commands."""
    factory = getattr(client, "pipeline", None)
    if not callable(factory):
        raise TypeError("Atomic Redis pipeline unavailable")
    return cast("_Pipeline", factory(transaction=True))


def set_inprocess_enabled(redis_client: _dispatcharr.RedisClient | None, enabled: bool) -> bool:
    """Leader-only flag refresh/delete. Fail closed and let the old key expire."""
    if redis_client is None:
        return False
    try:
        if enabled:
            return redis_client.set(INPROC_ENABLED_KEY, "1", ex=_ENABLED_TTL) is True
        redis_client.delete(INPROC_ENABLED_KEY)
    except Exception:  # noqa: BLE001 - Runtime Redis errors must not break the host lifecycle.
        return False
    return True


def _path(value: object) -> str:
    # Path segments may *themselves* be arbitrary credentials, even with no
    # query string or known URL shape. Retain only literal public route parts.
    if not isinstance(value, str) or len(value) > 4096:
        return _HIDDEN
    value = value.partition("?")[0].partition("#")[0]
    if value in _STATIC_PATHS:
        return value
    prefix, separator, remainder = value.removeprefix("/api/").partition("/")
    if value.startswith("/api/") and prefix in _API_PREFIXES:
        return f"/api/{prefix}{_HIDDEN if remainder else separator}"
    return _HIDDEN


def _method(value: object) -> str:
    return value if isinstance(value, str) and value in _METHODS else "_OTHER"


def _task_name(value: object) -> str:
    return (
        value
        if isinstance(value, str) and len(value) <= 192 and _TASK_NAME.fullmatch(value)
        else "_OTHER"
    )


def _queue(value: object) -> str:
    return value if isinstance(value, str) and value in _QUEUES else "_OTHER"


def _error_type(error: BaseException | None) -> str:
    if (
        error is not None
        and type(error).__module__ == "builtins"
        and type(error).__name__ in _ERROR_TYPES
    ):
        return type(error).__name__
    return "_OTHER"


def _task_attributes(name: str, task: object, queue: object) -> Attributes:
    return (
        (sc.ATTR_MESSAGING_SYSTEM_NAME, "celery"),
        (sc.ATTR_MESSAGING_OPERATION_TYPE, "send" if name == _PUBLISH else "process"),
        (sc.ATTR_MESSAGING_DESTINATION_NAME, _queue(queue)),
        (sc.ATTR_DISPATCHARR_CELERY_TASK_NAME, _task_name(task)),
    )


def _wire_attributes(name: str, attrs: Mapping[str, object], status: int) -> Attributes:
    """Allowlist fields in both directions; arbitrary Redis JSON is not trusted."""
    if name == _REQUEST:
        clean: Attributes = (
            (sc.ATTR_HTTP_REQUEST_METHOD, _method(attrs.get(sc.ATTR_HTTP_REQUEST_METHOD))),
            (sc.ATTR_URL_PATH, _path(attrs.get(sc.ATTR_URL_PATH))),
        )
    else:
        clean = _task_attributes(
            name,
            attrs.get(sc.ATTR_DISPATCHARR_CELERY_TASK_NAME),
            attrs.get(sc.ATTR_MESSAGING_DESTINATION_NAME),
        )
    if status == 2:
        label = attrs.get(sc.ATTR_ERROR_TYPE)
        clean += (
            (
                sc.ATTR_ERROR_TYPE,
                label if isinstance(label, str) and label in _ERROR_TYPES else "_OTHER",
            ),
        )
    return clean


def _push(client: _dispatcharr.RedisClient | None, span: SpanData) -> None:
    raw = json.dumps(
        {
            "trace_id_hex": span.trace_id.hex(),
            "span_id_hex": span.span_id.hex(),
            "parent_span_id_hex": span.parent_span_id.hex(),
            "name": span.name,
            "kind": span.kind,
            "start_ns": span.start_time_unix_nano,
            "end_ns": span.end_time_unix_nano,
            "status_code": span.status_code,
            "status_message": "",
            "attributes": dict(
                _wire_attributes(span.name, dict(span.attributes), span.status_code)
            ),
        },
        separators=(",", ":"),
    )
    with redis_pipeline(client) as pipe:
        pipe.rpush(INPROC_SPANS_KEY, raw)
        pipe.ltrim(INPROC_SPANS_KEY, -_BRIDGE_LIMIT, -1)
        pipe.expire(INPROC_SPANS_KEY, _BRIDGE_TTL)
        pipe.execute()


def _decode_id(value: object, size: int, *, optional: bool = False) -> bytes:
    if optional and value == "":
        return b""
    if (
        not isinstance(value, str)
        or len(value) != size * 2
        or not re.fullmatch(r"[0-9a-f]+", value)
    ):
        raise ValueError("Invalid bridge span ID")
    raw = bytes.fromhex(value)
    if not any(raw):
        raise ValueError("Invalid bridge span ID")
    return raw


def _decode_span(raw: object) -> SpanData | None:
    if not isinstance(raw, str) or len(raw) > _MAX_ENVELOPE:
        return None
    try:
        item = json.loads(raw)
        if not isinstance(item, dict):
            return None
        name = item.get("name")
        if not isinstance(name, str) or name not in _KINDS or item.get("kind") != _KINDS[name]:
            return None
        start, end, status = item.get("start_ns"), item.get("end_ns"), item.get("status_code")
        if type(start) is not int or type(end) is not int or not 0 < start <= end < 2**64:
            return None
        if type(status) is not int or status not in (0, 2):
            return None
        trace_id = _decode_id(item.get("trace_id_hex"), 16)
        span_id = _decode_id(item.get("span_id_hex"), 8)
        parent = _decode_id(item.get("parent_span_id_hex"), 8, optional=True)
        attrs = item.get("attributes")
        return SpanData(
            trace_id,
            span_id,
            parent,
            name,
            _KINDS[name],
            start,
            end,
            _wire_attributes(name, attrs if isinstance(attrs, dict) else {}, status),
            status_code=status,
        )
    except (ValueError, RecursionError):
        return None


@dataclass(frozen=True)
class BridgeDrain:
    """One destructive Redis drain. Keep these spans in memory until export ACK."""

    spans: tuple[SpanData, ...] = ()
    overflow: int = 0  # Saturated drains, not an exact count of evicted spans.


def drain_inprocess_spans(redis_client: _dispatcharr.RedisClient | None) -> BridgeDrain:
    """Atomically remove the oldest 2,048 envelopes; revalidate all values."""
    if redis_client is None:
        return BridgeDrain()
    try:
        with redis_pipeline(redis_client) as pipe:
            pipe.llen(INPROC_SPANS_KEY)
            pipe.lrange(INPROC_SPANS_KEY, 0, _DRAIN_LIMIT - 1)
            pipe.ltrim(INPROC_SPANS_KEY, _DRAIN_LIMIT, -1)
            length, raw, _ = pipe.execute()
    except Exception:  # noqa: BLE001 - A bridge outage must not block the other signals.
        return BridgeDrain()
    if type(length) is not int or not isinstance(raw, list):
        return BridgeDrain()
    return BridgeDrain(
        tuple(span for item in raw[:_DRAIN_LIMIT] if (span := _decode_span(item)) is not None),
        int(length >= _BRIDGE_LIMIT),
    )


@dataclass(frozen=True)
class _Parent:
    trace_id: bytes
    span_id: bytes
    flags: str = "01"


def _parent(value: object) -> _Parent | None:
    if isinstance(value, bytes) and len(value) <= 512:
        value = value.decode("ascii", errors="replace")
    if (
        not isinstance(value, str)
        or len(value) > 512
        or not (match := _TRACEPARENT.fullmatch(value))
    ):
        return None
    version, trace, span, flags, future = match.groups()
    trace_id, span_id = bytes.fromhex(trace), bytes.fromhex(span)
    if version == "ff" or (version == "00" and future) or not any(trace_id) or not any(span_id):
        return None
    return _Parent(trace_id, span_id, flags)


def _asgi_parent(scope: Mapping[str, Any]) -> _Parent | None:
    # Public ASGI scope contains a list of byte pairs. Don't touch any other headers.
    value = scope.get("headers")
    if not isinstance(value, (tuple, list)) or len(value) > 256:
        return None
    for entry in value:
        if isinstance(entry, (list, tuple)) and len(entry) == 2 and entry[0] == b"traceparent":
            return _parent(entry[1])
    return None


def _random_id(size: int) -> bytes:
    value = token_bytes(size)
    return value if any(value) else bytes(size - 1) + b"\x01"


@dataclass
class _Capture:
    name: str
    parent: _Parent | None
    context: _Parent
    start: int
    attrs: Attributes
    epoch: int
    error: str = ""

    def finish(self, end: int) -> SpanData:
        attrs = self.attrs + (((sc.ATTR_ERROR_TYPE, self.error),) if self.error else ())
        return SpanData(
            self.context.trace_id,
            self.context.span_id,
            self.parent.span_id if self.parent is not None else b"",
            self.name,
            _KINDS[self.name],
            self.start,
            max(self.start, end),
            attrs,
            status_code=2 if self.error else 0,
        )


class Signal(Protocol):
    """Shared public signal subscription surface of Django and Celery."""

    def connect(self, receiver: Callable[..., None], *, dispatch_uid: str, weak: bool) -> None: ...
    def disconnect(self, *, dispatch_uid: str) -> object: ...


def _load_signals() -> Mapping[str, Signal]:
    from celery import signals as task  # ty: ignore[import-not-found]  # Runtime only.
    from django.core import signals as web  # ty: ignore[import-not-found]  # Runtime only.

    return {
        "request_started": web.request_started,
        "request_finished": web.request_finished,
        "got_request_exception": web.got_request_exception,
        "before_task_publish": task.before_task_publish,
        "task_prerun": task.task_prerun,
        "task_postrun": task.task_postrun,
        "task_failure": task.task_failure,
    }


class InProcessTracingHooks:
    """Explicit worker subscription. Capture is gated by the elected leader's TTL key."""

    _install_lock: ClassVar[Lock] = Lock()
    _owner: ClassVar[InProcessTracingHooks | None] = None

    def __init__(
        self,
        *,
        redis_provider: Callable[
            [], _dispatcharr.RedisClient | None
        ] = _dispatcharr.get_redis_client,
        monotonic_clock: Callable[[], float] = monotonic,
        wall_clock: Callable[[], int] = time_ns,
    ) -> None:
        self._redis_provider = redis_provider
        self._clock = monotonic_clock
        self._wall = wall_clock
        self._flag_lock = Lock()
        self._flag: tuple[float, _dispatcharr.RedisClient | None] = (float("-inf"), None)
        self._refresh_epoch: int | None = None
        self._subscriptions: list[tuple[str, Signal]] = []
        self._request: ContextVar[_Capture | None] = ContextVar(
            "dispatcharr2otel.request", default=None
        )
        self._tasks: ContextVar[tuple[tuple[str, _Capture], ...]] = ContextVar(
            "dispatcharr2otel.tasks", default=()
        )
        self._active = False
        self._epoch = 0

    def start(self, *, signals: Mapping[str, Signal] | None = None) -> bool:
        """Install once per process. Tools may supply public-signal substitutes."""
        with self._install_lock:
            if InProcessTracingHooks._owner is not None:
                return InProcessTracingHooks._owner is self
            try:
                sources = signals if signals is not None else _load_signals()
                for name, callback in (
                    ("request_started", self._request_started),
                    ("request_finished", self._request_finished),
                    ("got_request_exception", self._request_exception),
                    ("before_task_publish", self._publish),
                    ("task_prerun", self._task_started),
                    ("task_postrun", self._task_finished),
                    ("task_failure", self._task_error),
                ):
                    signal = sources[name]
                    uid = f"dispatcharr2otel.{name}"
                    self._subscriptions.append((uid, signal))
                    signal.connect(self._guard(callback), dispatch_uid=uid, weak=False)
            except Exception:  # noqa: BLE001 - Missing or incompatible runtime hooks cannot prevent plugin load.
                self._disconnect()
                return False
            InProcessTracingHooks._owner = self
            with self._flag_lock:
                self._epoch += 1
                self._active = True
            return True

    def stop(self) -> None:
        """Disconnect only the process subscription owned by this handle."""
        with self._install_lock:
            if InProcessTracingHooks._owner is self:
                with self._flag_lock:
                    self._active = False
                    self._flag = (float("-inf"), None)
                    self._refresh_epoch = None
                self._disconnect()
                self._request.set(None)
                self._tasks.set(())
                InProcessTracingHooks._owner = None

    def _disconnect(self) -> None:
        for uid, signal in self._subscriptions:
            try:
                signal.disconnect(dispatch_uid=uid)
            except Exception:  # noqa: BLE001, S112 - Finish teardown without emitting runtime exceptions.
                continue
        self._subscriptions.clear()

    def _guard(self, callback: Callable[..., None]) -> Callable[..., None]:
        def receiver(**kwargs: Any) -> None:
            if not self._active:
                return
            try:
                callback(**kwargs)
            except Exception:  # noqa: BLE001 - Never expose payloads or break host requests/tasks.
                return

        return receiver

    def _enabled_client(self) -> _dispatcharr.RedisClient | None:
        now = self._clock()
        with self._flag_lock:
            if not self._active:
                return None
            expires, client = self._flag
            if now < expires:
                return client
            # Peers do not wait for Redis or use an expired opt-in.
            if self._refresh_epoch is not None:
                return None
            epoch = self._refresh_epoch = self._epoch

        refreshed = None
        try:
            try:
                client = self._redis_provider()
                if client is not None and client.get(INPROC_ENABLED_KEY) != "1":
                    client = None
            except Exception:  # noqa: BLE001 - Cache failure as disabled to avoid hammering Redis.
                client = None
            refreshed = (self._clock() + _FLAG_CACHE_SECONDS, client)
        finally:
            with self._flag_lock:
                if self._refresh_epoch == epoch:
                    self._refresh_epoch = None
                    if refreshed is not None:
                        self._flag = refreshed
                else:
                    client = None  # Stop invalidated this refresh, even if hooks restarted.
        return client

    def _capture(self, name: str, attrs: Attributes, parent: _Parent | None) -> _Capture:
        return _Capture(
            name,
            parent,
            _Parent(
                parent.trace_id if parent else _random_id(16),
                _random_id(8),
                parent.flags if parent else "01",
            ),
            self._wall(),
            attrs,
            self._epoch,
        )

    def _emit(self, client: _dispatcharr.RedisClient | None, capture: _Capture) -> None:
        if client is not None and self._active and capture.epoch == self._epoch:
            _push(client, capture.finish(self._wall()))

    def _request_started(self, *, environ: Any = None, scope: Any = None, **_: Any) -> None:
        if self._enabled_client() is None:
            return
        if isinstance(environ, Mapping):
            method, path, parent = (
                environ.get("REQUEST_METHOD"),
                environ.get("PATH_INFO"),
                _parent(environ.get("HTTP_TRACEPARENT")),
            )
        elif isinstance(scope, Mapping):
            method, path, parent = scope.get("method"), scope.get("path"), _asgi_parent(scope)
        else:
            return
        self._request.set(
            self._capture(
                _REQUEST,
                ((sc.ATTR_HTTP_REQUEST_METHOD, _method(method)), (sc.ATTR_URL_PATH, _path(path))),
                parent,
            )
        )

    def _request_exception(self, **_: Any) -> None:
        if (capture := self._request.get()) is not None and self._enabled_client() is not None:
            capture.error = _error_type(sys.exception())

    def _request_finished(self, **_: Any) -> None:
        if (capture := self._request.get()) is not None:
            self._request.set(None)
            self._emit(self._enabled_client(), capture)

    def _publish(
        self, *, sender: object = None, headers: Any = None, routing_key: object = None, **_: Any
    ) -> None:
        client = self._enabled_client()
        if client is None or not isinstance(headers, MutableMapping):
            return
        tasks = self._tasks.get()
        active = tasks[-1][1] if tasks else self._request.get()
        parent = _parent(headers.get("traceparent"))
        if parent is None and active is not None and active.epoch == self._epoch:
            parent = active.context
        capture = self._capture(_PUBLISH, _task_attributes(_PUBLISH, sender, routing_key), parent)
        context = capture.context
        headers["traceparent"] = (
            f"00-{context.trace_id.hex()}-{context.span_id.hex()}-{context.flags}"
        )
        self._emit(client, capture)

    def _task_started(
        self, *, task: Any = None, sender: Any = None, task_id: object = None, **_: Any
    ) -> None:
        if self._enabled_client() is None or not isinstance(task_id, str) or len(task_id) > 128:
            return
        task = task if task is not None else sender
        request = getattr(task, "request", None)
        headers = getattr(request, "headers", None)
        parent = _parent(headers.get("traceparent")) if isinstance(headers, Mapping) else None
        delivery = getattr(request, "delivery_info", None)
        queue = delivery.get("routing_key") if isinstance(delivery, Mapping) else None
        capture = self._capture(
            _PROCESS, _task_attributes(_PROCESS, getattr(task, "name", None), queue), parent
        )
        self._tasks.set((*self._tasks.get()[-15:], (task_id, capture)))

    def _task_error(
        self, *, task_id: object = None, exception: BaseException | None = None, **_: Any
    ) -> None:
        for key, capture in reversed(self._tasks.get()):
            if key == task_id:
                if self._enabled_client() is not None:
                    capture.error = _error_type(exception)
                return

    def _task_finished(self, *, task_id: object = None, state: str | None = None, **_: Any) -> None:
        tasks = self._tasks.get()
        for index in range(len(tasks) - 1, -1, -1):
            key, capture = tasks[index]
            if key == task_id:
                self._tasks.set(tasks[:index] + tasks[index + 1 :])
                if state == "FAILURE" and not capture.error:
                    capture.error = "_OTHER"
                self._emit(self._enabled_client(), capture)
                return
