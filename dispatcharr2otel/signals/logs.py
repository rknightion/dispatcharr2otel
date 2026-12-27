"""Collect unified container logs and SystemEvents without exporting source secrets."""

from __future__ import annotations

import logging
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from ipaddress import ip_address
from math import isfinite
from pathlib import Path
from time import monotonic, time_ns
from typing import TYPE_CHECKING, Any, NamedTuple
from urllib.parse import unquote
from uuid import UUID

from .. import _dispatcharr
from .. import _semconv as sc
from ..otlp import Attributes, AttrValue, LogRecordData, SpanData

if TYPE_CHECKING:
    from typing import BinaryIO

    from .traces import TraceCorrelator

_LOG = logging.getLogger(__name__)
_DEFAULT_PATH = Path("/data/logs/dispatcharr.log")
_MAX_LINES = 2_000
_MAX_READ = 2_000_000
_MAX_RECORD = 16 * 1024
_MULTILINE_FLUSH_SECONDS = 10.0
_MULTILINE_FLUSH_POLLS = 3
_EVENT_PAGE = 500
_EVENT_PAGES = 4
_NANOSECOND = 1_000_000_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

_URL = re.compile(r"(?i)\bhttps?://[^\s\"<>]+")
_USERINFO = re.compile(r"(://)[^/\s?#<>\"]*@")
_XC_PATH = re.compile(r"(?i)(/(?:live|movie|series|timeshift)/)[^/\s?#\"<>]+(?:/[^/\s?#\"<>]+)?")
_XC_PLAIN = re.compile(
    r"(://[^/\s?#]+/)(?!api/)[^/\s?#]+/[^/\s?#]+(/\d+(?:\.\w+)?)(?=[\s\"'<>?#,;:)]|$)"
)
_XC_REQUEST = re.compile(
    r"(?i)(?<![^\s\"'=])/(?!api/|proxy/|output/|admin/|hdhr/)[^/\s?#\"<>]+/[^/\s?#\"<>]+"
    r"(/\d+(?:\.\w+)?)(?=[\s\"'<>?#,:)]|$)"
)
_TOKEN_PATH = re.compile(
    r"(?i)(/(?:hls/(?:sessions/)?|(?:tokens?|session[_-]?token|access[_-]?token|api[_-]?key|"
    r"signature)/))[^/\s?#\"<>]+"
)
_SECRET = (
    r"(?:password|passwd|passphrase|pass|username|token|key|auth|secret|api[_-]?key|"
    r"signature|sig|credential[s]?)"
)
_PREFIX = r"(?<![\w.-])(?:[\w.-]*[._-])?"
_QUERY_KEY = rf"[?&;](?:[\w.-]*[._-])?(?:{_SECRET}|user)="
_QUERY = re.compile(
    rf"(?i)({_QUERY_KEY})(?:\"(?:\\.|[^\"\r\n])*\"?|\x27(?:\\.|[^\x27\r\n])*\x27?|[^&#\s\"<>]*)"
)
_FIELD = re.compile(
    rf"(?i){_PREFIX}(?:{_SECRET}|cookie|body|headers|exception|error_message)[\"']?[^\S\r\n]*[:=]"
)
_HEADER = re.compile(rf"(?is){_PREFIX}authorization\b[\"']?[^\S\r\n]*[:=].*")
_BEARER = re.compile(r"(?i)\bBearer[ \t]+[^\s\"<>]+")
_ESCAPE = re.compile(r"\\(?:u([0-9a-fA-F]{4})|x([0-9a-fA-F]{2}))")
_TRACEBACK = re.compile(
    r"(?mi)^[ \t]*(?:\+ )?(?:Exception Group )?Traceback \(most recent call last\):.*", re.DOTALL
)
_EXCEPTION = re.compile(r"\b[\w.]*(?:Error|Exception)\s*[:(]")
_LINE = re.compile(
    r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3})(?: ([+-]\d{4}))? ([A-Z]+) (\S+) ?(.*)$"
)
_SOURCE = re.compile(r"[A-Za-z0-9_.-]{1,128}")
_LEVEL = {"TRACE": 1, "DEBUG": 5, "INFO": 9, "WARN": 13, "WARNING": 13, "ERROR": 17, "CRITICAL": 21}


def _scrub_secrets(text: str) -> str:
    text = _TRACEBACK.sub("Traceback (most recent call last): [REDACTED]", text)
    text = _HEADER.sub("Authorization: REDACTED", text)
    text = _BEARER.sub("[REDACTED]", text)
    text = _USERINFO.sub(r"\1REDACTED@", text)
    text = _XC_PATH.sub(r"\1REDACTED/REDACTED", text)
    text = _XC_PLAIN.sub(r"\1REDACTED/REDACTED\2", text)
    text = _XC_REQUEST.sub(r"/REDACTED/REDACTED\1", text)
    text = _TOKEN_PATH.sub(r"\1REDACTED", text)
    text = _QUERY.sub(r"\1REDACTED", text)
    # Do not attempt to parse dict repr, JSON, body dumps, or arbitrary error text.
    # Once such a field starts, its value and any remaining/folded fields are private.
    field = next(
        (
            match
            for match in _FIELD.finditer(text)
            if not (match.start() and _QUERY.match(text, match.start() - 1) is not None)
        ),
        None,
    )
    if field is not None:
        text = text[: field.end()] + " REDACTED"
    if (error := _EXCEPTION.search(text)) is not None:
        text = text[: error.start()] + "[ERROR DETAILS REDACTED]"
    return text


def scrub_text(text: str, include_source_urls: bool) -> str:
    """Always mask credentials, then optionally hide the remaining HTTP(S) URLs."""
    clean = _scrub_secrets(text)
    # Recognise escaped delimiters without emitting decoded free text. A second
    # pass catches the encoding used in nested redirects. Fail closed at depth.
    probe = clean
    for _ in range(2):
        decoded = _ESCAPE.sub(lambda m: chr(int(m[1] or m[2], 16)), unquote(probe)).replace(
            r"\/", "/"
        )
        if decoded == probe:
            break
        if _scrub_secrets(decoded) != decoded or (not include_source_urls and _URL.search(decoded)):
            return "[REDACTED]"
        probe = decoded
    else:
        if unquote(probe) != probe:
            return "[REDACTED]"
    return clean if include_source_urls else _URL.sub("[REDACTED_URL]", clean)


def _unix_ns(value: datetime) -> int:
    delta = (value if value.tzinfo is not None else value.replace(tzinfo=UTC)) - _EPOCH
    ns = (delta.days * 86_400 + delta.seconds) * _NANOSECOND + delta.microseconds * 1000
    return max(0, min(ns, 2**64 - 1))


def _cap_body(body: str) -> str:
    raw = body.encode("utf-8", errors="replace")
    return raw[:_MAX_RECORD].decode("utf-8", errors="ignore")


class FileCursor(NamedTuple):
    inode: int | None
    offset: int


@dataclass(frozen=True)
class FileBatch:
    """Ordered records and checkpoints; empty batches may advance past skipped bytes."""

    records: tuple[LogRecordData, ...]
    tails: tuple[FileCursor, ...]
    checkpoint: FileCursor

    def cursor_after(self, end: int) -> FileCursor:
        """Resolve a cumulative exclusive ACK index into a file-only checkpoint."""
        if not 0 <= end <= len(self.records) or (end == 0 and self.records):
            raise ValueError("Invalid file log ACK")
        return self.checkpoint if end == len(self.records) else self.tails[end - 1]


@dataclass
class _ReadBudget:
    lines: int = _MAX_LINES
    size: int = _MAX_READ


@dataclass
class _FileRecord:
    stamp: int
    level: str
    source: str
    body: str
    start: int
    tail: FileCursor
    size: int
    truncated: bool


@dataclass
class _HeldRecord:
    inode: int | None
    start: int
    end: int
    since: float
    polls: int


class LogFileTailer:
    """Peek from the durable file cursor; only the caller moves it after ACK."""

    def __init__(self, path: Path = _DEFAULT_PATH) -> None:
        self._path = path
        self._unavailable = False
        self._held: _HeldRecord | None = None

    def poll(
        self,
        cursor: FileCursor,
        *,
        start_from_end: bool,
        include_source_urls: bool,
        observed_ns: int | None = None,
        monotonic_now: float | None = None,
    ) -> FileBatch:
        """Read one bounded tick. Byte offsets always describe a specific inode."""
        observed = time_ns() if observed_ns is None else observed_ns
        now = monotonic() if monotonic_now is None else monotonic_now
        budget = _ReadBudget()
        records: list[LogRecordData] = []
        tails: list[FileCursor] = []
        try:
            with open(self._path, "rb") as current:
                st = os.fstat(current.fileno())
                if cursor.inode is None and start_from_end:
                    self._held = None
                    return FileBatch((), (), FileCursor(st.st_ino, st.st_size))
                if cursor.inode == st.st_ino:
                    if st.st_size >= cursor.offset:
                        offset = cursor.offset
                    else:
                        offset = 0
                        self._held = None
                else:
                    offset = 0
                    if cursor.inode is not None:
                        rotated = self._drain_rotated(
                            cursor, budget, records, tails, observed, include_source_urls, now
                        )
                        if rotated is not None:
                            return FileBatch(tuple(records), tuple(tails), rotated)
                end, _ = self._read(
                    current,
                    FileCursor(st.st_ino, offset),
                    budget,
                    records,
                    tails,
                    observed,
                    include_source_urls,
                    sealed=False,
                    now=now,
                )
        except OSError:
            if not self._unavailable:
                _LOG.info("Container log file unavailable; SystemEvents are independent.")
                self._unavailable = True
            self._held = None
            return FileBatch((), (), cursor)
        self._unavailable = False
        return FileBatch(tuple(records), tuple(tails), end)

    def _drain_rotated(
        self,
        cursor: FileCursor,
        budget: _ReadBudget,
        records: list[LogRecordData],
        tails: list[FileCursor],
        observed: int,
        include_urls: bool,
        now: float,
    ) -> FileCursor | None:
        self._held = None
        try:
            with open(self._path.with_suffix(self._path.suffix + ".1"), "rb") as old:
                st = os.fstat(old.fileno())
                if st.st_ino != cursor.inode:
                    return None
                if st.st_size < cursor.offset:
                    cursor = FileCursor(cursor.inode, 0)
                end, eof = self._read(
                    old,
                    cursor,
                    budget,
                    records,
                    tails,
                    observed,
                    include_urls,
                    sealed=True,
                    now=now,
                )
                return None if eof else end
        except FileNotFoundError:
            return None

    def _should_hold(
        self,
        pending: _FileRecord,
        inode: int | None,
        offset: int,
        records: list[LogRecordData],
        *,
        sealed: bool,
        at_eof: bool,
        now: float,
    ) -> bool:
        if not at_eof:
            if not sealed:
                self._held = None
            # Keep a budget-boundary entry whole on the next poll unless it filled the tick alone.
            return bool(records)
        if sealed:
            return False
        held = self._held
        if held is not None and held.inode == inode and held.start == pending.start:
            if offset == held.end:
                self._held = None
                return False
            if offset > held.end:
                polls = held.polls + 1
                if polls >= _MULTILINE_FLUSH_POLLS or now - held.since >= _MULTILINE_FLUSH_SECONDS:
                    self._held = None
                    return False
                self._held = _HeldRecord(inode, pending.start, offset, held.since, polls)
                return True
        self._held = _HeldRecord(inode, pending.start, offset, now, 1)
        return True

    def _read(
        self,
        file: BinaryIO,
        cursor: FileCursor,
        budget: _ReadBudget,
        records: list[LogRecordData],
        tails: list[FileCursor],
        observed: int,
        include_urls: bool,
        *,
        sealed: bool,
        now: float,
    ) -> tuple[FileCursor, bool]:
        offset = cursor.offset
        if not budget.lines or budget.size <= 1:
            return cursor, False
        fragment = False
        if offset:
            file.seek(offset - 1)
            fragment = file.read(1) != b"\n"
            budget.size -= 1
        file.seek(offset)
        pending: _FileRecord | None = None
        eof = False
        partial_eof = False
        while budget.lines and budget.size:
            room = min(budget.size, _MAX_RECORD + 1)
            raw = file.readline(room)
            if not raw:
                eof = True
                break
            budget.size -= len(raw)
            budget.lines -= 1
            newline = raw.endswith(b"\n")
            if (
                not newline
                and not fragment
                and len(raw) <= _MAX_RECORD
                and (len(raw) == room or not sealed)
            ):
                partial_eof = not sealed and len(raw) < room
                break  # Retry a short partial line from its beginning; emit no prefix.
            line_start = offset
            offset += len(raw)
            tail = FileCursor(cursor.inode, offset)
            if fragment:
                fragment = not newline
                if pending is not None:
                    pending.tail = tail
                continue  # A suffix of an oversize or intentionally skipped line is never text.
            oversize = len(raw) > _MAX_RECORD
            fragment = oversize and not newline
            text = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            match = _LINE.fullmatch(text)
            if match is not None:
                if pending is not None:
                    self._append(pending, records, tails, observed, include_urls)
                stamp, tz, level, source, body = match.groups()
                try:
                    instant = datetime.fromisoformat(stamp.replace(",", ".") + (tz or "+0000"))
                except ValueError:
                    pending = None
                    continue
                safe_source = source if _SOURCE.fullmatch(source) else "unknown"
                body = "[TRUNCATED]" if oversize else body
                pending = _FileRecord(
                    _unix_ns(instant),
                    level,
                    safe_source,
                    body,
                    line_start,
                    tail,
                    len(raw),
                    oversize,
                )
            elif pending is not None:
                pending.tail = tail
                if (
                    not pending.truncated
                    and not oversize
                    and pending.size + len(raw) <= _MAX_RECORD
                ):
                    pending.body += "\n" + text
                    pending.size += len(raw)
                else:
                    # Do not keep a possibly truncated credential or its continuation.
                    pending.body = "[TRUNCATED]"
                    pending.truncated = True
        if pending is not None:
            if self._should_hold(
                pending,
                cursor.inode,
                offset,
                records,
                sealed=sealed,
                at_eof=eof or partial_eof,
                now=now,
            ):
                return FileCursor(cursor.inode, pending.start), False
            self._append(pending, records, tails, observed, include_urls)
        if not sealed:
            self._held = None
        return FileCursor(cursor.inode, offset), eof

    def _append(
        self,
        rec: _FileRecord,
        records: list[LogRecordData],
        tails: list[FileCursor],
        observed: int,
        include_urls: bool,
    ) -> None:
        severity = _LEVEL.get(rec.level, 0)
        # Exception payloads are not structured at this boundary. Keep the
        # error severity/timestamp/source rather than forwarding raw details.
        body = (
            "[ERROR DETAILS REDACTED]"
            if severity >= 17
            else _cap_body(scrub_text(rec.body, include_urls))
        )
        records.append(
            LogRecordData(
                rec.stamp,
                severity,
                rec.level if severity else "",
                body,
                (
                    (sc.ATTR_LOG_FILE_NAME, _DEFAULT_PATH.name),
                    (sc.ATTR_LOG_FILE_PATH, str(self._path)),
                    (sc.ATTR_DISPATCHARR_LOG_SOURCE, rec.source),
                ),
                observed_time_unix_nano=observed,
            )
        )
        tails.append(rec.tail)


# Per-event scalar allowlists reflect the Dispatcharr v0.34.1 producers, not
# arbitrary detail keys. Never repr/serialise a JSON object, list or exception.
_STREAM = ((sc.ATTR_DISPATCHARR_STREAM_ID, "stream_id", int),)
_CLIENT = (
    (sc.ATTR_DISPATCHARR_CLIENT_ID, "client_id", str),
    (sc.ATTR_CLIENT_ADDRESS, "client_ip", str),
    (sc.ATTR_USER_AGENT_ORIGINAL, "user_agent", str),
    (sc.ATTR_USER_NAME, "username", str),
)
_AUTH = ((sc.ATTR_USER_NAME, "user", str), *_CLIENT[1:3])
_REASON = (sc.ATTR_DISPATCHARR_EVENT_REASON, "reason", str)
_PREVIOUS = (sc.ATTR_DISPATCHARR_STREAM_PREVIOUS_ID, "previous_stream_id", int)
_PROFILE = (sc.ATTR_DISPATCHARR_OUTPUT_PROFILE_NAME, "profile", str)
_DOWNLOAD = (*_AUTH, _PROFILE, (sc.ATTR_DISPATCHARR_EVENT_CHANNELS, "channels", int))
_BLOCKED = (*_AUTH[1:], _PROFILE, _REASON)
_RECORDING = ((sc.ATTR_DISPATCHARR_RECORDING_ID, "recording_id", int),)
_M3U = ((sc.ATTR_DISPATCHARR_M3U_ACCOUNT_NAME, "account_name", str),)
_EPG = ((sc.ATTR_DISPATCHARR_EPG_SOURCE_NAME, "source_name", str),)
_VOD = ((sc.ATTR_DISPATCHARR_VOD_CONTENT_UUID, "content_uuid", UUID), _CLIENT[1], _CLIENT[3])
_DETAILS: dict[str, tuple[tuple[str, str, type], ...]] = {
    "channel_start": _STREAM,
    "channel_stop": (*_STREAM, (sc.ATTR_DISPATCHARR_EVENT_DURATION, "runtime", float)),
    "channel_buffering": (*_STREAM, (sc.ATTR_DISPATCHARR_STREAM_BUFFERING_SPEED, "speed", float)),
    "channel_failover": (
        *_STREAM,
        _PREVIOUS,
        _REASON,
        (sc.ATTR_DISPATCHARR_EVENT_DURATION, "duration", float),
    ),
    "channel_reconnect": (
        *_STREAM,
        _REASON,
        (sc.ATTR_DISPATCHARR_STREAM_RECONNECT_ATTEMPT, "attempt", int),
        (sc.ATTR_DISPATCHARR_STREAM_RECONNECT_LIMIT, "max_attempts", int),
    ),
    "channel_error": (*_STREAM, (sc.ATTR_DISPATCHARR_STREAM_RECONNECT_ATTEMPT, "attempts", int)),
    "client_connect": _CLIENT,
    "client_disconnect": (
        *_CLIENT,
        (sc.ATTR_DISPATCHARR_EVENT_DURATION, "duration", float),
        (sc.ATTR_DISPATCHARR_CLIENT_BYTES_SENT, "bytes_sent", int),
    ),
    "stream_switch": (*_STREAM, _PREVIOUS, _REASON),
    "m3u_refresh": (
        *_M3U,
        (sc.ATTR_DISPATCHARR_EVENT_DURATION, "elapsed_time", float),
        (sc.ATTR_DISPATCHARR_M3U_STREAMS_CREATED, "streams_created", int),
        (sc.ATTR_DISPATCHARR_M3U_STREAMS_UPDATED, "streams_updated", int),
        (sc.ATTR_DISPATCHARR_M3U_STREAMS_STALE, "streams_stale", int),
        (sc.ATTR_DISPATCHARR_M3U_STREAMS_DELETED, "streams_deleted", int),
        (sc.ATTR_DISPATCHARR_M3U_STREAMS_PROCESSED, "total_processed", int),
    ),
    "m3u_error": _M3U,
    "m3u_download": _DOWNLOAD,
    "m3u_blocked": _BLOCKED,
    "epg_refresh": (
        *_EPG,
        (sc.ATTR_DISPATCHARR_EPG_PROGRAMMES, "programs", int),
        (sc.ATTR_DISPATCHARR_EPG_PROGRAMMES_SKIPPED, "skipped_programs", int),
        (sc.ATTR_DISPATCHARR_EPG_CHANNELS_UNMAPPED, "unmapped_channels", int),
        (sc.ATTR_DISPATCHARR_EVENT_CHANNELS, "channels", int),
    ),
    "epg_error": _EPG,
    "epg_download": _DOWNLOAD,
    "epg_blocked": _BLOCKED,
    "login_success": _AUTH,
    "login_failed": (*_AUTH[1:], _REASON),
    "logout": _AUTH,
    "recording_start": _RECORDING,
    "recording_end": (
        *_RECORDING,
        (sc.ATTR_DISPATCHARR_RECORDING_OUTCOME, "outcome", str),
        (sc.ATTR_DISPATCHARR_RECORDING_BYTES_WRITTEN, "bytes_written", int),
        (sc.ATTR_DISPATCHARR_EVENT_REASON, "failure_reason", str),
    ),
    "vod_start": _VOD,
    "vod_stop": _VOD,
}
_ERRORS = frozenset({"channel_error", "m3u_error", "epg_error"})
_WARNINGS = frozenset({"channel_failover", "login_failed", "m3u_blocked", "epg_blocked"})
_REASONS = frozenset(
    {
        "buffering_timeout",
        "health_monitor",
        "connection_closed",
        "remux_failed",
        "missing_file",
        "empty_file",
        "unknown",
        "Network access denied",
        "Network access denied (XC API)",
        "Network access denied (token refresh)",
        "Invalid credentials",
        "Invalid XC credentials",
        "Login rate limited",
        "XC auth rate limited",
        "API key rate limited",
    }
)
_CHANNEL_EVENTS = frozenset(
    {
        "channel_start",
        "channel_stop",
        "channel_buffering",
        "channel_failover",
        "channel_reconnect",
        "channel_error",
        "client_connect",
        "client_disconnect",
        "stream_switch",
        "recording_start",
        "recording_end",
    }
)


def _detail_value(value: object, kind: type, include_urls: bool) -> AttrValue | None:
    if kind is UUID and isinstance(value, (str, UUID)):
        try:
            return str(UUID(str(value))) if len(str(value)) <= 36 else None
        except ValueError:
            return None
    if kind is int:
        if isinstance(value, str) and re.fullmatch(r"\d{1,19}", value, re.ASCII):
            value = int(value)
        return value if type(value) is int and 0 <= value < 2**63 else None
    if (
        kind is float
        and (type(value) is int or type(value) is float)
        and 0 <= value < 2**63
        and isfinite(value)
    ):
        return float(value)
    if kind is str and isinstance(value, str) and value:
        if len(value) > 512:
            return "[TRUNCATED]"
        return scrub_text(value.encode("utf-8", errors="replace").decode("utf-8"), include_urls)
    return None


@dataclass(frozen=True)
class SystemEventData:
    """Only normalised, privacy-filtered event values reach the correlator."""

    id: int
    type: str
    time_unix_nano: int
    channel_uuid: str
    attributes: Attributes = ()


def _normalise_event(row: Mapping[str, Any], include_urls: bool) -> SystemEventData:
    event_type = row["event_type"]
    details = row["details"] if isinstance(row["details"], Mapping) else {}
    channel_value = (
        _detail_value(row["channel_id"], UUID, False) if event_type in _CHANNEL_EVENTS else None
    )
    channel = channel_value if isinstance(channel_value, str) else ""
    attrs: list[tuple[str, AttrValue]] = []
    if channel:
        attrs.append((sc.ATTR_DISPATCHARR_CHANNEL_UUID, channel))
    if (
        event_type in _CHANNEL_EVENTS
        and (name := _detail_value(row["channel_name"], str, include_urls)) is not None
    ):
        attrs.append((sc.ATTR_DISPATCHARR_CHANNEL_NAME, name))
    for attr, key, kind in _DETAILS[event_type]:
        value = details.get(key)
        if attr == sc.ATTR_DISPATCHARR_EVENT_REASON:
            value = value if isinstance(value, str) and value in _REASONS else None
        if attr == sc.ATTR_DISPATCHARR_RECORDING_OUTCOME:
            value = (
                value
                if isinstance(value, str)
                and value
                in {
                    sc.VALUE_DISPATCHARR_RECORDING_OUTCOME_CANCELLED,
                    sc.VALUE_DISPATCHARR_RECORDING_OUTCOME_FAILED,
                    sc.VALUE_DISPATCHARR_RECORDING_OUTCOME_SUCCESS,
                }
                else None
            )
        if attr == sc.ATTR_CLIENT_ADDRESS:
            if not isinstance(value, str) or len(value) > 45 or "%" in value:
                continue
            try:
                value = str(ip_address(value))
            except ValueError:
                continue
        if (clean := _detail_value(value, kind, include_urls)) is not None:
            attrs.append((attr, clean))
    if event_type in _ERRORS:
        label = details.get("error_type")
        safe_label = (
            label
            if isinstance(label, str)
            and label
            in {
                "connection_failed",
                "connection_exception",
                "buffering_timeout",
            }
            else "_OTHER"
        )
        attrs.append((sc.ATTR_ERROR_TYPE, safe_label))
    return SystemEventData(row["id"], event_type, _unix_ns(row["timestamp"]), channel, tuple(attrs))


@dataclass(frozen=True)
class EventBatch:
    """A frozen result; retain it until required export ACKs and cursor commit."""

    records: tuple[LogRecordData, ...]
    tails: tuple[int, ...]
    spans: tuple[SpanData, ...]
    checkpoint: int

    def cursor_after(self, end: int) -> int:
        """Resolve a cumulative exclusive log ACK, including trailing skipped rows."""
        if not 0 <= end <= len(self.records) or (end == 0 and self.records):
            raise ValueError("Invalid SystemEvent log ACK")
        return self.checkpoint if end == len(self.records) else self.tails[end - 1]


class SystemEventPoller:
    """One outstanding batch per leader: polls and retries cannot re-mutate traces."""

    def __init__(self) -> None:
        self._pending: EventBatch | None = None

    def poll(
        self,
        cursor: int | None,
        *,
        start_from_end: bool,
        include_source_urls: bool,
        enable_logs: bool = True,
        correlator: TraceCorrelator | None = None,
        observed_ns: int | None = None,
    ) -> EventBatch:
        """Peek the cached batch or read up to four 500-row pages in id order."""
        if self._pending is not None:
            return self._pending
        observed = time_ns() if observed_ns is None else observed_ns
        try:
            high, events = self._read_events(cursor, start_from_end, include_source_urls)
        except Exception:  # noqa: BLE001 - Neither ORM errors nor their causes are safe diagnostics.
            raise RuntimeError("SystemEvent collection failed") from None
        records: list[LogRecordData] = []
        tails: list[int] = []
        spans: list[SpanData] = []
        for event in events:
            trace_id, span_id = b"", b""
            if correlator is not None:
                match = correlator.consume(event)
                trace_id, span_id = match.trace_id, match.span_id
                spans.extend(match.spans)
            if enable_logs:
                name = sc.SYSTEM_EVENT_NAMES[event.type]
                severity = (
                    "ERROR"
                    if event.type in _ERRORS
                    else "WARNING"
                    if event.type in _WARNINGS
                    else "INFO"
                )
                records.append(
                    LogRecordData(
                        event.time_unix_nano,
                        _LEVEL[severity],
                        severity,
                        name,
                        event.attributes,
                        name,
                        trace_id,
                        span_id,
                        observed,
                    )
                )
                tails.append(event.id)
        self._pending = EventBatch(tuple(records), tuple(tails), tuple(spans), high)
        return self._pending

    @staticmethod
    def _read_events(
        cursor: int | None, start_from_end: bool, include_urls: bool
    ) -> tuple[int, list[SystemEventData]]:
        high = cursor or 0
        events: list[SystemEventData] = []
        try:
            manager = _dispatcharr.load_models().SystemEvent.objects
            if cursor is None and start_from_end:
                return manager.order_by("-id").values_list("id", flat=True).first() or 0, events
            for _ in range(_EVENT_PAGES):
                rows = list(
                    manager.filter(id__gt=high)
                    .order_by("id")
                    .values(
                        "id",
                        "event_type",
                        "timestamp",
                        "channel_id",
                        "channel_name",
                        "details",
                    )[:_EVENT_PAGE]
                )
                for row in rows:
                    if row["event_type"] in sc.SYSTEM_EVENT_NAMES:
                        events.append(_normalise_event(row, include_urls))
                if rows:
                    high = rows[-1]["id"]
                if len(rows) < _EVENT_PAGE:
                    break
            return high, events
        finally:
            _dispatcharr.close_old_connections()

    def peek(self) -> EventBatch | None:
        """Return the outstanding batch without database or correlator work."""
        return self._pending

    def ack(self, batch: EventBatch) -> None:
        """Release only after all required signals and the final cursor commit succeed."""
        if self._pending is not batch:
            raise ValueError("ACK does not refer to the pending SystemEvent batch")
        self._pending = None


def without_attribute_urls(attributes: Attributes) -> Attributes:
    """Apply the tighter URL policy to an already-scrubbed signal snapshot."""
    return tuple(
        (name, scrub_text(value, False) if isinstance(value, str) else value)
        for name, value in attributes
    )


def without_log_urls(records: tuple[LogRecordData, ...]) -> tuple[LogRecordData, ...]:
    """Apply a stricter opt-out to pending logs without rebuilding them."""
    return tuple(
        replace(
            record,
            body=scrub_text(record.body, False),
            attributes=without_attribute_urls(record.attributes),
        )
        for record in records
    )
