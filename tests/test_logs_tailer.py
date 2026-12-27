from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from dispatcharr2otel import _dispatcharr
from dispatcharr2otel.otlp import encode_logs_request, encode_traces_request
from dispatcharr2otel.signals.logs import (
    FileCursor,
    LogFileTailer,
    SystemEventPoller,
    scrub_text,
    without_log_urls,
)
from dispatcharr2otel.signals.traces import TraceCorrelator, without_span_urls

_STAMP = datetime(2026, 1, 2, 3, 4, 5, 678_000, tzinfo=UTC)
_CHANNEL = UUID(int=7)
_INITIAL = FileCursor(None, 0)
_NAMES = (
    ("channel_start", "dispatcharr.channel.start"),
    ("channel_stop", "dispatcharr.channel.stop"),
    ("channel_buffering", "dispatcharr.channel.buffering"),
    ("channel_failover", "dispatcharr.channel.failover"),
    ("channel_reconnect", "dispatcharr.channel.reconnect"),
    ("channel_error", "dispatcharr.channel.error"),
    ("client_connect", "dispatcharr.client.connect"),
    ("client_disconnect", "dispatcharr.client.disconnect"),
    ("recording_start", "dispatcharr.recording.start"),
    ("recording_end", "dispatcharr.recording.end"),
    ("stream_switch", "dispatcharr.stream.switch"),
    ("m3u_refresh", "dispatcharr.m3u.refresh"),
    ("m3u_download", "dispatcharr.m3u.download"),
    ("m3u_error", "dispatcharr.m3u.error"),
    ("m3u_blocked", "dispatcharr.m3u.blocked"),
    ("epg_refresh", "dispatcharr.epg.refresh"),
    ("epg_download", "dispatcharr.epg.download"),
    ("epg_error", "dispatcharr.epg.error"),
    ("epg_blocked", "dispatcharr.epg.blocked"),
    ("login_success", "dispatcharr.auth.login_success"),
    ("login_failed", "dispatcharr.auth.login_failed"),
    ("logout", "dispatcharr.auth.logout"),
    ("vod_start", "dispatcharr.vod.start"),
    ("vod_stop", "dispatcharr.vod.stop"),
)


def _line(body, *, level="INFO", timestamp="2026-01-02 03:04:05,678") -> bytes:
    return f"{timestamp} {level} example.logger {body}\n".encode()


def _tail(tailer, cursor=_INITIAL, *, start_from_end=False, include_source_urls=False):
    return tailer.poll(
        cursor,
        start_from_end=start_from_end,
        include_source_urls=include_source_urls,
        observed_ns=1_800_000_000_000_000_000,
    )


def _tail_quiet(tailer, cursor=_INITIAL, *, start_from_end=False, include_source_urls=False):
    first = _tail(
        tailer,
        cursor,
        start_from_end=start_from_end,
        include_source_urls=include_source_urls,
    )
    second = _tail(
        tailer,
        first.checkpoint,
        start_from_end=start_from_end,
        include_source_urls=include_source_urls,
    )
    return first.records + second.records, second


@pytest.mark.parametrize("include_source_urls", [False, True])
@pytest.mark.parametrize(
    "message",
    [
        "stream https://CANARY%2Duser:CANARY%2Dpass@example.invalid/live/CANARY-xc/CANARY-xc/42?token=CANARY-token&keep=yes",
        "source http://example.invalid/CANARY-user/CANARY-pass/42.ts?x-api-key=CANARY-key",
        "raw path /timeshift/CANARY-user/CANARY-pw/42 and /token/CANARY-segment/next",
        "GET /proxy/hls/CANARY-hls/42.ts then /api/proxy/hls/sessions/CANARY-session/",
        "GET /CANARY-bare-user/CANARY-bare-pass/42.ts",
        '{"HTTP_AUTHORIZATION": "Custom CANARY-wsgi"}',
        "header Authorization: Digest user=CANARY-digest, key=CANARY-key\n    CANARY-folded",
        'source https://example.invalid/file?token="CANARY-quoted key"&keep=yes',
        r"encoded https%3A%2F%2Fexample.invalid%2Flive%2FCANARY-user%2FCANARY-pass%2F1",
        r'{"header": {"\u0074oken": [{"value": "CANARY-json"}]}}',
        "event {'headers': {'raw': ['CANARY-structured']}}",
    ],
)
def test_unconditional_scrub_redacts_secret_shapes(message, include_source_urls):
    cleaned = scrub_text(message, include_source_urls)
    assert "CANARY" not in cleaned
    if not include_source_urls:
        assert "example.invalid" not in cleaned


def test_toggle_changes_only_public_url_details():
    text = "source https://example.invalid/playlist?token=CANARY-token&keep=yes"
    assert (
        scrub_text(text, True) == "source https://example.invalid/playlist?token=REDACTED&keep=yes"
    )
    assert scrub_text(text, False) == "source [REDACTED_URL]"


@pytest.mark.parametrize("include_source_urls", [False, True])
def test_container_wire_never_emits_folded_authorization(tmp_path, include_source_urls):
    path = tmp_path / "dispatcharr.log"
    path.write_bytes(
        _line("request headers follow") + b"  Authorization: Custom\n    CANARY_FOLDED_HEADER\n"
    )
    records, _ = _tail_quiet(LogFileTailer(path), include_source_urls=include_source_urls)
    wire = encode_logs_request((), records)
    assert b"request headers follow" in wire
    assert b"CANARY_FOLDED_HEADER" not in wire
    assert b"Authorization: REDACTED" in wire


@pytest.mark.parametrize("include_source_urls", [False, True])
def test_file_keeps_timestamp_source_and_safe_continuations(tmp_path, include_source_urls):
    path = tmp_path / "dispatcharr.log"
    path.write_bytes(
        _line("first")
        + b"  safe continuation\n"
        + _line("warning", level="WARNING", timestamp="2026-01-02 04:34:05,678 +0130")
        + b'Traceback (most recent call last):\n  File "/CANARY_PRIVATE_FILE", line 1\n'
        + b"RuntimeError: CANARY_ERROR_MESSAGE\n"
        + _line("CANARY_UNSTRUCTURED_ERROR", level="ERROR")
        + _line("download https://example.invalid/live/CANARY-user/CANARY-pass/7?key=CANARY-key")
        + _line("request body: CANARY_REQUEST_BODY")
    )
    records, _ = _tail_quiet(LogFileTailer(path), include_source_urls=include_source_urls)
    first, warning, error, _, _ = records
    assert first.body == "first\n  safe continuation"
    assert first.time_unix_nano == warning.time_unix_nano == 1_767_323_045_678_000_000
    assert first.observed_time_unix_nano == 1_800_000_000_000_000_000
    assert (first.severity_number, warning.severity_number, error.severity_number) == (9, 13, 17)
    assert dict(first.attributes) == {
        "log.file.name": "dispatcharr.log",
        "log.file.path": str(path),
        "dispatcharr.log.source": "example.logger",
    }
    assert "Traceback (most recent call last): [REDACTED]" in warning.body
    wire = encode_logs_request((), records)
    assert b"CANARY" not in wire
    assert (b"https://example.invalid" in wire) is include_source_urls


def test_missing_and_start_from_end_preserve_independent_file_progress(tmp_path, caplog):
    path = tmp_path / "dispatcharr.log"
    tailer = LogFileTailer(path)
    baseline = FileCursor(None, 0)
    with caplog.at_level("INFO"):
        for _ in range(2):
            missing = _tail(tailer, baseline, start_from_end=True)
            assert missing.records == ()
            assert missing.cursor_after(0) == baseline
    assert (
        len(
            [entry for entry in caplog.records if "Container log file unavailable" in entry.message]
        )
        == 1
    )
    first = _line("historical")
    path.write_bytes(first)
    init = _tail(tailer, baseline, start_from_end=True)
    assert init.records == ()
    assert init.cursor_after(0) == FileCursor(path.stat().st_ino, len(first))
    with path.open("ab") as stream:
        stream.write(_line("new"))
    after, _ = _tail_quiet(tailer, init.checkpoint, start_from_end=True)
    assert [record.body for record in after] == ["new"]
    replayed, _ = _tail_quiet(tailer)
    assert [record.body for record in replayed] == ["historical", "new"]


def test_bounded_rotation_replays_only_unacked_suffix_and_handles_copytruncate(tmp_path):
    path = tmp_path / "dispatcharr.log"
    tailer = LogFileTailer(path)
    path.write_bytes(_line("acked"))
    _, acked_batch = _tail_quiet(tailer)
    committed = acked_batch.cursor_after(1)
    with path.open("ab") as stream:
        stream.writelines(_line(f"old-{i}") for i in range(2002))
    path.rename(path.with_suffix(".log.1"))
    path.write_bytes(_line("new"))
    first = _tail(tailer, committed)
    assert [row.body for row in first.records] == [f"old-{i}" for i in range(1999)]
    partial_ack = first.cursor_after(1998)
    assert partial_ack.inode == committed.inode
    assert _tail(tailer, partial_ack).records[0].body == "old-1998"
    rest_records, rest_last = _tail_quiet(tailer, first.cursor_after(1999))
    assert [record.body for record in rest_records] == ["old-1999", "old-2000", "old-2001", "new"]
    assert rest_last.cursor_after(1).inode == path.stat().st_ino
    with path.open("ab") as stream:
        stream.write(_line("a" * 200))
    _, last = _tail_quiet(tailer, rest_last.checkpoint)
    path.write_bytes(_line("after truncate"))
    truncated_records, _ = _tail_quiet(tailer, last.cursor_after(1))
    assert [row.body for row in truncated_records] == ["after truncate"]
    assert path.stat().st_ino == last.checkpoint.inode


def test_byte_cap_and_oversize_line_resume_without_exposing_a_fragment(tmp_path):
    path = tmp_path / "dispatcharr.log"
    huge = _line("password=" + "x" * 2_040_000 + "CANARY-oversize")
    path.write_bytes(huge + _line("safe"))
    tailer = LogFileTailer(path)
    first = _tail(tailer)
    assert 0 < first.checkpoint.offset <= 2_000_000 < len(huge)
    assert [row.body for row in first.records] == ["[TRUNCATED]"]
    rest_records, rest_last = _tail_quiet(tailer, first.checkpoint)
    assert [row.body for row in rest_records] == ["safe"]
    assert rest_last.checkpoint.offset == path.stat().st_size
    assert b"CANARY" not in encode_logs_request((), first.records + rest_records)
    # A separate normal line proves byte limits don't silently drop a short
    # physical line which straddles the budget.
    path.write_bytes(_line("a" * 15_000) * 140 + _line("last"))
    first = _tail(tailer)
    assert 0 < first.checkpoint.offset <= 2_000_000
    rest_records, _ = _tail_quiet(tailer, first.checkpoint)
    assert len(first.records + rest_records) == 141
    assert rest_records[-1].body == "last"
    assert all(len(row.body.encode()) <= 16 * 1024 for row in first.records + rest_records)


def test_partial_line_is_not_consumed_before_it_can_be_scrubbed(tmp_path):
    path = tmp_path / "dispatcharr.log"
    prefix = _line("complete")
    path.write_bytes(prefix + _line("input https://user:CANARY").rstrip(b"\n"))
    tailer = LogFileTailer(path)
    first_records, first_last = _tail_quiet(tailer, include_source_urls=True)
    assert [row.body for row in first_records] == ["complete"]
    assert first_last.checkpoint.offset == len(prefix)
    with path.open("ab") as stream:
        stream.write(b"@example.invalid/playlist\n")
    second_records, _ = _tail_quiet(tailer, first_last.checkpoint, include_source_urls=True)
    assert [row.body for row in second_records] == [
        "input https://REDACTED@example.invalid/playlist"
    ]


def test_split_multiline_entry_survives_polls_and_flushes_within_bound(tmp_path):
    path = tmp_path / "dispatcharr.log"
    tailer = LogFileTailer(path)
    path.write_bytes(_line("request headers follow"))
    first = _tail(tailer)
    with path.open("ab") as stream:
        stream.write(b"  safe continuation\n  Authorization: Custom\n    CANARY_SPLIT_SECRET\n")
    second = _tail(tailer, first.checkpoint)
    third = _tail(tailer, second.checkpoint)
    emitted = [row.body for row in first.records + second.records + third.records]
    assert emitted == ["request headers follow\n  safe continuation\n  Authorization: REDACTED"]
    assert "CANARY_SPLIT_SECRET" not in "\n".join(emitted)
    assert third.checkpoint.offset == path.stat().st_size

    # A trailing entry that keeps receiving continuations still flushes within a bounded poll count.
    cursor = third.checkpoint
    with path.open("ab") as stream:
        stream.write(_line("trickle"))
    trickled = []
    for step in range(4):
        batch = _tail(tailer, cursor)
        trickled.extend(row.body for row in batch.records)
        cursor = batch.checkpoint
        if trickled:
            break
        with path.open("ab") as stream:
            stream.write(f"  part-{step}\n".encode())
    assert len(trickled) == 1
    assert trickled[0].startswith("trickle\n  part-0")


def test_multiline_time_bound_and_rotation_flush(tmp_path):
    path = tmp_path / "dispatcharr.log"
    tailer = LogFileTailer(path)
    path.write_bytes(_line("timed"))
    first = tailer.poll(
        _INITIAL, start_from_end=False, include_source_urls=False, monotonic_now=0.0
    )
    assert first.records == () and first.checkpoint.offset == 0
    with path.open("ab") as stream:
        stream.write(b"  late line\n")
    flushed = tailer.poll(
        first.checkpoint, start_from_end=False, include_source_urls=False, monotonic_now=10.0
    )
    assert [row.body for row in flushed.records] == ["timed\n  late line"]

    # A held entry flushed across rotation keeps late continuations from the sealed file.
    with path.open("ab") as stream:
        stream.write(_line("before-rotate"))
    held = tailer.poll(
        flushed.checkpoint, start_from_end=False, include_source_urls=False, monotonic_now=15.0
    )
    assert held.records == ()
    with path.open("ab") as stream:
        stream.write(b"  rotated continuation\n")
    path.rename(path.with_suffix(".log.1"))
    path.write_bytes(_line("after-rotate"))
    rotated = tailer.poll(
        held.checkpoint, start_from_end=False, include_source_urls=False, monotonic_now=16.0
    )
    assert [row.body for row in rotated.records] == ["before-rotate\n  rotated continuation"]
    assert rotated.checkpoint == FileCursor(path.stat().st_ino, 0)


class _Query:
    """Small Django queryset substitute; each operation returns a fresh snapshot."""

    def __init__(self, rows, pages, *, fail=False):
        self.rows = rows
        self.pages = pages
        self.fail = fail

    def filter(self, *, id__gt):
        return _Query([row for row in self.rows if row["id"] > id__gt], self.pages, fail=self.fail)

    def order_by(self, name):
        return _Query(
            sorted(self.rows, key=lambda row: row["id"], reverse=name == "-id"),
            self.pages,
            fail=self.fail,
        )

    def values(self, *fields):
        return _Query(
            [{field: row[field] for field in fields} for row in self.rows],
            self.pages,
            fail=self.fail,
        )

    def values_list(self, field, *, flat):
        assert flat
        return SimpleNamespace(first=lambda: self.rows[0][field] if self.rows else None)

    def __getitem__(self, index):
        if self.fail:
            raise RuntimeError("CANARY_INTERNAL_ORM_ERROR")
        self.pages.append(index.stop)
        return self.rows[index]


def _row(row_id: int, event: str, **details: Any) -> dict[str, Any]:
    return {
        "id": row_id,
        "event_type": event,
        "channel_id": _CHANNEL,
        "channel_name": "Example channel",
        "timestamp": _STAMP,
        "details": details,
    }


def _install_orm(monkeypatch, rows, *, fail=False):
    pages, closes = [], []
    manager = _Query(rows, pages, fail=fail)
    monkeypatch.setattr(
        _dispatcharr,
        "load_models",
        lambda: SimpleNamespace(SystemEvent=SimpleNamespace(objects=manager)),
    )
    monkeypatch.setattr(_dispatcharr, "close_old_connections", lambda: closes.append(True))
    return pages, closes


@pytest.mark.parametrize(
    ("event_type", "details", "expected"),
    [
        (
            "m3u_blocked",
            {"reason": "Invalid XC credentials"},
            {"dispatcharr.event.reason": "Invalid XC credentials"},
        ),
        (
            "epg_blocked",
            {"reason": "Network access denied (XC API)"},
            {"dispatcharr.event.reason": "Network access denied (XC API)"},
        ),
        (
            "login_failed",
            {"reason": "Invalid credentials"},
            {"dispatcharr.event.reason": "Invalid credentials"},
        ),
        ("login_success", {}, {"user.name": "example-viewer"}),
        ("logout", {}, {"user.name": "example-viewer"}),
    ],
)
def test_system_event_auth_attributes(monkeypatch, event_type, details, expected):
    _install_orm(monkeypatch, [_row(1, event_type, user="example-viewer", **details)])

    batch = SystemEventPoller().poll(None, start_from_end=False, include_source_urls=False)

    (record,) = batch.records
    assert dict(record.attributes) == expected


def test_event_names_cover_pinned_dispatcharr_types_and_catchup_advances(monkeypatch):
    rows = [_row(i, _NAMES[(i - 1) % 24][0]) for i in range(1, 2002)] + [_row(2002, "future_event")]
    pages, closes = _install_orm(monkeypatch, list(reversed(rows)))
    poller = SystemEventPoller()
    first = poller.poll(None, start_from_end=False, include_source_urls=False)
    assert [log.event_name for log in first.records[:24]] == [name for _, name in _NAMES]
    assert first.cursor_after(1) == 1 and first.cursor_after(2000) == 2000
    assert pages == [500, 500, 500, 500]
    assert poller.poll(500, start_from_end=False, include_source_urls=False) is first
    assert closes == [True]
    poller.ack(first)
    rest = poller.poll(first.checkpoint, start_from_end=False, include_source_urls=False)
    assert rest.tails == (2001,)
    assert rest.cursor_after(1) == 2002
    assert closes == [True, True]


def test_event_start_from_end_and_cleanup_even_if_orm_raises(monkeypatch, caplog):
    _install_orm(monkeypatch, [_row(100, "channel_start")])
    initial = SystemEventPoller().poll(None, start_from_end=True, include_source_urls=False)
    assert initial.records == () and initial.cursor_after(0) == 100
    _, closes = _install_orm(monkeypatch, [], fail=True)
    with pytest.raises(RuntimeError, match="SystemEvent collection failed") as error:
        SystemEventPoller().poll(100, start_from_end=False, include_source_urls=False)
    assert error.value.__suppress_context__
    assert "CANARY_INTERNAL_ORM_ERROR" not in str(error.value)
    assert closes == [True]
    assert "CANARY_INTERNAL_ORM_ERROR" not in caplog.text


@pytest.mark.parametrize("include_source_urls", [False, True])
def test_event_wire_never_serialises_nested_details_or_exception_text(
    monkeypatch, include_source_urls
):
    _install_orm(
        monkeypatch,
        [
            _row(21, "channel_start", stream_id=17),
            _row(
                22,
                "channel_failover",
                stream_id="18",
                previous_stream_id=17,
                reason={"nested": ["CANARY_REASON"]},
                password="CANARY_PASS",
                url="https://example.invalid/CANARY_URL",
            ),
            _row(
                23,
                "client_connect",
                client_id="example-client",
                username={"secret": "CANARY_NESTED"},
                user_agent="ExamplePlayer https://example.invalid/token/CANARY_PATH?pass=CANARY_QUERY",
            ),
            _row(
                24,
                "channel_error",
                error_type="ValueError(CANARY_REPR)",
                error_message="CANARY_ERROR",
                attempts=3,
            ),
            _row(25, "channel_stop"),
        ],
    )
    correlator = TraceCorrelator("example-instance")
    batch = SystemEventPoller().poll(
        None, start_from_end=False, include_source_urls=include_source_urls, correlator=correlator
    )
    start, failover, client, error, stop = batch.records
    assert start.trace_id == failover.trace_id == client.trace_id == error.trace_id == stop.trace_id
    assert start.span_id == stop.span_id
    assert dict(failover.attributes)["dispatcharr.stream.id"] == 18
    assert dict(client.attributes)["dispatcharr.client.id"] == "example-client"
    wire = encode_logs_request((), batch.records) + encode_traces_request((), batch.spans)
    assert b"CANARY" not in wire
    assert (b"https://example.invalid" in wire) is include_source_urls
    restricted = without_log_urls(batch.records)
    restricted_spans = without_span_urls(batch.spans)
    assert [(row.trace_id, row.span_id) for row in restricted] == [
        (row.trace_id, row.span_id) for row in batch.records
    ]
    assert b"example.invalid" not in (
        encode_logs_request((), restricted) + encode_traces_request((), restricted_spans)
    )


def test_event_retry_holds_links_and_closed_spans_until_ack(monkeypatch):
    pages, _ = _install_orm(monkeypatch, [_row(1, "channel_start"), _row(2, "channel_stop")])
    poller = SystemEventPoller()
    tracer = TraceCorrelator("example-instance")
    kwargs = {"start_from_end": False, "include_source_urls": False, "correlator": tracer}
    pending = poller.poll(0, **kwargs)
    (closed,) = pending.spans
    log_start, log_stop = pending.records
    assert closed.span_id == log_start.span_id == log_stop.span_id
    # Only the first log request was ACKed. Changing the durable cursor does
    # not replace the pending batch, redo the read, or reopen the channel.
    assert poller.poll(pending.cursor_after(1), **kwargs) is poller.peek() is pending
    assert pages == [500] and tracer.flush() == ()
    poller.ack(pending)
    duplicate = poller.poll(0, **kwargs)  # Simulate a lost save, still in this generation.
    assert duplicate.spans == () and tracer.flush() == ()
    assert duplicate.records[0].span_id == closed.span_id
    assert duplicate.cursor_after(2) == 2


def test_traces_only_event_batch_and_pinned_dvr_and_refresh_details(monkeypatch):
    _install_orm(
        monkeypatch,
        [
            _row(
                7,
                "m3u_refresh",
                account_name="Example playlist",
                elapsed_time=4.25,
                total_processed=10,
            ),
            _row(
                9,
                "recording_end",
                recording_id=12,
                outcome="failed",
                bytes_written=23,
                failure_reason="remux_failed",
                interrupted_reason="CANARY_DVR_ERROR",
                file_path="CANARY_PATH",
            ),
        ],
    )
    poller = SystemEventPoller()
    batch = poller.poll(
        0,
        start_from_end=False,
        include_source_urls=False,
        enable_logs=False,
        correlator=TraceCorrelator("example-instance"),
    )
    assert batch.records == () and batch.cursor_after(0) == 9
    refresh, recording = batch.spans
    assert refresh.end_time_unix_nano - refresh.start_time_unix_nano == 4_250_000_000
    assert dict(refresh.attributes)["dispatcharr.m3u.streams.processed"] == 10
    assert dict(recording.attributes)["dispatcharr.recording.bytes_written"] == 23
    assert dict(recording.attributes)["dispatcharr.event.reason"] == "remux_failed"
    assert recording.status_code == 2
    assert b"CANARY" not in encode_traces_request((), batch.spans)
