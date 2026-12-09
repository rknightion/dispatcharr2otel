"""Read optional, versioned Redis snapshots without exposing payload diagnostics."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from .. import _semconv as sem
from .._dispatcharr import RedisClient
from ..otlp import Attributes
from . import MetricBuffer, integer, mapping, number, text

_PACKET_KEY = "packet_slapper:prometheus:latest"
_USAGE_KEY = "stream_usage:prometheus:latest"
_PERIODS = (
    sem.VALUE_DISPATCHARR_USAGE_PERIOD_HOUR,
    sem.VALUE_DISPATCHARR_USAGE_PERIOD_TODAY,
    sem.VALUE_DISPATCHARR_USAGE_PERIOD_WEEK,
    sem.VALUE_DISPATCHARR_USAGE_PERIOD_MONTH,
)


def _snapshot(redis: RedisClient | None, key: str) -> Mapping[str, Any]:
    if redis is None:
        return {}
    try:
        raw = redis.get(key)
        if isinstance(raw, (str, bytes)) and 0 < len(raw) <= 65_536:
            return mapping(json.loads(raw))
    except Exception:  # noqa: BLE001 - producer/Redis errors must not log private payloads.
        return {}
    return {}


def _timestamp(raw: object) -> int | None:
    value = number(raw)
    return integer(int(value)) if value is not None and value >= 0 else None


def collect_packet_slapper(out: MetricBuffer, redis: RedisClient | None) -> None:
    state = _snapshot(redis, _PACKET_KEY)
    for field, metric in (
        ("last_attempt_timestamp_seconds", sem.METRIC_DISPATCHARR_SPEEDTEST_LAST_ATTEMPT_TIME),
        ("last_success_timestamp_seconds", sem.METRIC_DISPATCHARR_SPEEDTEST_LAST_SUCCESS_TIME),
        ("last_skip_timestamp_seconds", sem.METRIC_DISPATCHARR_SPEEDTEST_LAST_SKIP_TIME),
    ):
        out.add(metric, "s", _timestamp(state.get(field)))
    success = state.get("last_attempt_success")
    if isinstance(success, bool) or (type(success) is int and success in (0, 1)):
        out.add(sem.METRIC_DISPATCHARR_SPEEDTEST_LAST_ATTEMPT_SUCCESS, "{success}", int(success))
    result = mapping(state.get("result"))
    for metric, unit, attribute, field, kind, scale in (
        (
            sem.METRIC_DISPATCHARR_SPEEDTEST_BANDWIDTH,
            "bit/s",
            sem.ATTR_DISPATCHARR_SPEEDTEST_DIRECTION,
            "download_mbps",
            sem.VALUE_DISPATCHARR_SPEEDTEST_DIRECTION_DOWNLOAD,
            1_000_000.0,
        ),
        (
            sem.METRIC_DISPATCHARR_SPEEDTEST_BANDWIDTH,
            "bit/s",
            sem.ATTR_DISPATCHARR_SPEEDTEST_DIRECTION,
            "upload_mbps",
            sem.VALUE_DISPATCHARR_SPEEDTEST_DIRECTION_UPLOAD,
            1_000_000.0,
        ),
        (
            sem.METRIC_DISPATCHARR_SPEEDTEST_LATENCY,
            "s",
            sem.ATTR_DISPATCHARR_SPEEDTEST_LATENCY_KIND,
            "latency_ms",
            sem.VALUE_DISPATCHARR_SPEEDTEST_LATENCY_KIND_PING,
            0.001,
        ),
        (
            sem.METRIC_DISPATCHARR_SPEEDTEST_LATENCY,
            "s",
            sem.ATTR_DISPATCHARR_SPEEDTEST_LATENCY_KIND,
            "jitter_ms",
            sem.VALUE_DISPATCHARR_SPEEDTEST_LATENCY_KIND_JITTER,
            0.001,
        ),
        *(
            (
                sem.METRIC_DISPATCHARR_SPEEDTEST_LATENCY,
                "s",
                sem.ATTR_DISPATCHARR_SPEEDTEST_LATENCY_KIND,
                field,
                kind,
                0.001,
            )
            for field, kind in (
                (
                    "download_latency_ms",
                    sem.VALUE_DISPATCHARR_SPEEDTEST_LATENCY_KIND_DOWNLOAD_LOADED,
                ),
                ("upload_latency_ms", sem.VALUE_DISPATCHARR_SPEEDTEST_LATENCY_KIND_UPLOAD_LOADED),
                ("bufferbloat_ms", sem.VALUE_DISPATCHARR_SPEEDTEST_LATENCY_KIND_BUFFERBLOAT),
            )
        ),
    ):
        value = number(result.get(field))
        if value is not None and value >= 0:
            out.add(metric, unit, value * scale, ((attribute, kind),))
    loss = number(result.get("packet_loss"))
    if loss is not None and 0 <= loss <= 100:
        # Ookla reports a percentage; the registry unit "1" is a fraction.
        out.add(sem.METRIC_DISPATCHARR_SPEEDTEST_PACKET_LOSS, "1", loss / 100)
    attrs: Attributes = tuple(
        (attribute, label)
        for field, attribute in (
            ("server_name", sem.ATTR_DISPATCHARR_SPEEDTEST_SERVER_NAME),
            ("server_country", sem.ATTR_DISPATCHARR_SPEEDTEST_SERVER_COUNTRY),
            ("isp", sem.ATTR_DISPATCHARR_SPEEDTEST_ISP),
            ("bufferbloat_grade", sem.ATTR_DISPATCHARR_SPEEDTEST_BUFFERBLOAT_GRADE),
        )
        if (label := text(result.get(field)))
    )
    if isinstance(vpn := result.get("via_vpn"), bool):
        attrs = (*attrs, (sem.ATTR_DISPATCHARR_SPEEDTEST_VIA_VPN, vpn))
    if attrs:
        out.add(sem.METRIC_DISPATCHARR_SPEEDTEST_SERVER_INFO, "{info}", 1, attrs)


def _bytes(raw: object) -> int | None:
    return integer(raw) if isinstance(raw, int) else None


def _usage_entries(raw: object, field: str) -> list[tuple[str, int]] | None:
    if not isinstance(raw, list) or len(raw) > 101:
        return None
    entries = []
    for item in raw:
        row = mapping(item)
        label = text(row.get(field))
        value = _bytes(row.get("bytes"))
        if not label or value is None:
            return None
        entries.append((label, value))
    return entries


def collect_stream_usage(out: MetricBuffer, redis: RedisClient | None) -> None:
    state = _snapshot(redis, _USAGE_KEY)
    version = state.get("v")
    timestamp = _timestamp(state.get("last_poll"))
    if type(version) is not int or version != 1 or timestamp is None:
        return
    totals, periods, users, channels = (
        state.get(field) for field in ("totals", "periods", "users", "channels")
    )
    if not all(isinstance(group, dict) for group in (totals, periods, users, channels)):
        return
    # Validate the whole v1 snapshot before exposing any part of its cumulative counters.
    transfers: list[
        tuple[Attributes, int, list[tuple[str, int]], list[tuple[str, int]], list[tuple[str, int]]]
    ] = []
    for wire, direction in (("in", "receive"), ("out", "transmit")):
        attrs: Attributes = ((sem.ATTR_NETWORK_IO_DIRECTION, direction),)
        total = _bytes(mapping(totals).get(wire))
        user_rows = _usage_entries(mapping(users).get(wire, []), "username")
        channel_rows = _usage_entries(mapping(channels).get(wire, []), "channel")
        if total is None or user_rows is None or channel_rows is None:
            return
        period_rows = []
        for period in _PERIODS:
            value = _bytes(mapping(mapping(periods).get(period)).get(wire))
            if value is None:
                return
            period_rows.append((period, value))
        transfers.append((attrs, total, user_rows, channel_rows, period_rows))
    for attrs, total, user_rows, channel_rows, period_rows in transfers:
        out.add(sem.METRIC_DISPATCHARR_USAGE_TRANSFER, "By", total, attrs, monotonic=True)
        for label, value in user_rows:
            out.add(
                sem.METRIC_DISPATCHARR_USAGE_USER_TRANSFER,
                "By",
                value,
                (*attrs, (sem.ATTR_USER_NAME, label)),
                monotonic=True,
                combine="sum",
            )
        for label, value in channel_rows:
            out.add(
                sem.METRIC_DISPATCHARR_USAGE_CHANNEL_TRANSFER,
                "By",
                value,
                (*attrs, (sem.ATTR_DISPATCHARR_CHANNEL_NAME, label)),
                monotonic=True,
                combine="sum",
            )
        for period, value in period_rows:
            out.add(
                sem.METRIC_DISPATCHARR_USAGE_PERIOD_TRANSFER,
                "By",
                value,
                (*attrs, (sem.ATTR_DISPATCHARR_USAGE_PERIOD, period)),
            )
    out.add(sem.METRIC_DISPATCHARR_USAGE_LAST_POLL_TIME, "s", timestamp)
