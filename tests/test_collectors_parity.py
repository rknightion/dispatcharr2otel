"""Exercise the full metrics snapshot against synthetic Dispatcharr source data."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

import pytest

from dispatcharr2otel import _dispatcharr, otlp
from dispatcharr2otel.collectors import read_batches
from dispatcharr2otel.config import RuntimeConfig
from dispatcharr2otel.identity import ClientIdentityResolver
from dispatcharr2otel.otlp import (
    ExportDropStats,
    ExporterStats,
    ExportItemStats,
    ExportOperationStats,
)
from dispatcharr2otel.signals import metrics
from tools.live_check_fixtures import FIELDS, Redis, Rows, count_related, model

_NOW = 2_000_000
_CHANNEL = UUID("00000000-0000-4000-8000-000000000001")
_CONTENT = UUID("00000000-0000-4000-8000-000000000002")
_SOURCE = "https://example.test/source-canary?token=synthetic-canary"
_LIVE_CLIENTS = f"live:channel:{_CHANNEL}:clients"
_LIVE_META = f"live:channel:{_CHANNEL}:metadata"
_VOD = "vod_persistent_connection:vod_123456789_2345"
_TS_ID = "timeshift-example-session"
_PACKET = "packet_slapper:prometheus:latest"
_USAGE = "stream_usage:prometheus:latest"


class _Redis:
    def __init__(self):
        self.depths = {"celery": 9, "plugins": 4, "dvr": 2}
        self.values = {
            "channel_stream:21": "15",
            "stream_profile:15": "4",
            "profile_connections:4": "3",
        }
        self.hashes = {
            _LIVE_META: {
                "init_time": str(_NOW - 100),
                "total_bytes": "1000",
                "ffmpeg_speed": "1.2x",
                "source_fps": "24",
                "video_bitrate": "2600",
                "ffmpeg_output_bitrate": "1500",
                "video_codec": "h264",
                "audio_codec": "aac",
                "resolution": "1280x720",
                "url": _SOURCE,
            },
            f"{_LIVE_CLIENTS}:example-one": {
                "ip_address": "192.0.2.8",
                "user_agent": "Mozilla TiviMate/1",
                "connected_at": str(_NOW - 40),
                "bytes_sent": "50",
                "avg_rate_KBps": "2",
                "current_rate_KBps": "3",
                "user_id": "7",
            },
            f"{_LIVE_CLIENTS}:example-two": {
                "ip_address": "192.0.2.9",
                "user_agent": "TiviMate/2",
                "connected_at": str(_NOW - 60),
                "bytes_sent": "80",
                "avg_rate_KBps": "4",
                "current_rate_KBps": "5",
                "user_id": "7",
            },
            f"{_LIVE_CLIENTS}:bad-row": ["malformed"],
            _VOD: {
                "active_streams": "2",
                "created_at": str(_NOW - 4),
                "bytes_sent": "150",
                "content_name": "Example Movie",
                "content_obj_type": "movie",
                "content_uuid": str(_CONTENT),
                "stream_url": _SOURCE,
                "final_url": _SOURCE,
                "client_ip": "192.0.2.10",
                "client_user_agent": "Plex/1",
                "user_id": "7",
            },
            "vod_persistent_connection:idle-session": {
                "active_streams": "0",
                "bytes_sent": "8000",
                "content_name": "Idle example",
            },
            "vod_persistent_connection:malformed-session": {
                "active_streams": "NaN",
                "content_name": _SOURCE,
            },
        }
        self.sets = {_LIVE_CLIENTS: {"example-one", "example-two", "bad-row"}}

    def scan(self, cursor, *, match, count):
        assert cursor == 0 and count > 0
        return 0, [
            key for key in (*self.values, *self.hashes, *self.sets, _VOD) if fnmatchcase(key, match)
        ]

    def hgetall(self, key):
        return self.hashes.get(key, {})

    def smembers(self, key):
        return self.sets.get(key, set())

    def get(self, key):
        return self.values.get(key)

    def llen(self, key):
        return self.depths[key]


@pytest.fixture
def runtime(monkeypatch):
    group = SimpleNamespace(name="Example Group")
    account = SimpleNamespace(
        id=1,
        name="Example Account",
        account_type="XC",
        is_active=True,
        status="success",
        streams=Rows([None, None, None]),
        server_url=_SOURCE,
    )
    profile = SimpleNamespace(
        id=4,
        name="Example Profile",
        m3u_account=account,
        max_streams=4,
        custom_properties={"user_info": {"exp_date": str(_NOW + 129600)}},
    )
    channel = SimpleNamespace(
        id=21,
        uuid=_CHANNEL,
        name="Example Channel",
        channel_number=12.5,
        streams=Rows([None, None]),
        channel_group=group,
        catchup_days=3,
    )
    then = datetime.fromtimestamp(_NOW - 500, UTC)
    models = SimpleNamespace(
        M3UAccount=model(account),
        M3UAccountProfile=model(profile),
        Channel=model(channel),
        ChannelGroup=model(group),
        ChannelStream=model(
            SimpleNamespace(channel_id=21, stream_id=15, order=1),
            SimpleNamespace(channel_id=21, stream_id=14, order=0),
        ),
        EPGSource=model(
            SimpleNamespace(
                name="Example EPG",
                source_type="xmltv",
                status="idle",
                is_active=False,
                priority=8,
                url=_SOURCE,
            )
        ),
        User=model(
            SimpleNamespace(
                id=7,
                username="viewer-example",
                user_level=1,
                date_joined=then,
                stream_limit=5,
                is_active=True,
            )
        ),
        PluginConfig=model(SimpleNamespace(key="example-plugin", version="1.2.3", enabled=True)),
        PluginRepo=model(SimpleNamespace(name="Example Repo", last_fetched=then, url=_SOURCE)),
        Movie=model(
            SimpleNamespace(
                uuid=_CONTENT,
                custom_properties={
                    "video": {"codec_name": "hevc", "width": 1920, "height": 1080},
                    "audio": {"codec_name": "aac"},
                },
            )
        ),
        Episode=model(),
    )
    cleanup = []
    redis = _Redis()
    # The runtime helper copies upstream bytes onto each connection to the session.
    catchup = {
        "session_id": _TS_ID,
        "channel_id": 21,
        "programme_start": "omitted-programme-title-canary",
        "video_codec": "h264",
        "audio_codec": "aac",
        "resolution": "1280x720",
        "source_fps": 25.0,
        "connections": [
            {
                "client_id": "catchup-one",
                "bytes_streamed": 500,
                "avg_bitrate_kbps": 10.0,
                "duration": 10.0,
                "m3u_profile_id": 4,
                "ip_address": "192.0.2.20",
                "user_agent": "Kodi",
                "username": "viewer-example",
            },
            None,
            {
                "client_id": "catchup-two",
                "bytes_streamed": 500,
                "avg_bitrate_kbps": 10.0,
                "duration": 20.0,
                "m3u_profile_id": 4,
                "ip_address": "192.0.2.21",
                "user_agent": "Kodi",
                "username": "viewer-example",
            },
        ],
    }
    monkeypatch.setattr(metrics.time, "time_ns", lambda: _NOW * 1_000_000_000)
    monkeypatch.setattr(_dispatcharr, "load_models", lambda: models)
    monkeypatch.setattr(_dispatcharr, "count_related", count_related)
    monkeypatch.setattr(_dispatcharr, "close_old_connections", lambda: cleanup.append(True))
    monkeypatch.setattr(_dispatcharr, "dispatcharr_version", lambda: "0.34.1")
    monkeypatch.setattr(_dispatcharr, "get_redis_client", lambda: redis)
    monkeypatch.setattr(
        _dispatcharr, "load_channel_metadata", lambda: _dispatcharr.ProxyMetadata("live", FIELDS)
    )
    monkeypatch.setattr(
        _dispatcharr, "build_timeshift_stats_data", lambda _: {"timeshift_sessions": [catchup]}
    )
    return models, redis, cleanup


def _collect(config=None, stats=None, stop=None, collectors=None):
    collected = metrics.collect_metrics(
        config or RuntimeConfig(),
        ClientIdentityResolver(),
        stats or ExporterStats(5),
        stop or Event(),
        collectors or metrics.CollectorStats(),
    )
    indexed = {series.name.removeprefix("dispatcharr."): series for series in collected}
    assert len(indexed) == len(collected)
    for series in collected:
        attrs = [point.attributes for point in series.datapoints]
        assert len(set(attrs)) == len(attrs)
        assert all(tuple(sorted(attr)) == attr for attr in attrs)
    return indexed


def _values(series, name, **labels):
    return [
        dp.value
        for dp in series[name].datapoints
        if all(dict(dp.attributes).get(key) == value for key, value in labels.items())
    ]


def test_oversized_log_is_counted_once_per_export_operation(runtime, monkeypatch):
    def forbid_http(*args, **kwargs):
        pytest.fail("Neither the oversized record nor its unsent suffix should reach HTTP")

    monkeypatch.setattr(otlp, "MAX_PROTOBUF_BYTES", 512)
    monkeypatch.setattr(otlp.request, "build_opener", forbid_http)
    exporter = otlp.OtlpHttpExporter(RuntimeConfig(otlp_endpoint="https://receiver.example"))
    small = otlp.LogRecordData(20, 9, "INFO", "synthetic log", ())
    records = [replace(small, body="a" * 1024), small]
    stop = Event()
    acknowledged: list[int] = []

    for count in (1, 2):
        assert not exporter.export_logs(records, stop, on_chunk_ack=acknowledged.append)
        assert acknowledged == []
        emitted = _collect(stats=exporter.stats_snapshot())
        assert [
            (dict(point.attributes).get("error.type"), point.value)
            for metric in emitted.values()
            if metric.name == "otel.sdk.exporter.log.exported"
            for point in metric.datapoints
        ] == [("oversized", count)]


def test_inventory_counts_connection_pool_label_types_and_queues(runtime):
    _, _, cleanup = runtime
    result = _collect(RuntimeConfig(include_channel_info=True, include_user_stats=True))
    plain = {
        name: _values(result, name)
        for name in (
            "channel.count",
            "channel.group.count",
            "channel.sources",
            "channel.catchup_window",
            "m3u.account.streams",
            "m3u.profile.connections",
            "m3u.profile.connections.limit",
            "m3u.profile.connections.utilization",
            "m3u.profile.expiry",
            "epg.source.priority",
            "user.active_streams",
            "user.joined_time",
            "user.stream_limit",
            "plugin.repo.count",
            "plugin.repo.last_fetch_time",
        )
    }
    assert plain == {
        "channel.count": [1],
        "channel.group.count": [1],
        "channel.sources": [2],
        "channel.catchup_window": [3],
        "m3u.account.streams": [3],
        "m3u.profile.connections": [3],
        "m3u.profile.connections.limit": [4],
        "m3u.profile.connections.utilization": [0.75],
        "m3u.profile.expiry": [1.5],
        "epg.source.priority": [8],
        "user.active_streams": [3],
        "user.joined_time": [_NOW - 500],
        "user.stream_limit": [5],
        "plugin.repo.count": [1],
        "plugin.repo.last_fetch_time": [_NOW - 500],
    }
    assert _values(
        result, "m3u.account.count", **{"dispatcharr.m3u.account.status": "success"}
    ) == [1]
    assert _values(
        result, "m3u.account.status", **{"dispatcharr.m3u.account.name": "Example Account"}
    ) == [1]
    assert _values(result, "epg.source.count", **{"dispatcharr.epg.source.status": "disabled"}) == [
        1
    ]
    assert _values(
        result, "epg.source.status", **{"dispatcharr.epg.source.name": "Example EPG"}
    ) == [1]
    assert _values(result, "user.info", **{"user.id": "7", "dispatcharr.user.level": 1}) == [1]
    assert _values(result, "plugin.count", **{"dispatcharr.plugin.enabled": True}) == [1]
    assert _values(result, "plugin.info", **{"dispatcharr.plugin.version": "1.2.3"}) == [1]
    assert [dict(point.attributes) for point in result["channel.sources"].datapoints] == [
        {
            "dispatcharr.channel.group": "Example Group",
            "dispatcharr.channel.name": "Example Channel",
            "dispatcharr.channel.number": 12.5,
        }
    ]
    assert {
        dict(dp.attributes)["messaging.destination.name"]: dp.value
        for dp in result["celery.queue.depth"].datapoints
    } == {"celery": 9, "plugins": 4, "dvr": 2}
    assert result["celery.queue.depth"].kind == "gauge"
    assert cleanup
    assert _SOURCE not in repr(result)
    assert "server.address" not in repr(result)
    exposed = _collect(RuntimeConfig(include_source_urls=True))
    assert _values(exposed, "m3u.account.status", **{"server.address": "example.test"}) == [1]
    assert "source-canary" not in repr(exposed)
    assert "synthetic-canary" not in repr(exposed)


def test_metrics_orm_queries_do_not_scale(runtime):
    models, redis, _ = runtime
    (group,) = models.ChannelGroup.objects
    queries = Counter()

    def queryset(source, rows):
        return Rows(rows, on_query=lambda: queries.update((source,)))

    def collect(size):
        accounts, profiles, users, channels, links, movies, episodes = [], [], [], [], [], [], []
        redis.sets, redis.hashes, redis.values = {}, {}, {}
        for i in range(1, size + 1):
            account = SimpleNamespace(
                id=i,
                name=f"Account {i}",
                account_type="STD",
                is_active=True,
                status="success",
                streams=queryset("AccountStreams", [None] * (i - 1)),
            )
            accounts.append(account)
            profiles.append(
                SimpleNamespace(id=i, name=f"Profile {i}", m3u_account=account, max_streams=3)
            )
            users.append(SimpleNamespace(id=i, username=f"Viewer {i}"))
            channel = UUID(int=i)
            channels.append(
                SimpleNamespace(
                    id=i,
                    uuid=channel,
                    name=f"Channel {i}",
                    channel_number=i,
                    channel_group=group,
                    streams=queryset("ChannelStreams", [None, None]),
                )
            )
            links.extend(
                SimpleNamespace(channel_id=i, stream_id=10 * i + order, order=order)
                for order in (1, 0)
            )
            redis.values[f"channel_stream:{i}"] = str(10 * i + 1)
            redis.values[f"stream_profile:{10 * i + 1}"] = str(i)
            clients = f"live:channel:{channel}:clients"
            redis.sets[clients] = {"viewer"}
            redis.hashes[f"{clients}:viewer"] = {"user_id": str(i), "bytes_sent": "5"}
            for kind, codec, catalog in (("movie", "hevc", movies), ("episode", "h264", episodes)):
                catalog.append(
                    SimpleNamespace(
                        uuid=channel, custom_properties={"video": {"codec_name": codec}}
                    )
                )
                redis.hashes[f"vod_persistent_connection:{kind}-{i}"] = {
                    "active_streams": "1",
                    "content_obj_type": kind,
                    "content_uuid": str(channel),
                    "content_name": f"{kind} {i}",
                    "m3u_profile_id": str(i),
                    "user_id": str(i),
                }
        for source, rows in (
            ("M3UAccount", accounts),
            ("M3UAccountProfile", profiles),
            ("User", users),
            ("Channel", channels),
            ("ChannelStream", links),
            ("Movie", movies),
            ("Episode", episodes),
        ):
            setattr(models, source, SimpleNamespace(objects=queryset(source, rows)))
        queries.clear()
        stats = metrics.CollectorStats()
        result = _collect(collectors=stats)
        assert not stats.errors
        assert _values(result, "stream.active", **{"dispatcharr.stream.type": "live"}) == [size]
        assert _values(result, "stream.active", **{"dispatcharr.stream.type": "vod"}) == [size * 2]
        for i in range(1, size + 1):
            assert _values(
                result, "m3u.account.streams", **{"dispatcharr.m3u.account.name": f"Account {i}"}
            ) == [i - 1]
            live = {"dispatcharr.stream.type": "live", "dispatcharr.channel.number": float(i)}
            profile = {"dispatcharr.m3u.profile.name": f"Profile {i}"}
            assert _values(result, "stream.available", **live, **profile) == [2]
            assert _values(result, "stream.failover_index", **live, **profile) == [1]
            assert _values(result, "client.info", **live, **{"user.name": f"Viewer {i}"}) == [1]
            for kind, codec in (("movie", "hevc"), ("episode", "h264")):
                assert _values(
                    result,
                    "stream.metadata.info",
                    **profile,
                    **{
                        "dispatcharr.channel.name": f"{kind} {i}",
                        "dispatcharr.stream.codec.video": codec,
                    },
                ) == [1]
        return queries.copy()

    small = collect(4)
    large = collect(8)
    assert large == small, f"ORM query count grew with fixture size: {small} -> {large}"


def test_proxy_collision_and_disconnect_are_gauges(runtime):
    _, redis, _ = runtime
    config = RuntimeConfig(
        include_client_ip=False,
        client_device_map={"192.0.2.8": "Example TV", "192.0.2.9": "Example TV"},
    )
    result = _collect(config)
    live = {"dispatcharr.stream.type": "live", "dispatcharr.channel.number": 12.5}
    transfer = result["client.transfer"]
    assert (transfer.kind, transfer.unit, transfer.is_monotonic) == ("gauge", "By", False)
    assert _values(result, "client.transfer", **live) == [130]
    assert _values(result, "client.active", **live) == [2]
    assert _values(result, "client.connection.duration", **live) == [60.0]
    assert _values(result, "client.info", **live, **{"user.name": "viewer-example"}) == [1]
    assert _values(result, "client.transfer.rate", **live, **{"dispatcharr.rate.kind": "avg"}) == [
        49152.0
    ]
    assert _values(
        result, "client.transfer.rate", **live, **{"dispatcharr.rate.kind": "current"}
    ) == [65536.0]
    assert _values(result, "stream.clients", **live) == [2]
    assert _values(result, "stream.available", **live) == [2]
    assert _values(result, "stream.failover_index", **live) == [1]
    assert _values(result, "stream.uptime", **live) == [100.0]
    assert _values(result, "stream.transfer", **live) == [1000]
    assert result["stream.transfer"].kind == "gauge"
    assert _values(result, "stream.fps", **live) == [24.0]
    assert _values(result, "stream.buffering_speed", **live) == [1.2]
    assert {
        dict(dp.attributes)["dispatcharr.stream.bitrate.kind"]: dp.value
        for dp in result["stream.bitrate"].datapoints
        if dict(dp.attributes)["dispatcharr.stream.type"] == "live"
    } == {"video": 2_600_000.0, "transcode": 1_500_000.0, "avg": 80.0, "current": 65536.0}
    redis.sets[_LIVE_CLIENTS].remove("example-two")
    redis.hashes[_LIVE_META]["total_bytes"] = "17"
    after = _collect(config)
    assert after["client.transfer"].kind == after["stream.transfer"].kind == "gauge"
    assert _values(after, "client.transfer", **live) == [50]
    assert _values(after, "client.connection.duration", **live) == [40.0]
    assert _values(after, "stream.transfer", **live) == [17]


def test_proxy_vod_timeshift_and_registry_mode_dimensions(runtime):
    result = _collect()
    for kind in ("live", "vod", "timeshift"):
        assert _values(result, "stream.active", **{"dispatcharr.stream.type": kind}) == [1]
    vod = {"dispatcharr.stream.type": "vod"}
    timeshift = {"dispatcharr.stream.type": "timeshift", "dispatcharr.channel.number": 12.5}
    assert _values(result, "stream.clients", **vod) == [2]
    assert _values(result, "client.active", **vod) == [1]
    assert _values(result, "client.transfer", **vod) == [150]
    assert _values(
        result,
        "stream.metadata.info",
        **vod,
        **{
            "dispatcharr.stream.codec.audio": "aac",
            "dispatcharr.stream.codec.video": "hevc",
            "dispatcharr.stream.resolution": "1920x1080",
        },
    ) == [1]
    assert _values(result, "stream.transfer", **timeshift) == [500]
    assert _values(result, "stream.clients", **timeshift) == [2]
    assert _values(result, "stream.uptime", **timeshift) == [20.0]
    assert _values(result, "client.transfer", **timeshift) == [500, 500]
    for canary in (
        _SOURCE,
        "omitted-programme-title-canary",
        "123456789",
        _TS_ID,
        "example-one",
        "dispatcharr.client.id",
        "idle-session",
        "user_agent.original",
    ):
        assert canary not in repr(result)
    assert _values(result, "client.transfer", **vod, **{"client.address": "192.0.2.10"}) == [150]
    assert (
        _values(result, "client.transfer", **vod, **{"dispatcharr.channel.number": 123456789.0})
        == []
    )

    aggregate = _collect(RuntimeConfig(client_identity_mode="channel_aggregate"))
    assert _values(aggregate, "client.transfer", **timeshift) == [1000]
    for name in (
        "client.active",
        "client.info",
        "client.connection.duration",
        "client.transfer",
        "client.transfer.rate",
    ):
        for dp in aggregate[name].datapoints:
            keys = set(dict(dp.attributes))
            allowed = {"dispatcharr.channel.number", "dispatcharr.stream.type"}
            if name == "client.transfer.rate":
                allowed.add("dispatcharr.rate.kind")
            assert keys <= allowed
    full = _collect(RuntimeConfig(client_identity_mode="full_client_id"))
    assert _values(
        full,
        "client.transfer",
        **vod,
        **{"dispatcharr.client.id": _VOD.removeprefix("vod_persistent_connection:")},
    ) == [150]
    assert all(
        "dispatcharr.client.id" not in dict(dp.attributes)
        for dp in full["client.info"].datapoints + full["client.active"].datapoints
    )


def test_ondemand_clients_omit_unmeasured_current_transfer_rate(runtime):
    result = _collect()
    live = {"dispatcharr.stream.type": "live", "dispatcharr.channel.number": 12.5}
    vod = {"dispatcharr.stream.type": "vod"}
    timeshift = {"dispatcharr.stream.type": "timeshift", "dispatcharr.channel.number": 12.5}
    assert sorted(
        _values(result, "client.transfer.rate", **live, **{"dispatcharr.rate.kind": "avg"})
    ) == [16384.0, 32768.0]
    assert sorted(
        _values(result, "client.transfer.rate", **live, **{"dispatcharr.rate.kind": "current"})
    ) == [24576.0, 40960.0]
    assert _values(result, "client.transfer.rate", **vod, **{"dispatcharr.rate.kind": "avg"}) == [
        300.0
    ]
    assert (
        _values(result, "client.transfer.rate", **vod, **{"dispatcharr.rate.kind": "current"}) == []
    )
    assert _values(
        result, "client.transfer.rate", **timeshift, **{"dispatcharr.rate.kind": "avg"}
    ) == [10_000.0, 10_000.0]
    assert (
        _values(result, "client.transfer.rate", **timeshift, **{"dispatcharr.rate.kind": "current"})
        == []
    )


def test_optional_snapshots_and_exporter_start_times(runtime, caplog):
    _, redis, _ = runtime
    config = RuntimeConfig(
        include_integration_packet_slapper=True, include_integration_stream_usage=True
    )
    assert not any(name.startswith(("speedtest.", "usage.")) for name in _collect(config))
    redis.values[_PACKET] = json.dumps(
        {
            "last_attempt_timestamp_seconds": 20.25,
            "last_attempt_success": True,
            "last_success_timestamp_seconds": 17,
            "last_skip_timestamp_seconds": 15,
            "result": {
                "download_mbps": 44,
                "upload_mbps": 12.5,
                "latency_ms": 19,
                "jitter_ms": 3,
                "server_name": "Example Server",
                "server_country": "ZZ",
                "isp": "Example ISP",
                "server_host": _SOURCE,
                "packet_loss": 9,
                "download_latency_ms": 30,
                "upload_latency_ms": 25,
                "bufferbloat_ms": 11,
                "bufferbloat_grade": "B",
                "via_vpn": True,
            },
        }
    )
    usage = {
        "v": 1,
        "last_poll": 22.5,
        "totals": {"in": 51, "out": 42},
        "periods": {
            period: {"in": n, "out": n + 1}
            for n, period in enumerate(("hour", "today", "week", "month"), 1)
        },
        "users": {"in": [{"username": "viewer-example", "bytes": 4}]},
        "channels": {"out": [{"channel": "Example Channel", "bytes": 12}]},
    }
    redis.values[_USAGE] = json.dumps(usage)
    stats = ExporterStats(
        123,
        (ExportOperationStats("logs", "", (7, 0), 0.2),),
        (ExportDropStats("traces", "timeout", 11), ExportDropStats("traces", "redis_overflow", 2)),
        (ExportItemStats("logs", 5),),
    )
    result = _collect(config, stats)
    assert not any(name.startswith(("speedtest.", "usage.")) for name in _collect())
    assert _values(result, "speedtest.last_attempt_time") == [20]
    assert _values(result, "speedtest.last_attempt_success") == [1]
    assert _values(result, "speedtest.last_success_time") == [17]
    assert _values(result, "speedtest.last_skip_time") == [15]
    assert _values(
        result, "speedtest.bandwidth", **{"dispatcharr.speedtest.direction": "upload"}
    ) == [12_500_000.0]
    assert _values(
        result, "speedtest.latency", **{"dispatcharr.speedtest.latency.kind": "jitter"}
    ) == [0.003]
    assert _values(
        result, "speedtest.server.info", **{"dispatcharr.speedtest.isp": "Example ISP"}
    ) == [1]
    for kind, seconds in (
        ("download_loaded", 0.03),
        ("upload_loaded", 0.025),
        ("bufferbloat", 0.011),
    ):
        assert _values(
            result, "speedtest.latency", **{"dispatcharr.speedtest.latency.kind": kind}
        ) == [pytest.approx(seconds)]
    assert _values(result, "speedtest.packet_loss") == [pytest.approx(0.09)]
    assert _values(
        result,
        "speedtest.server.info",
        **{"dispatcharr.speedtest.bufferbloat.grade": "B", "dispatcharr.speedtest.via_vpn": True},
    ) == [1]
    assert _SOURCE not in repr(result)
    for name, value in (
        ("usage.transfer", 51),
        ("usage.user.transfer", 4),
        ("usage.channel.transfer", 12),
    ):
        series = result[name]
        assert (series.kind, series.unit, series.is_monotonic) == ("sum", "By", True)
        assert all(dp.start_time_unix_nano == 0 for dp in series.datapoints)
        assert value in _values(result, name)
    assert _values(
        result,
        "usage.period.transfer",
        **{"dispatcharr.usage.period": "week", "network.io.direction": "transmit"},
    ) == [4]
    assert result["usage.period.transfer"].kind == "gauge"
    assert _values(result, "usage.last_poll_time") == [22]
    (sent,) = result["otel.sdk.exporter.operation.duration"].datapoints
    assert (sent.value, sent.bucket_counts, sent.start_time_unix_nano) == (0.2, (7, 0), 123)
    assert dict(sent.attributes) == {
        "otel.component.name": "otlp_http_log_exporter/0",
        "otel.component.type": "otlp_http_log_exporter",
    }
    for name, expected, error_type in (
        ("otel.sdk.exporter.log.exported", 5, None),
        ("otel.sdk.exporter.span.exported", 11, "timeout"),
        ("otel.export.dropped", 2, None),
    ):
        series = result[name]
        assert series.kind == "sum" and series.is_monotonic
        assert [(dp.value, dp.start_time_unix_nano) for dp in series.datapoints] == [
            (expected, 123)
        ]
        assert dict(series.datapoints[0].attributes).get("error.type") == error_type
    assert _values(result, "instance.info", **{"service.version": "0.34.1"}) == [1]
    assert _values(
        result,
        "io.m7kni.exporter.collector.duration",
        **{"io.m7kni.exporter.collector.name": "packet_slapper"},
    )
    for bad in (
        "{",
        "[]",
        json.dumps({**usage, "periods": {"hour": []}}),
        json.dumps({**usage, "last_poll": float("nan")}),
        json.dumps({**usage, "totals": {"in": True, "out": 2}}),
    ):
        redis.values[_PACKET] = "{" + _SOURCE
        redis.values[_USAGE] = bad
        assert not any(name.startswith(("speedtest.", "usage.")) for name in _collect(config))
    assert not caplog.records


def test_collector_failures_cleanup_and_keep_siblings(runtime, monkeypatch, caplog):
    models, redis, cleanup = runtime

    class BrokenAccounts:
        def exclude(self, **_):
            raise RuntimeError(_SOURCE)

    def broken_proxy(*_):
        raise RuntimeError(_SOURCE)

    models.M3UAccount.objects = BrokenAccounts()
    monkeypatch.setattr(_dispatcharr, "load_channel_metadata", broken_proxy)
    redis.values[_PACKET] = '{"last_attempt_success":false}'
    result = _collect(RuntimeConfig(include_integration_packet_slapper=True))
    assert "m3u.account.streams" not in result
    assert _values(result, "m3u.profile.connections") == [3]
    assert len(cleanup) == 8  # Five inventory and all three proxy model contexts.
    assert _values(result, "stream.active", **{"dispatcharr.stream.type": "vod"}) == [1]
    assert _values(result, "stream.active", **{"dispatcharr.stream.type": "timeshift"}) == [1]
    assert _values(result, "epg.source.priority") == [8]
    assert _values(result, "speedtest.last_attempt_success") == [0]
    assert "m3u_accounts" in caplog.text and "live" in caplog.text
    assert _SOURCE not in caplog.text


def test_collector_history_reports_success_failure_and_duration(runtime, monkeypatch):
    models, redis, _ = runtime
    success = "io.m7kni.exporter.collector.last_success.timestamp"
    duration = "io.m7kni.exporter.collector.duration"
    errors = "io.m7kni.exporter.collector.errors"
    name = "io.m7kni.exporter.collector.name"
    accounts = models.M3UAccount.objects

    class BrokenAccounts:
        def exclude(self, **_):
            raise RuntimeError(_SOURCE)

    history = metrics.CollectorStats()
    models.M3UAccount.objects = BrokenAccounts()
    failed = _collect(collectors=history)
    # Never zero before the first success: the series is absent.
    assert not _values(failed, success, **{name: "m3u_accounts"})
    assert _values(failed, success, **{name: "channels"})[0] > 0
    assert _values(failed, errors, **{name: "m3u_accounts", "error.type": "RuntimeError"}) == [1]
    (point,) = [
        dp for dp in failed[duration].datapoints if dict(dp.attributes)[name] == "m3u_accounts"
    ]
    assert dict(point.attributes)["error.type"] == "RuntimeError"
    assert sum(point.bucket_counts) == 1
    assert _SOURCE not in repr(failed)

    models.M3UAccount.objects = accounts
    recovered = _collect(collectors=history)
    (finished,) = _values(recovered, success, **{name: "m3u_accounts"})
    assert finished > 0
    assert _values(recovered, errors, **{name: "m3u_accounts"}) == [1]
    assert [
        sum(dp.bucket_counts)
        for dp in recovered[duration].datapoints
        if dict(dp.attributes)[name] == "channels"
    ] == [2]

    models.M3UAccount.objects = BrokenAccounts()
    broken_again = _collect(collectors=history)
    assert _values(broken_again, success, **{name: "m3u_accounts"}) == [finished]
    assert _values(broken_again, errors, **{name: "m3u_accounts"}) == [2]

    # An unreadable Redis snapshot is a failed collection, not a success with no data.
    get = redis.get

    def broken_get(key):
        if key == _PACKET:
            raise ConnectionError(_SOURCE)
        return get(key)

    monkeypatch.setattr(redis, "get", broken_get)
    packet = _collect(RuntimeConfig(include_integration_packet_slapper=True), collectors=history)
    assert not _values(packet, success, **{name: "packet_slapper"})
    assert _values(packet, errors, **{name: "packet_slapper"}) == [1]


def test_user_collection_keeps_available_data_without_reporting_partial_success(
    runtime, monkeypatch, caplog
):
    models, redis, _ = runtime
    scan = redis.scan
    user_rows = models.User.objects
    elapsed = 0
    tick = 0

    def scan_page(cursor, *, match, count):
        nonlocal elapsed
        if match != "live:channel:*:clients:*":
            return scan(cursor, match=match, count=count)
        if cursor != 0:
            raise ConnectionError(_SOURCE)
        elapsed += 3
        next_cursor, keys = scan(cursor, match=match, count=count)
        return (17 if redis_state == "scan_error" else next_cursor), keys

    def client():
        if redis_state == "lookup_error":
            raise TimeoutError(_SOURCE)
        return None if redis_state == "missing" else redis

    def filter_users(**fields):
        nonlocal elapsed
        elapsed += 2
        if orm_fails:
            raise RuntimeError(_SOURCE)
        return user_rows.filter(**fields)

    monkeypatch.setattr(redis, "scan", scan_page)
    models.User.objects = SimpleNamespace(filter=filter_users, in_bulk=user_rows.in_bulk)
    monkeypatch.setattr(_dispatcharr, "get_redis_client", client)
    monkeypatch.setattr(
        metrics,
        "time",
        SimpleNamespace(time_ns=lambda: tick * 10**9, time=lambda: tick, monotonic=lambda: elapsed),
    )
    config = RuntimeConfig(include_user_stats=True)
    history = metrics.CollectorStats()
    user = {"user.name": "viewer-example"}
    orm_samples = {
        "user.info": ({**user, "user.id": "7", "dispatcharr.user.level": 1}, 1),
        "user.joined_time": (user, _NOW - 500),
        "user.stream_limit": (user, 5),
    }
    full_samples = {**orm_samples, "user.active_streams": (user, 3)}
    last_success = []
    durations = {}
    errors = {}
    collector = "io.m7kni.exporter.collector"
    label = f"{collector}.name"

    for tick, case in enumerate(
        (
            ("scan_error", False, "ConnectionError", 5, orm_samples),
            ("ok", False, None, 5, full_samples),
            ("ok", True, "RuntimeError", 5, {}),
            ("scan_error", True, "RuntimeError", 5, {}),  # No double count when both reads fail.
            ("missing", False, "ConnectionError", 2, orm_samples),
            ("lookup_error", False, "TimeoutError", 2, orm_samples),
            ("ok", False, None, 5, full_samples),
        ),
        start=1,
    ):
        redis_state, orm_fails, error, seconds, samples = case
        result = _collect(config, collectors=history)
        assert {
            name: (dict(point.attributes), point.value)
            for name, series in result.items()
            if name.startswith("user.")
            for point in series.datapoints
        } == samples
        if error is None:
            last_success = [tick]
        else:
            errors[error] = errors.get(error, 0) + 1
        assert _values(result, f"{collector}.last_success.timestamp", **{label: "users"}) == (
            last_success
        ), "Partial or failed user collection must not advance last success"
        assert {
            dict(point.attributes)["error.type"]: point.value
            for point in result[f"{collector}.errors"].datapoints
            if dict(point.attributes)[label] == "users"
        } == errors
        count, total = durations.get(error, (0, 0))
        durations[error] = count + 1, total + seconds
        assert {
            dict(point.attributes).get("error.type"): (sum(point.bucket_counts), point.value)
            for point in result[f"{collector}.duration"].datapoints
            if dict(point.attributes)[label] == "users"
        } == durations
    assert _SOURCE not in caplog.text


@pytest.mark.parametrize(
    ("cancel_on", "request_count"),
    [pytest.param(None, 6, id="complete"), ("empty-page", 1), ("nonempty-page", 2), ("hgetall", 3)],
)
def test_metrics_redis_scan_cancellation_at_page_boundaries(
    runtime, monkeypatch, cancel_on, request_count
):
    _, redis, _ = runtime
    stop = Event()
    first, second, missing = (f"{_LIVE_CLIENTS}:scan-{suffix}" for suffix in ("one", "two", "gone"))
    redis.hashes.update({first: {"user_id": "7"}, second: {"user_id": "7"}})
    pages = {0: (17, []), 17: (41, [first]), 41: (0, [first, second, missing])}
    requests = []
    scan = redis.scan
    hgetall = redis.hgetall

    def scan_page(cursor, *, match, count):
        if match != "live:channel:*:clients:*":
            return scan(cursor, match=match, count=count)
        requests.append(("scan", cursor))
        if (cursor, cancel_on) in ((0, "empty-page"), (17, "nonempty-page")):
            stop.set()
        return pages[cursor]

    def read_hash(key):
        if key in (first, second, missing):
            requests.append(("hgetall", key))
            if key == first and cancel_on == "hgetall":
                stop.set()
        return hgetall(key)

    monkeypatch.setattr(redis, "scan", scan_page)
    monkeypatch.setattr(redis, "hgetall", read_hash)
    result = _collect(RuntimeConfig(include_user_stats=True), stop=stop)
    expected = [
        ("scan", 0),
        ("scan", 17),
        ("hgetall", first),
        ("scan", 41),
        ("hgetall", second),
        ("hgetall", missing),
    ]
    assert stop.is_set() == (cancel_on is not None)
    assert requests == expected[:request_count], "Unexpected Redis requests across SCAN pages"
    if cancel_on is None:
        # Two unique live hashes and one active VOD hash. A vanished key adds nothing.
        assert _values(result, "user.active_streams", **{"user.name": "viewer-example"}) == [3]
    else:
        assert not any(name.startswith("user.") for name in result)


def test_metrics_disable_and_stop_avoid_collection(runtime):
    _, _, cleanup = runtime
    stop = Event()
    stop.set()
    assert _collect(stop=stop) == {}
    assert _collect(RuntimeConfig(enable_metrics=False)) == {}
    assert not cleanup
    result = _collect(RuntimeConfig(include_client_stats=False))
    assert _values(result, "channel.count") == [1]
    assert not any(name.startswith("client.") for name in result)


def test_legacy_proxy_prefix_uses_the_matching_redis_keys(runtime, monkeypatch):
    _, redis, _ = runtime
    metadata = _dispatcharr.load_channel_metadata()
    monkeypatch.setattr(
        _dispatcharr, "load_channel_metadata", lambda: replace(metadata, prefix="ts_proxy")
    )
    redis.hashes = {
        key.replace("live:channel:", "ts_proxy:channel:"): value
        for key, value in redis.hashes.items()
    }
    redis.sets = {
        key.replace("live:channel:", "ts_proxy:channel:"): value
        for key, value in redis.sets.items()
    }
    result = _collect()
    assert _values(result, "stream.transfer", **{"dispatcharr.stream.type": "live"}) == [1000]
    assert sorted(_values(result, "client.transfer", **{"dispatcharr.stream.type": "live"})) == [
        50,
        80,
    ]


@pytest.mark.parametrize(
    ("command", "replies"),
    [("get", ("3", "4")), ("hgetall", ({"count": "3"}, {"count": "4"}))],
)
def test_wire_redis_read_batches_matches_single_reads(command, replies):
    redis = Redis()
    expected = list(zip(("example-first", "example-second"), replies, strict=True))
    store = redis.values if command == "get" else redis.hashes
    store.update(expected)
    keys = [key for key, _ in expected]

    with patch.object(redis, "pipeline", wraps=redis.pipeline) as pipeline:
        ordinary = [
            pair for key in keys for pair in read_batches(redis, command, (key,), str, Event())
        ]
        assert ordinary == expected
        pipeline.assert_not_called()
        assert list(read_batches(redis, command, keys, str, Event())) == ordinary
        pipeline.assert_called_once_with(transaction=False)


class _ReplyError(RuntimeError):
    """A server error that redis-py can return in a pipeline result slot."""


class _RedisRoundTrips:
    def __init__(self, redis):
        self.redis = redis
        self.requests = []
        self.failures = {}
        self.before_request: Callable[[tuple[tuple[str, str], ...]], None] = lambda _: None

    def scan(self, cursor, *, match, count):
        self.requests.append((("scan", match),))
        return self.redis.scan(cursor, match=match, count=count)

    def __getattr__(self, command):
        method = getattr(self.redis, command)

        def direct(key):
            self._record(((command, key),))
            failure = self.failures.get(key)
            if failure is not None:
                raise failure
            return method(key)

        return direct

    def _record(self, commands):
        self.requests.append(commands)
        self.before_request(commands)

    @contextmanager
    def open_pipeline(self, *, transaction):
        assert transaction is False
        queued = []

        def execute(*, raise_on_error=True):
            self._record(tuple(queued))
            results = []
            for command, key in queued:
                failure = self.failures.get(key)
                if failure is None:
                    results.append(getattr(self.redis, command)(key))
                elif not raise_on_error and isinstance(failure, _ReplyError):
                    results.append(failure)
                else:
                    raise failure
            return results

        yield SimpleNamespace(
            get=lambda key: queued.append(("get", key)),
            hgetall=lambda key: queued.append(("hgetall", key)),
            execute=execute,
        )


def _dispatcharr_series(config, *, stop=None, collectors=None):
    return [
        (name, series)
        for name, series in _collect(config, stop=stop, collectors=collectors).items()
        if series.name.startswith("dispatcharr.")
    ]


@pytest.mark.parametrize("prefix", ["live", "ts_proxy"])
def test_metrics_redis_pipeline_reduces_round_trips(runtime, monkeypatch, prefix):
    models, redis, _ = runtime
    (profile,) = models.M3UAccountProfile.objects
    models.M3UAccountProfile = model(
        *(SimpleNamespace(**{**vars(profile), "id": i, "name": f"Profile {i}"}) for i in range(70))
    )
    redis.values.update({f"profile_connections:{i}": str(i % 4) for i in range(0, 70, 2)})
    redis.values["profile_connections:5"] = "invalid"
    client_keys = [f"viewer-{i:02}" for i in range(69, -1, -1)]
    redis.sets[_LIVE_CLIENTS].update(client_keys)
    for index, viewer in enumerate(client_keys):
        redis.hashes[f"{_LIVE_CLIENTS}:{viewer}"] = {"bytes_sent": str(index + 1), "user_id": "7"}
        redis.hashes[f"vod_persistent_connection:session-{viewer}"] = {
            "active_streams": "2",
            "content_name": f"Film {index}",
            "user_id": "7",
        }
    redis.hashes[f"{_LIVE_CLIENTS}:scan-only"] = {"user_id": "7"}
    redis.hashes[f"timeshift:channel:{_CHANNEL}:clients:catchup"] = {"user_id": "7"}
    redis.hashes = {
        key.replace("live:", f"{prefix}:", 1): value for key, value in redis.hashes.items()
    }
    redis.sets = {key.replace("live:", f"{prefix}:", 1): value for key, value in redis.sets.items()}
    metadata = replace(_dispatcharr.load_channel_metadata(), prefix=prefix)
    monkeypatch.setattr(_dispatcharr, "load_channel_metadata", lambda: metadata)
    probe = _RedisRoundTrips(redis)
    monkeypatch.setattr(_dispatcharr, "get_redis_client", lambda: probe)

    def collect(users):
        probe.requests.clear()
        series = _dispatcharr_series(RuntimeConfig(include_user_stats=users))
        return series, tuple(probe.requests)

    base, base_calls = collect(False)
    base_users, base_user_calls = collect(True)
    probe.pipeline = probe.open_pipeline
    batched, batched_calls = collect(False)
    batched_users, batched_user_calls = collect(True)
    assert batched == base
    assert batched_users == base_users
    assert _values(dict(batched_users), "user.active_streams") == [145]
    assert len(base_user_calls) - len(base_calls) == 151
    assert len(batched_user_calls) - len(batched_calls) == 151
    assert max(map(len, batched_user_calls)) <= 32, "Redis read window must remain bounded"
    print(
        f"{prefix}: Redis round trips without/with users: {len(base_calls)}/{len(base_user_calls)}"
        f" -> {len(batched_calls)}/{len(batched_user_calls)}"
    )
    assert len(batched_calls) < len(base_calls) // 2, "Redis read waterfall was not reduced"
    for key_prefix in ("profile_connections:", f"{prefix}:channel:", "vod_persistent_connection:"):
        before, after = (
            sum(any(key.startswith(key_prefix) for _, key in request) for request in calls)
            for calls in (base_calls, batched_calls)
        )
        assert after < before // 2, f"Too many Redis trips for {key_prefix}"


@pytest.mark.parametrize(
    ("reply", "live_clients", "errors"),
    [
        pytest.param({"example-one", "example-two", "bad-row"}, [2], {}, id="valid"),
        pytest.param(None, [0], {}, id="missing"),
        pytest.param(_ReplyError("WRONGTYPE synthetic"), [0], {}, id="wrong-type"),
        pytest.param(UnicodeError(), [0], {}, id="undecodable"),
        pytest.param(ConnectionError(), [], {("live", "ConnectionError"): 1}, id="transport"),
    ],
)
def test_metrics_live_membership_reply_policy(runtime, monkeypatch, reply, live_clients, errors):
    _, redis, _ = runtime
    probe = _RedisRoundTrips(redis)
    monkeypatch.setattr(_dispatcharr, "get_redis_client", lambda: probe)
    del redis.sets[_LIVE_CLIENTS]
    if isinstance(reply, Exception):
        probe.failures[_LIVE_CLIENTS] = reply
    elif reply is not None:
        redis.sets[_LIVE_CLIENTS] = reply

    stats = metrics.CollectorStats()
    series = _collect(RuntimeConfig(include_user_stats=True), collectors=stats)
    live = {"dispatcharr.stream.type": "live"}
    assert _values(series, "stream.clients", **live) == live_clients
    assert _values(series, "stream.transfer", **live) == ([] if errors else [1000])
    assert _values(series, "stream.active", **{"dispatcharr.stream.type": "vod"}) == [1]
    # The independent user wildcard read still sees both live hashes and the VOD hash.
    assert _values(series, "user.active_streams", **{"user.name": "viewer-example"}) == [3]
    assert stats.errors == errors


def test_metrics_redis_pipeline_preserves_errors_and_recovers(runtime, monkeypatch):
    models, redis, _ = runtime
    (profile,) = models.M3UAccountProfile.objects
    models.M3UAccountProfile = model(profile, SimpleNamespace(**{**vars(profile), "id": 5}))
    probe = _RedisRoundTrips(redis)
    monkeypatch.setattr(_dispatcharr, "get_redis_client", lambda: probe)
    config = RuntimeConfig(include_user_stats=True)
    for failures, unavailable in (
        (
            {
                f"{_LIVE_CLIENTS}:example-one": _ReplyError("WRONGTYPE synthetic"),
                "vod_persistent_connection:idle-session": UnicodeError(),
            },
            {},
        ),
        (
            {
                "profile_connections:5": _ReplyError("WRONGTYPE synthetic"),
                "vod_persistent_connection:idle-session": _ReplyError("ERR synthetic"),
            },
            {
                ("m3u_profiles", "_ReplyError"): 1,
                ("vod", "_ReplyError"): 1,
                ("users", "_ReplyError"): 1,
            },
        ),
        (
            {"vod_persistent_connection:idle-session": ConnectionError()},
            {("vod", "ConnectionError"): 1, ("users", "ConnectionError"): 1},
        ),
        ({}, {}),
    ):
        probe.failures = failures
        serial_stats = metrics.CollectorStats()
        serial = _dispatcharr_series(config, collectors=serial_stats)
        assert serial_stats.errors == unavailable
        with monkeypatch.context() as patch:
            patch.setattr(probe, "pipeline", probe.open_pipeline, raising=False)
            batched_stats = metrics.CollectorStats()
            assert _dispatcharr_series(config, collectors=batched_stats) == serial
            assert batched_stats.errors == unavailable
        series = dict(serial)
        assert "user.info" in series  # The ORM half survives the user Redis error.
        assert ("user.active_streams" in series) == (not unavailable)
        assert _values(series, "stream.active", **{"dispatcharr.stream.type": "live"}) == [1]
        assert _values(series, "stream.active", **{"dispatcharr.stream.type": "timeshift"}) == [1]


@pytest.mark.parametrize(
    "target",
    ["profile_connections:4", f"{_LIVE_CLIENTS}:example-two", "vod_persistent_connection:aaa"],
    ids=["profiles", "last-live-client", "vod"],
)
def test_metrics_redis_pipeline_cancellation_does_not_start_another_request(
    runtime, monkeypatch, target
):
    models, redis, _ = runtime
    (profile,) = models.M3UAccountProfile.objects
    models.M3UAccountProfile = model(profile, SimpleNamespace(**{**vars(profile), "id": 5}))
    redis.hashes["vod_persistent_connection:aaa"] = {"active_streams": "1"}
    for index in range(70):
        redis.hashes[f"vod_persistent_connection:session-{index}"] = {"active_streams": "1"}
    probe = _RedisRoundTrips(redis)
    probe.pipeline = probe.open_pipeline
    monkeypatch.setattr(_dispatcharr, "get_redis_client", lambda: probe)
    stop = Event()
    last_request = 0

    def cancel(commands):
        nonlocal last_request
        if not stop.is_set() and any(key == target for _, key in commands):
            last_request = len(probe.requests)
            stop.set()

    probe.before_request = cancel
    result = _collect(stop=stop)
    assert stop.is_set()
    assert len(probe.requests) == last_request, "Redis contacted after cancellation"
    assert ("m3u.profile.connections" in result) == (target != "profile_connections:4")
    if target.startswith("vod_"):
        assert [point.value for point in result["stream.active"].datapoints] == [1]
        assert _values(result, "stream.active", **{"dispatcharr.stream.type": "live"}) == [1]
    else:
        assert "stream.active" not in result
