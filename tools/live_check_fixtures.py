"""Stand-ins for Dispatcharr's ORM, Redis, Django and Celery for the wire check."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from fnmatch import fnmatchcase
from types import SimpleNamespace as Row
from uuid import UUID

CHANNEL = UUID(int=1)
CONTENT = UUID(int=2)
STAMP = datetime(2026, 1, 1, tzinfo=UTC)
NOW = int(STAMP.timestamp())


class Rows:
    def __init__(self, rows, *, on_query=None):
        self.rows = tuple(rows)
        self.on_query = on_query
        self.evaluated = False

    def _clone(self, rows):
        return Rows(rows, on_query=self.on_query)

    def _query(self):
        if self.on_query is not None:
            self.on_query()
        return self.rows

    def _evaluate(self):
        if not self.evaluated:
            self._query()
            self.evaluated = True

    def __iter__(self):
        self._evaluate()
        return iter(self.rows)

    def __len__(self):
        self._evaluate()
        return len(self.rows)

    def all(self):
        return self._clone(self.rows)

    def count(self):
        return len(self.rows if self.evaluated else self._query())

    def first(self):
        return next(iter(self.rows if self.evaluated else self._query()), None)

    def iterator(self):
        return iter(self._query())

    def select_related(self, *_):
        return self

    def filter(self, **fields):
        fields.pop("custom_properties__xc_password__isnull", None)
        high = fields.pop("id__gt", None)
        return self._clone(
            row
            for row in self.rows
            if (high is None or row.id > high)
            and all(
                getattr(row, key.removesuffix("__in")) in value
                if key.endswith("__in")
                else getattr(row, key) == value
                for key, value in fields.items()
            )
        )

    def annotate(self, **expressions):
        return self._clone(
            Row(**(vars(row) | {key: expr(row) for key, expr in expressions.items()}))
            for row in self.rows
        )

    def exclude(self, **fields):
        return self._clone(
            row
            for row in self.rows
            if not any(
                (
                    str(getattr(getattr(row, "m3u_account", None), "name", "")).casefold()
                    if key == "m3u_account__name__iexact"
                    else str(getattr(row, key.removesuffix("__iexact"), "")).casefold()
                    if key.endswith("__iexact")
                    else getattr(row, key, None)
                )
                == (value.casefold() if key.endswith("__iexact") else value)
                for key, value in fields.items()
            )
        )

    def values_list(self, *fields, flat=False):
        return self._clone(
            getattr(row, fields[0]) if flat else tuple(getattr(row, k) for k in fields)
            for row in self.rows
        )

    def in_bulk(self, keys, *, field_name="id"):
        if not keys:
            return {}
        return {
            getattr(row, field_name): row
            for row in self._query()
            if getattr(row, field_name) in keys
        }

    def order_by(self, field=None):
        return self._clone(
            sorted(self.rows, key=lambda row: getattr(row, field)) if field else self.rows
        )

    def values(self, *fields):
        return [{key: getattr(row, key) for key in fields} for row in self]


def model(*rows):
    return Row(objects=Rows(rows))


def count_related(relation):
    # The aggregate reads related rows within the parent query, not via their manager.
    return lambda row: len(getattr(row, relation).rows)


# Source row names and a selection of non-empty details, not OTLP records.
EVENTS = {
    "channel_start": {"stream_id": 2},
    "client_connect": {"client_id": "example-client", "user_agent": "Kodi"},
    "stream_switch": {"stream_id": 3, "previous_stream_id": 2},
    "channel_failover": {"stream_id": 4, "previous_stream_id": 3, "duration": 1.0},
    "channel_buffering": {"speed": 0.75, "stream_id": 4},
    "channel_reconnect": {"attempt": 1, "max_attempts": 3},
    "channel_error": {"attempts": 3, "error_type": "connection_failed"},
    "client_disconnect": {"client_id": "example-client", "bytes_sent": 123},
    "channel_stop": {"runtime": 8.0},
    "m3u_refresh": {"account_name": "Example Account", "elapsed_time": 0.5},
    "m3u_error": {"account_name": "Example Account"},
    "m3u_download": {"profile": "Example Output", "channels": 1},
    "m3u_blocked": {"profile": "Example Output", "reason": "Network access denied"},
    "epg_refresh": {"source_name": "Example EPG", "programs": 2},
    "epg_error": {"source_name": "Example EPG"},
    "epg_download": {"profile": "Example Output", "channels": 1},
    "epg_blocked": {"profile": "Example Output"},
    "recording_start": {"recording_id": 3},
    "recording_end": {"recording_id": 3, "outcome": "success", "bytes_written": 200},
    "vod_start": {"content_uuid": str(CONTENT)},
    "vod_stop": {"content_uuid": str(CONTENT)},
    "login_success": {"user": "example-viewer"},
    "login_failed": {"reason": "Invalid credentials"},
    "logout": {"user": "example-viewer"},
}


def models():
    group = Row(name="Example Group")
    account = Row(
        id=1,
        name="Example Account",
        account_type="XC",
        is_active=True,
        status="success",
        streams=Rows((None,)),
    )
    channel = Row(
        id=1,
        uuid=CHANNEL,
        name="Example Channel",
        channel_number=1.5,
        streams=Rows((None, None)),
        channel_group=group,
        catchup_days=2,
    )
    return Row(
        Channel=model(channel),
        ChannelGroup=model(group),
        ChannelStream=model(
            Row(channel_id=1, stream_id=2, order=0), Row(channel_id=1, stream_id=3, order=1)
        ),
        M3UAccount=model(account),
        M3UAccountProfile=model(
            Row(
                id=4,
                name="Example Profile",
                m3u_account=account,
                max_streams=4,
                custom_properties={"user_info": {"exp_date": str(NOW + 1000)}},
            )
        ),
        EPGSource=model(
            Row(name="Example EPG", source_type="xmltv", status="idle", is_active=True, priority=1)
        ),
        User=model(
            Row(
                id=7,
                username="example-viewer",
                user_level=1,
                date_joined=STAMP,
                stream_limit=4,
                is_active=True,
            )
        ),
        PluginConfig=model(Row(key="example-plugin", version="1.0.0", enabled=True)),
        PluginRepo=model(Row(name="Example Repo", last_fetched=STAMP)),
        Movie=model(Row(uuid=CONTENT, custom_properties={"video": {"codec_name": "hevc"}})),
        Episode=model(),
        SystemEvent=model(
            *(
                Row(
                    id=i,
                    event_type=event_type,
                    timestamp=STAMP + timedelta(seconds=i),
                    channel_id=CHANNEL,
                    channel_name="Example Channel",
                    details=details,
                )
                for i, (event_type, details) in enumerate(EVENTS.items(), 1)
            )
        ),
    )


FIELDS = type(
    "FixtureMetadataFields",
    (),
    {
        name.upper(): name
        for name in (
            "init_time",
            "stream_id",
            "state",
            "m3u_profile",
            "total_bytes",
            "ffmpeg_speed",
            "actual_fps",
            "video_bitrate",
            "ffmpeg_output_bitrate",
            "video_codec",
            "audio_codec",
            "resolution",
            "ip_address",
            "user_agent",
            "connected_at",
            "bytes_sent",
        )
    }
    | {"AVG_RATE_KBPS": "avg_rate_KBps", "CURRENT_RATE_KBPS": "current_rate_KBps"},
)

TIMESHIFT = {
    "timeshift_sessions": [
        {
            "session_id": "example-timeshift",
            "channel_id": 1,
            "connections": [
                {
                    "client_id": "example-catchup",
                    "bytes_streamed": 500,
                    "avg_bitrate_kbps": 10.0,
                    "duration": 20.0,
                    "m3u_profile_id": 4,
                    "ip_address": "192.0.2.20",
                    "user_agent": "Kodi",
                    "username": "example-viewer",
                }
            ],
        }
    ]
}


class Redis:
    def __init__(self):
        clients = f"live:channel:{CHANNEL}:clients"
        self.sets = {clients: {"example-live"}}
        self.hashes = {
            f"live:channel:{CHANNEL}:metadata": {
                "init_time": str(NOW - 100),
                "total_bytes": "1000",
                "ffmpeg_speed": "1.2x",
                "source_fps": "24",
                "video_bitrate": "2600",
                "ffmpeg_output_bitrate": "1500",
                "video_codec": "h264",
                "audio_codec": "aac",
                "resolution": "1280x720",
            },
            f"{clients}:example-live": {
                "ip_address": "192.0.2.8",
                "user_agent": "Kodi",
                "connected_at": str(NOW - 20),
                "bytes_sent": "50",
                "avg_rate_KBps": "2",
                "current_rate_KBps": "3",
                "user_id": "7",
            },
            "vod_persistent_connection:vod_123456789_2345": {
                "active_streams": "1",
                "created_at": str(NOW - 4),
                "bytes_sent": "150",
                "content_name": "Example Movie",
                "content_obj_type": "movie",
                "content_uuid": str(CONTENT),
                "client_ip": "192.0.2.10",
                "client_user_agent": "Plex/1",
                "user_id": "7",
            },
            # A second hash exercises a batched read without adding an active stream.
            "vod_persistent_connection:idle-example": {"active_streams": "0"},
        }
        self.values = {
            "channel_stream:1": "3",
            "stream_profile:3": "4",
            "profile_connections:4": "2",
            "packet_slapper:prometheus:latest": json.dumps(
                {
                    "last_attempt_timestamp_seconds": 20,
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
                        "download_latency_ms": 30,
                        "upload_latency_ms": 25,
                        "bufferbloat_ms": 11,
                        "bufferbloat_grade": "B",
                        "via_vpn": False,
                        "packet_loss": 0.5,
                    },
                }
            ),
            "stream_usage:prometheus:latest": json.dumps(
                {
                    "v": 1,
                    "last_poll": 22.5,
                    "totals": {"in": 51, "out": 42},
                    "periods": {
                        period: {"in": 5, "out": 6} for period in ("hour", "today", "week", "month")
                    },
                    "users": {"in": [{"username": "example-viewer", "bytes": 4}]},
                    "channels": {"out": [{"channel": "Example Channel", "bytes": 12}]},
                }
            ),
        }
        self.lists: dict[str, list[str]] = {}

    def scan(self, cursor, *, match, count):
        assert cursor == 0
        return 0, [
            key for key in (*self.values, *self.hashes, *self.sets) if fnmatchcase(key, match)
        ]

    def hgetall(self, key):
        return self.hashes.get(key, {})

    def smembers(self, key):
        return self.sets.get(key, set())

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, *, ex):
        self.values[key] = value
        return True

    def llen(self, key):
        return {"celery": 9, "plugins": 4, "dvr": 2}[key]

    def pipeline(self, *, transaction=True):
        # With or without MULTI, redis-py queues commands until execution.
        return Pipeline(self.lists, reads={"get": self.get, "hgetall": self.hgetall})


class Pipeline:
    """Queue commands until execute, then return replies in their queued order."""

    def __init__(self, lists, *, reads=None):
        self.lists = lists
        self.reads = reads or {}
        self.commands = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.commands.clear()

    def __getattr__(self, command):
        def enqueue(*args):
            self.commands.append((command, args))
            return self

        return enqueue

    def execute(self, *, raise_on_error=True):
        # The fixture has no in-band Redis response errors. Unknown commands are
        # fixture mistakes, so still raise for those regardless of this option.
        try:
            return [self.run_command(command, *args) for command, args in self.commands]
        finally:
            self.commands.clear()

    def run_command(self, command, key, *args):
        if command in self.reads:
            return self.reads[command](key, *args)
        items = self.lists.setdefault(key, [])
        match command:
            case "rpush":
                items.extend(args)
                return len(items)
            case "lrange" | "ltrim":
                first, last = args
                selected = items[first : last + 1 if last != -1 else None]
                if command == "ltrim":
                    items[:] = selected
                    return True
                return selected
            case "llen":
                return len(items)
            case "expire":
                return True
            case _:
                raise ValueError(f"Unexpected Redis command {command}")


class Signal:
    def __init__(self):
        self.receivers = {}

    def connect(self, receiver, *, dispatch_uid, weak):
        self.receivers.setdefault(dispatch_uid, receiver)

    def disconnect(self, *, dispatch_uid):
        return self.receivers.pop(dispatch_uid, None) is not None

    def send(self, **kwargs):
        for receiver in tuple(self.receivers.values()):
            receiver(**kwargs)
