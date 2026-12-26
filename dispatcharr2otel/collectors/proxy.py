"""Snapshot live, VOD and catch-up streams without session-labelled series by default."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from .. import _dispatcharr
from .. import _semconv as sem
from .._dispatcharr import Models, RedisClient
from ..config import RuntimeConfig
from ..identity import ClientIdentityResolver
from ..otlp import Attributes, StopEvent
from . import (
    MetricBuffer,
    elapsed,
    integer,
    is_absent_reply_error,
    mapping,
    number,
    read_batches,
    read_hash,
    rows,
    scan_keys,
    text,
)

_LIVE = sem.VALUE_DISPATCHARR_STREAM_TYPE_LIVE
_VOD = sem.VALUE_DISPATCHARR_STREAM_TYPE_VOD
_TIMESHIFT = sem.VALUE_DISPATCHARR_STREAM_TYPE_TIMESHIFT
_VOD_PREFIX = "vod_persistent_connection:"


def _uuid(raw: object) -> UUID | None:
    if isinstance(raw, str) and len(raw) == 36:
        try:
            return UUID(raw)
        except ValueError:
            return None
    return None


def _scaled(raw: object, factor: float = 1.0) -> float | None:
    value = number(raw)
    return value * factor if value is not None and value >= 0 else None


def _average(sent: int | None, duration: float | None) -> float | None:
    return sent * 8 / duration if sent is not None and duration else None


@dataclass(frozen=True)
class _Client:
    client_id: str
    ip: str
    agent: str
    user_id: int | None
    duration: float | None
    sent: int | None
    avg: float | None
    current: float | None
    username: str = ""


@dataclass(frozen=True)
class _LiveChannel:
    channel_id: int
    number: float | None
    name: str
    data: Mapping[str, Any]
    clients: list[_Client]
    active: bool
    stream_id: int | None
    profile_id: int | None


class ProxyCollector:
    """Collect one proxy source into a private per-tick buffer."""

    def __init__(
        self,
        out: MetricBuffer,
        models: Models,
        redis: RedisClient,
        config: RuntimeConfig,
        resolver: ClientIdentityResolver,
        stop: StopEvent,
    ) -> None:
        self.out = out
        self.models = models
        self.redis = redis
        self.config = config
        self.resolver = resolver
        self.stop = stop
        self._users: dict[int, str] = {}
        self._profiles: dict[int, str] = {}

    def _load_labels(
        self, profile_ids: Iterable[int | None], user_ids: Iterable[int | None]
    ) -> None:
        if not self.stop.is_set() and (profiles := {key for key in profile_ids if key}):
            self._profiles = {
                key: text(row.name)
                for key, row in self.models.M3UAccountProfile.objects.in_bulk(profiles).items()
            }
        if (
            not self.stop.is_set()
            and self.config.include_client_stats
            and self.config.client_identity_mode != "channel_aggregate"
            and (users := {key for key in user_ids if key})
        ):
            self._users = {
                key: text(row.username)
                for key, row in self.models.User.objects.in_bulk(users).items()
            }

    def _active(self, kind: str, count: int) -> None:
        self.out.add(
            sem.METRIC_DISPATCHARR_STREAM_ACTIVE,
            "{stream}",
            count,
            ((sem.ATTR_DISPATCHARR_STREAM_TYPE, kind),),
        )

    def _client(self, kind: str, channel: float | None, client: _Client) -> None:
        if not self.config.include_client_stats or self.stop.is_set():
            return
        base, numeric = self.resolver.attributes(
            self.config,
            self.stop,
            stream_type=kind,
            channel_number=channel,
            ip=client.ip,
            user_agent=client.agent,
            client_id=client.client_id,
        )
        if self.stop.is_set():
            return
        info = base
        if self.config.client_identity_mode != "channel_aggregate":
            username = client.username or self._users.get(client.user_id or 0, "")
            if username and username.casefold() != "unknown":
                info += ((sem.ATTR_USER_NAME, username),)
        self.out.add(sem.METRIC_DISPATCHARR_CLIENT_INFO, "{info}", 1, info)
        self.out.add(sem.METRIC_DISPATCHARR_CLIENT_ACTIVE, "{client}", 1, base, combine="sum")
        self.out.add(
            sem.METRIC_DISPATCHARR_CLIENT_CONNECTION_DURATION, "s", client.duration, numeric
        )
        self.out.add(
            sem.METRIC_DISPATCHARR_CLIENT_TRANSFER, "By", client.sent, numeric, combine="sum"
        )
        for rate_kind, rate in (
            (sem.VALUE_DISPATCHARR_RATE_KIND_AVG, client.avg),
            (sem.VALUE_DISPATCHARR_RATE_KIND_CURRENT, client.current),
        ):
            self.out.add(
                sem.METRIC_DISPATCHARR_CLIENT_TRANSFER_RATE,
                "bit/s",
                rate,
                (*numeric, (sem.ATTR_DISPATCHARR_RATE_KIND, rate_kind)),
                combine="sum",
            )

    def _bitrate(self, attrs: Attributes, kind: str, value: float | None) -> None:
        # Source/transcode bitrates describe a stream configuration; rates measured
        # over multiple sessions with the same exported labels contribute to the total.
        self.out.add(
            sem.METRIC_DISPATCHARR_STREAM_BITRATE,
            "bit/s",
            value,
            (*attrs, (sem.ATTR_DISPATCHARR_STREAM_BITRATE_KIND, kind)),
            combine="sum"
            if kind
            in {
                sem.VALUE_DISPATCHARR_STREAM_BITRATE_KIND_AVG,
                sem.VALUE_DISPATCHARR_STREAM_BITRATE_KIND_CURRENT,
            }
            else "max",
        )

    def _stream(
        self,
        attrs: Attributes,
        *,
        clients: int,
        duration: float | None,
        sent: int | None,
        avg: float | None,
        current: float | None,
    ) -> None:
        self.out.add(
            sem.METRIC_DISPATCHARR_STREAM_CLIENTS, "{client}", clients, attrs, combine="sum"
        )
        self.out.add(sem.METRIC_DISPATCHARR_STREAM_UPTIME, "s", duration, attrs)
        self.out.add(sem.METRIC_DISPATCHARR_STREAM_TRANSFER, "By", sent, attrs, combine="sum")
        self._bitrate(attrs, sem.VALUE_DISPATCHARR_STREAM_BITRATE_KIND_AVG, avg)
        self._bitrate(attrs, sem.VALUE_DISPATCHARR_STREAM_BITRATE_KIND_CURRENT, current)

    def _media(self, attrs: Attributes, video: object, audio: object, resolution: object) -> None:
        for key, value in (
            (sem.ATTR_DISPATCHARR_STREAM_CODEC_VIDEO, video),
            (sem.ATTR_DISPATCHARR_STREAM_CODEC_AUDIO, audio),
            (sem.ATTR_DISPATCHARR_STREAM_RESOLUTION, resolution),
        ):
            if label := text(value):
                attrs += ((key, label),)
        self.out.add(sem.METRIC_DISPATCHARR_STREAM_METADATA_INFO, "{info}", 1, attrs)

    def live(self) -> None:
        metadata = _dispatcharr.load_channel_metadata()
        prefix = f"{metadata.prefix}:channel:"
        active_ids = {
            channel_id
            for key in scan_keys(self.redis, "channel_stream:*", self.stop)
            if (channel_id := integer(key.removeprefix("channel_stream:"))) is not None
        }
        if self.stop.is_set():
            return
        candidates: dict[int, Any] = dict(self.models.Channel.objects.in_bulk(active_ids))
        uuids = {
            channel_uuid
            for suffix in (":metadata", ":clients")
            for key in scan_keys(self.redis, f"{prefix}*{suffix}", self.stop)
            if (channel_uuid := _uuid(key.removeprefix(prefix).removesuffix(suffix))) is not None
        }
        if self.stop.is_set():
            return
        candidates.update(
            (c.id, c)
            for c in self.models.Channel.objects.in_bulk(uuids, field_name="uuid").values()
        )
        channels = []
        for channel_id, channel in sorted(candidates.items()):
            if self.stop.is_set():
                return
            stream_id = (
                integer(self.redis.get(f"channel_stream:{channel_id}"))
                if channel_id in active_ids
                else None
            )
            channels.append(
                self._read_live_channel(
                    channel, f"{prefix}{channel.uuid}", metadata.fields, stream_id
                )
            )
        if self.stop.is_set():
            return
        orders: dict[int, dict[int, int]] = defaultdict(dict)
        if ids := {channel.channel_id for channel in channels if channel.active}:
            links = (
                self.models.ChannelStream.objects.filter(channel_id__in=ids)
                .order_by()
                .values_list("channel_id", "stream_id", "order")
            )
            # Dispatcharr's through model has one row per (channel, stream).
            for channel_id, stream_id, order in links.iterator():
                if self.stop.is_set():
                    return
                orders[channel_id][stream_id] = order
        self._load_labels(
            (channel.profile_id for channel in channels),
            (client.user_id for channel in channels for client in channel.clients),
        )
        total = 0
        for channel in channels:
            if self.stop.is_set():
                return
            for client in channel.clients:
                if self.stop.is_set():
                    return
                self._client(_LIVE, channel.number, client)
            if channel.active:
                self._emit_live_channel(
                    channel, metadata.fields, orders.get(channel.channel_id, {})
                )
                total += 1
        self._active(_LIVE, total)

    def _read_live_channel(
        self,
        channel: Any,
        key: str,
        fields: type[_dispatcharr.MetadataFields],
        stream_id: int | None,
    ) -> _LiveChannel:
        data = read_hash(self.redis, f"{key}:metadata")
        stream_id = integer(data.get(fields.STREAM_ID)) or stream_id
        clients_key = f"{key}:clients"
        try:
            client_ids = self.redis.smembers(clients_key)
        except Exception as exc:
            if not is_absent_reply_error(exc):
                raise
            client_ids = set()
        clients = []
        for client_id, raw in read_batches(
            self.redis,
            "hgetall",
            sorted(cid for cid in client_ids if isinstance(cid, str) and cid),
            lambda cid: f"{clients_key}:{cid}",
            self.stop,
        ):
            if client_data := mapping(raw):
                # The v0.34.1 writer divides bytes/s by 1024 despite the KBps key name.
                clients.append(
                    _Client(
                        text(client_id),
                        text(client_data.get(fields.IP_ADDRESS)),
                        text(client_data.get(fields.USER_AGENT)),
                        integer(client_data.get("user_id")),
                        elapsed(self.out.now, client_data.get(fields.CONNECTED_AT)),
                        integer(client_data.get(fields.BYTES_SENT)),
                        _scaled(client_data.get(fields.AVG_RATE_KBPS), 8192.0),
                        _scaled(client_data.get(fields.CURRENT_RATE_KBPS), 8192.0),
                    )
                )
        active = bool(
            stream_id
            or (data and text(data.get(fields.STATE)) not in {"stopped", "stopping", "error"})
        )
        profile_id = None
        if active and not self.stop.is_set():
            profile_id = integer(data.get(fields.M3U_PROFILE))
            if not profile_id and stream_id:
                profile_id = integer(self.redis.get(f"stream_profile:{stream_id}"))
        return _LiveChannel(
            channel.id,
            number(channel.channel_number),
            text(channel.name),
            data,
            clients,
            active,
            stream_id,
            profile_id,
        )

    def _emit_live_channel(
        self,
        channel: _LiveChannel,
        fields: type[_dispatcharr.MetadataFields],
        orders: Mapping[int, int],
    ) -> None:
        data = channel.data
        attrs = _stream_labels(
            _LIVE, channel.number, channel.name, self._profiles.get(channel.profile_id or 0, "")
        )
        duration = elapsed(self.out.now, data.get(fields.INIT_TIME))
        sent = integer(data.get(fields.TOTAL_BYTES))
        self._stream(
            attrs,
            clients=len(channel.clients),
            duration=duration,
            sent=sent,
            avg=_average(sent, duration),
            current=sum(
                (client.current for client in channel.clients if client.current is not None), 0.0
            ),
        )
        self.out.add(sem.METRIC_DISPATCHARR_STREAM_AVAILABLE, "{stream}", len(orders), attrs)
        if channel.stream_id:
            self.out.add(
                sem.METRIC_DISPATCHARR_STREAM_FAILOVER_INDEX,
                "{index}",
                orders.get(channel.stream_id),
                attrs,
            )
        # SOURCE_FPS is present on the pinned runtime but not the fixed field protocol.
        fps = _scaled(data.get("source_fps"))
        self.out.add(
            sem.METRIC_DISPATCHARR_STREAM_FPS,
            "{frame}/s",
            fps if fps is not None else _scaled(data.get(fields.ACTUAL_FPS)),
            attrs,
        )
        speed = text(data.get(fields.FFMPEG_SPEED)).removesuffix("x")
        self.out.add(sem.METRIC_DISPATCHARR_STREAM_BUFFERING_SPEED, "1", _scaled(speed), attrs)
        self._bitrate(
            attrs,
            sem.VALUE_DISPATCHARR_STREAM_BITRATE_KIND_VIDEO,
            _scaled(data.get(fields.VIDEO_BITRATE), 1000.0),
        )
        self._bitrate(
            attrs,
            sem.VALUE_DISPATCHARR_STREAM_BITRATE_KIND_TRANSCODE,
            _scaled(data.get(fields.FFMPEG_OUTPUT_BITRATE), 1000.0),
        )
        self._media(
            attrs,
            data.get(fields.VIDEO_CODEC),
            data.get(fields.AUDIO_CODEC),
            data.get(fields.RESOLUTION),
        )

    def vod(self) -> None:
        sessions = []
        ids: dict[str, set[UUID]] = {"movie": set(), "episode": set()}
        keys = sorted(scan_keys(self.redis, f"{_VOD_PREFIX}*", self.stop))
        for key, raw in read_batches(self.redis, "hgetall", keys, lambda key: key, self.stop):
            data = mapping(raw)
            clients = integer(data.get("active_streams"))
            if not clients:
                continue  # Idle/resumable session reservations do not count.
            kind = text(data.get("content_obj_type"))
            content_id = _uuid(data.get("content_uuid"))
            if content_id is not None and kind in ids:
                ids[kind].add(content_id)
            sessions.append((key, data, clients, kind, content_id))
        catalog: dict[str, dict[UUID, Mapping[str, Any]]] = {}
        for kind, model in (("movie", self.models.Movie), ("episode", self.models.Episode)):
            if self.stop.is_set():
                return
            if ids[kind]:
                catalog[kind] = {
                    key: mapping(item.custom_properties)
                    for key, item in model.objects.in_bulk(ids[kind], field_name="uuid").items()
                }
        self._load_labels(
            (integer(data.get("m3u_profile_id")) for _, data, *_ in sessions),
            (integer(data.get("user_id")) for _, data, *_ in sessions),
        )
        for key, data, clients, kind, content_id in sessions:
            if self.stop.is_set():
                return
            duration = elapsed(self.out.now, data.get("created_at"))
            sent = integer(data.get("bytes_sent"))
            avg = _average(sent, duration)
            attrs = _stream_labels(
                _VOD,
                None,
                text(data.get("content_name")),
                self._profiles.get(integer(data.get("m3u_profile_id")) or 0, ""),
            )
            self._stream(
                attrs, clients=clients, duration=duration, sent=sent, avg=avg, current=None
            )
            media = catalog.get(kind, {}).get(content_id, {}) if content_id is not None else {}
            video = mapping(media.get("video"))
            width, height = integer(video.get("width")), integer(video.get("height"))
            self._media(
                attrs,
                video.get("codec_name"),
                mapping(media.get("audio")).get("codec_name"),
                f"{width}x{height}" if width and height else "",
            )
            # VOD has no channel number. The previously used Redis key embeds a
            # session timestamp, not a channel dimension.
            self._client(
                _VOD,
                None,
                _Client(
                    text(key.removeprefix(_VOD_PREFIX)),
                    text(data.get("client_ip")),
                    text(data.get("client_user_agent")),
                    integer(data.get("user_id")),
                    duration,
                    sent,
                    avg,
                    None,
                ),
            )
        self._active(_VOD, len(sessions))

    def timeshift(self) -> None:
        stats = _dispatcharr.build_timeshift_stats_data(self.redis)
        sessions = []
        for session in sorted(
            rows(stats.get("timeshift_sessions")), key=lambda row: text(row.get("session_id"))
        ):
            if self.stop.is_set():
                return
            if clients := sorted(
                rows(session.get("connections")), key=lambda row: text(row.get("client_id"))
            ):
                sessions.append((session, clients))
        ids = {
            channel_id
            for row, _ in sessions
            if (channel_id := integer(row.get("channel_id"))) is not None
        }
        if self.stop.is_set():
            return
        channels = self.models.Channel.objects.in_bulk(ids)
        self._load_labels(
            (integer(clients[0].get("m3u_profile_id")) for _, clients in sessions),
            (
                integer(client.get("user_id"))
                for _, clients in sessions
                for client in clients
                if not text(client.get("username"))
            ),
        )
        for session, clients in sessions:
            if self.stop.is_set():
                return
            channel = channels.get(integer(session.get("channel_id")))
            channel_number = number(channel.channel_number) if channel else None
            name = text(channel.name if channel else session.get("channel_name"))
            attrs = _stream_labels(
                _TIMESHIFT,
                channel_number,
                name,
                self._profiles.get(integer(clients[0].get("m3u_profile_id")) or 0, ""),
            )
            durations, transfers, rates = [], [], []
            for client in clients:
                if self.stop.is_set():
                    return
                duration = elapsed(self.out.now, client.get("connected_at"))
                if duration is None:
                    duration = _scaled(client.get("duration"))
                sent = integer(client.get("bytes_streamed"))
                rate = _scaled(client.get("avg_bitrate_kbps"), 1000.0)
                if duration is not None:
                    durations.append(duration)
                if sent is not None:
                    transfers.append(sent)
                if rate is not None:
                    rates.append(rate)
                self._client(
                    _TIMESHIFT,
                    channel_number,
                    _Client(
                        text(client.get("client_id")),
                        text(client.get("ip_address")),
                        text(client.get("user_agent")),
                        integer(client.get("user_id")),
                        duration,
                        sent,
                        rate,
                        None,
                        text(client.get("username")),
                    ),
                )
            # v0.34.1 copies the shared upstream totals into each connection row.
            self._stream(
                attrs,
                clients=len(clients),
                duration=max(durations, default=None),
                sent=max(transfers, default=None),
                avg=max(rates, default=None),
                current=None,
            )
            self._media(
                attrs,
                session.get("video_codec"),
                session.get("audio_codec"),
                session.get("resolution"),
            )
            self.out.add(
                sem.METRIC_DISPATCHARR_STREAM_FPS,
                "{frame}/s",
                _scaled(session.get("source_fps")),
                attrs,
            )
        self._active(_TIMESHIFT, len(sessions))


def _stream_labels(kind: str, channel_number: float | None, name: str, profile: str) -> Attributes:
    attrs: Attributes = ((sem.ATTR_DISPATCHARR_STREAM_TYPE, kind),)
    if channel_number is not None:
        attrs += ((sem.ATTR_DISPATCHARR_CHANNEL_NUMBER, channel_number),)
    if name:
        attrs += ((sem.ATTR_DISPATCHARR_CHANNEL_NAME, name),)
    if profile:
        attrs += ((sem.ATTR_DISPATCHARR_M3U_PROFILE_NAME, profile),)
    return attrs


def active_streams_by_user(redis: RedisClient, stop: StopEvent) -> Mapping[int, int]:
    """Count active live, catch-up and VOD client connections by account."""
    counts: Counter[int] = Counter()
    prefix = _dispatcharr.load_channel_metadata().prefix
    for pattern in (
        f"{prefix}:channel:*:clients:*",
        "timeshift:channel:*:clients:*",
        f"{_VOD_PREFIX}*",
    ):
        for key in scan_keys(redis, pattern, stop):
            data = read_hash(redis, key)
            if key.startswith(_VOD_PREFIX) and not integer(data.get("active_streams")):
                continue
            if user_id := integer(data.get("user_id")):
                counts[user_id] += 1
    return counts
