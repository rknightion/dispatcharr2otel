"""Lazy access to Dispatcharr runtime modules, never imported by standalone tooling."""

from __future__ import annotations

import builtins
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar, Literal, Protocol


class OrmModel(Protocol):
    """Django managers are model-specific and expose dynamic queryset attributes."""

    objects: ClassVar[Any]


@dataclass(frozen=True)
class Models:
    M3UAccount: type[OrmModel]
    M3UAccountProfile: type[OrmModel]
    Channel: type[OrmModel]
    ChannelGroup: type[OrmModel]
    ChannelStream: type[OrmModel]
    Stream: type[OrmModel]
    StreamProfile: type[OrmModel]
    EPGSource: type[OrmModel]
    User: type[OrmModel]
    PluginConfig: type[OrmModel]
    PluginRepo: type[OrmModel]
    Movie: type[OrmModel]
    Episode: type[OrmModel]
    M3UMovieRelation: type[OrmModel]
    M3USeriesRelation: type[OrmModel]
    SystemEvent: type[OrmModel]


def load_models() -> Models:
    """Resolve pinned Dispatcharr ORM models once Django is ready."""
    from apps.accounts.models import User  # ty: ignore[import-not-found]  # Dispatcharr only.
    from apps.channels.models import (  # ty: ignore[import-not-found]  # Dispatcharr only.
        Channel,
        ChannelGroup,
        ChannelStream,
        Stream,
    )
    from apps.epg.models import EPGSource  # ty: ignore[import-not-found]  # Dispatcharr only.
    from apps.m3u.models import (  # ty: ignore[import-not-found]  # Dispatcharr only.
        M3UAccount,
        M3UAccountProfile,
    )
    from apps.plugins.models import (  # ty: ignore[import-not-found]  # Dispatcharr only.
        PluginConfig,
        PluginRepo,
    )
    from apps.vod.models import (  # ty: ignore[import-not-found]  # Dispatcharr only.
        Episode,
        M3UMovieRelation,
        M3USeriesRelation,
        Movie,
    )
    from core.models import (  # ty: ignore[import-not-found]  # Dispatcharr only.
        StreamProfile,
        SystemEvent,
    )

    return Models(
        M3UAccount=M3UAccount,
        M3UAccountProfile=M3UAccountProfile,
        Channel=Channel,
        ChannelGroup=ChannelGroup,
        ChannelStream=ChannelStream,
        Stream=Stream,
        StreamProfile=StreamProfile,
        EPGSource=EPGSource,
        User=User,
        PluginConfig=PluginConfig,
        PluginRepo=PluginRepo,
        Movie=Movie,
        Episode=Episode,
        M3UMovieRelation=M3UMovieRelation,
        M3USeriesRelation=M3USeriesRelation,
        SystemEvent=SystemEvent,
    )


def close_old_connections() -> None:
    """Release stale connections on the calling thread after ORM work."""
    from django.db import (  # ty: ignore[import-not-found]  # Django ships with Dispatcharr.
        close_old_connections as close,
    )

    close()


class RedisClient(Protocol):
    """Decoded-response subset used by the collectors and the trace bridge."""

    def get(self, name: str, /) -> str | None: ...
    def hgetall(self, name: str, /) -> dict[str, str]: ...
    def smembers(self, name: str, /) -> builtins.set[str]: ...
    def llen(self, name: str, /) -> int: ...
    def set(self, name: str, value: str, /, *, ex: int | None = None) -> bool | None: ...
    def delete(self, *names: str) -> int: ...
    def rpush(self, name: str, *values: str) -> int: ...
    def lrange(self, name: str, start: int, end: int, /) -> list[str]: ...
    def ltrim(self, name: str, start: int, end: int, /) -> bool: ...
    def expire(self, name: str, seconds: int, /) -> bool: ...


def get_redis_client() -> RedisClient | None:
    """Get Dispatcharr's existing, decoded Redis client."""
    from core.utils import (  # ty: ignore[import-not-found]  # Dispatcharr only.
        RedisClient as RuntimeRedisClient,
    )

    return RuntimeRedisClient.get_client()


class MetadataFields(Protocol):
    URL: ClassVar[str]
    STATE: ClassVar[str]
    STREAM_ID: ClassVar[str]
    CHANNEL_NAME: ClassVar[str]
    CHANNEL_ID: ClassVar[str]
    CHANNEL_UUID: ClassVar[str]
    STREAM_PROFILE: ClassVar[str]
    M3U_PROFILE: ClassVar[str]
    INIT_TIME: ClassVar[str]
    TOTAL_BYTES: ClassVar[str]
    FFMPEG_SPEED: ClassVar[str]
    FFMPEG_FPS: ClassVar[str]
    ACTUAL_FPS: ClassVar[str]
    FFMPEG_OUTPUT_BITRATE: ClassVar[str]
    FFMPEG_BITRATE: ClassVar[str]
    VIDEO_CODEC: ClassVar[str]
    VIDEO_BITRATE: ClassVar[str]
    AUDIO_CODEC: ClassVar[str]
    RESOLUTION: ClassVar[str]
    STREAM_TYPE: ClassVar[str]
    CONNECTED_AT: ClassVar[str]
    BYTES_SENT: ClassVar[str]
    AVG_RATE_KBPS: ClassVar[str]
    CURRENT_RATE_KBPS: ClassVar[str]
    IP_ADDRESS: ClassVar[str]
    USER_AGENT: ClassVar[str]


@dataclass(frozen=True)
class ProxyMetadata:
    prefix: Literal["live", "ts_proxy"]
    fields: type[MetadataFields]


def load_channel_metadata() -> ProxyMetadata:
    """Pair the live proxy's field constants with its Redis key prefix."""
    try:
        from apps.proxy.live_proxy.constants import (  # ty: ignore[import-not-found]  # Runtime only.
            ChannelMetadataField,
        )
    except ImportError as exc:
        if exc.name not in {"apps.proxy.live_proxy", "apps.proxy.live_proxy.constants"}:
            raise
        from apps.proxy.ts_proxy.constants import (  # ty: ignore[import-not-found]  # Runtime only.
            ChannelMetadataField as LegacyMetadataField,
        )

        return ProxyMetadata("ts_proxy", LegacyMetadataField)
    return ProxyMetadata("live", ChannelMetadataField)


def build_timeshift_stats_data(redis_client: RedisClient | None) -> Mapping[str, Any]:
    """Read the catch-up session snapshot using Dispatcharr's existing helper."""
    from apps.timeshift.stats import (  # ty: ignore[import-not-found]  # Dispatcharr only.
        build_timeshift_stats_data as build,
    )

    return build(redis_client)


def dispatcharr_version() -> str:
    """Return the runtime version, or 'unknown' in a standalone process."""
    try:
        from version import __version__  # ty: ignore[import-not-found]  # Dispatcharr only.
    except ModuleNotFoundError as exc:
        if exc.name != "version":
            raise
        return "unknown"
    return __version__


def require_outbound_network() -> None:
    """Apply Dispatcharr's own guard for the transport's private no-redirect opener."""
    try:
        from apps.plugins.context import (  # ty: ignore[import-not-found]  # Dispatcharr only.
            require_plugin_capability,
        )
    except ModuleNotFoundError as exc:
        if exc.name != "apps":
            raise
        return  # Standalone OTLP tooling runs without Dispatcharr.
    require_plugin_capability("outbound_network")
