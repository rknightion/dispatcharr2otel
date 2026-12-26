"""Dispatcharr inventory and Celery queue snapshots."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from urllib.parse import urlsplit

from .. import _dispatcharr
from .. import _semconv as sem
from .._dispatcharr import Models, RedisClient
from ..config import RuntimeConfig
from ..otlp import Attributes, StopEvent
from . import MetricBuffer, integer, mapping, number, read_batches, text

_EPG_STATUSES = (
    sem.VALUE_DISPATCHARR_EPG_SOURCE_STATUS_IDLE,
    sem.VALUE_DISPATCHARR_EPG_SOURCE_STATUS_FETCHING,
    sem.VALUE_DISPATCHARR_EPG_SOURCE_STATUS_PARSING,
    sem.VALUE_DISPATCHARR_EPG_SOURCE_STATUS_SUCCESS,
    sem.VALUE_DISPATCHARR_EPG_SOURCE_STATUS_ERROR,
    sem.VALUE_DISPATCHARR_EPG_SOURCE_STATUS_DISABLED,
)
_ACCOUNT_STATUSES = (*_EPG_STATUSES, sem.VALUE_DISPATCHARR_M3U_ACCOUNT_STATUS_PENDING_SETUP)
_HOST = re.compile(r"[a-z0-9.:_-]{1,253}")


@contextmanager
def orm_models() -> Generator[Models]:
    """Open the lazy runtime model seam and clean the calling thread on every exit."""
    try:
        yield _dispatcharr.load_models()
    finally:
        _dispatcharr.close_old_connections()


def _source_host(url: str | None) -> str:
    if not url:
        return ""
    try:
        split = urlsplit(url)
        host = split.hostname or ""
        if split.scheme in {"http", "https"} and _HOST.fullmatch(host):
            return host
    except ValueError:
        pass
    return ""


def _status(value: str, statuses: tuple[str, ...], *, active: bool) -> str:
    return (value if value in statuses else statuses[0]) if active else "disabled"


def collect_accounts(out: MetricBuffer, models: Models, config: RuntimeConfig) -> None:
    counts: Counter[str] = Counter(dict.fromkeys(_ACCOUNT_STATUSES, 0))
    accounts = models.M3UAccount.objects.exclude(name__iexact="custom").annotate(
        stream_count=_dispatcharr.count_related("streams")
    )
    for account in accounts:
        status = _status(account.status, _ACCOUNT_STATUSES, active=account.is_active)
        counts[status] += 1
        attrs: Attributes = (
            (sem.ATTR_DISPATCHARR_M3U_ACCOUNT_NAME, text(account.name)),
            (sem.ATTR_DISPATCHARR_M3U_ACCOUNT_STATUS, status),
        )
        if account.account_type in {
            sem.VALUE_DISPATCHARR_M3U_ACCOUNT_TYPE_STD,
            sem.VALUE_DISPATCHARR_M3U_ACCOUNT_TYPE_XC,
        }:
            attrs += ((sem.ATTR_DISPATCHARR_M3U_ACCOUNT_TYPE, account.account_type),)
        if config.include_source_urls and (host := _source_host(account.server_url)):
            attrs += ((sem.ATTR_SERVER_ADDRESS, host),)
        out.add(sem.METRIC_DISPATCHARR_M3U_ACCOUNT_STATUS, "{status}", 1, attrs)
        out.add(sem.METRIC_DISPATCHARR_M3U_ACCOUNT_STREAMS, "{stream}", account.stream_count, attrs)
    for status, count in counts.items():
        out.add(
            sem.METRIC_DISPATCHARR_M3U_ACCOUNT_COUNT,
            "{account}",
            count,
            ((sem.ATTR_DISPATCHARR_M3U_ACCOUNT_STATUS, status),),
        )


def collect_profiles(
    out: MetricBuffer, models: Models, redis: RedisClient | None, stop: StopEvent
) -> None:
    profiles = models.M3UAccountProfile.objects.select_related("m3u_account").exclude(
        m3u_account__name__iexact="custom"
    )
    for profile, raw in read_batches(
        redis, "get", profiles, lambda profile: f"profile_connections:{profile.id}", stop
    ):
        attrs: Attributes = (
            (sem.ATTR_DISPATCHARR_M3U_ACCOUNT_NAME, text(profile.m3u_account.name)),
            (sem.ATTR_DISPATCHARR_M3U_PROFILE_NAME, text(profile.name)),
        )
        limit = profile.max_streams
        out.add(sem.METRIC_DISPATCHARR_M3U_PROFILE_CONNECTIONS_LIMIT, "{connection}", limit, attrs)
        if redis is not None:
            current = 0 if raw is None else integer(raw)
            out.add(sem.METRIC_DISPATCHARR_M3U_PROFILE_CONNECTIONS, "{connection}", current, attrs)
            if current is not None and limit > 0:
                out.add(
                    sem.METRIC_DISPATCHARR_M3U_PROFILE_CONNECTIONS_UTILIZATION,
                    "1",
                    current / limit,
                    attrs,
                )
        if profile.m3u_account.account_type == sem.VALUE_DISPATCHARR_M3U_ACCOUNT_TYPE_XC:
            info = mapping(mapping(profile.custom_properties).get("user_info"))
            expiry = number(info.get("exp_date"))
            days = max(0.0, (expiry - out.now) / 86400) if expiry and expiry > 0 else -1.0
            out.add(sem.METRIC_DISPATCHARR_M3U_PROFILE_EXPIRY, "d", days, attrs)


def collect_channels(out: MetricBuffer, models: Models, config: RuntimeConfig) -> None:
    out.add(sem.METRIC_DISPATCHARR_CHANNEL_COUNT, "{channel}", models.Channel.objects.count())
    out.add(
        sem.METRIC_DISPATCHARR_CHANNEL_GROUP_COUNT, "{group}", models.ChannelGroup.objects.count()
    )
    if not config.include_channel_info:
        return
    sources = Counter(models.ChannelStream.objects.values_list("channel_id", flat=True).iterator())
    for channel in models.Channel.objects.select_related("channel_group").iterator():
        attrs: Attributes = ((sem.ATTR_DISPATCHARR_CHANNEL_NAME, text(channel.name)),)
        if (num := number(channel.channel_number)) is not None:
            attrs += ((sem.ATTR_DISPATCHARR_CHANNEL_NUMBER, num),)
        if channel.channel_group:
            attrs += ((sem.ATTR_DISPATCHARR_CHANNEL_GROUP, text(channel.channel_group.name)),)
        out.add(sem.METRIC_DISPATCHARR_CHANNEL_SOURCES, "{stream}", sources[channel.id], attrs)
        out.add(sem.METRIC_DISPATCHARR_CHANNEL_CATCHUP_WINDOW, "d", channel.catchup_days, attrs)


def collect_epg(out: MetricBuffer, models: Models) -> None:
    counts: Counter[str] = Counter(dict.fromkeys(_EPG_STATUSES, 0))
    for source in models.EPGSource.objects.exclude(
        source_type=sem.VALUE_DISPATCHARR_EPG_SOURCE_TYPE_DUMMY
    ):
        status = _status(source.status, _EPG_STATUSES, active=source.is_active)
        counts[status] += 1
        attrs: Attributes = (
            (sem.ATTR_DISPATCHARR_EPG_SOURCE_NAME, text(source.name)),
            (sem.ATTR_DISPATCHARR_EPG_SOURCE_STATUS, status),
        )
        if source.source_type in {
            sem.VALUE_DISPATCHARR_EPG_SOURCE_TYPE_XMLTV,
            sem.VALUE_DISPATCHARR_EPG_SOURCE_TYPE_SCHEDULES_DIRECT,
        }:
            attrs += ((sem.ATTR_DISPATCHARR_EPG_SOURCE_TYPE, source.source_type),)
        out.add(sem.METRIC_DISPATCHARR_EPG_SOURCE_STATUS, "{status}", 1, attrs)
        out.add(sem.METRIC_DISPATCHARR_EPG_SOURCE_PRIORITY, "{priority}", source.priority, attrs)
    for status, count in counts.items():
        out.add(
            sem.METRIC_DISPATCHARR_EPG_SOURCE_COUNT,
            "{source}",
            count,
            ((sem.ATTR_DISPATCHARR_EPG_SOURCE_STATUS, status),),
        )


def collect_users(out: MetricBuffer, models: Models, active: Mapping[int, int] | None) -> None:
    # Like the reference exporter, cover active accounts with Xtream access.
    users = (
        models.User.objects.filter(is_active=True, custom_properties__xc_password__isnull=False)
        .exclude(custom_properties__xc_password__in=[None, ""])
        .values_list("id", "username", "user_level", "date_joined", "stream_limit")
    )
    for user_id, username, level, joined, limit in users:
        attrs: Attributes = ((sem.ATTR_USER_NAME, text(username)),)
        out.add(
            sem.METRIC_DISPATCHARR_USER_INFO,
            "{info}",
            1,
            (*attrs, (sem.ATTR_USER_ID, str(user_id)), (sem.ATTR_DISPATCHARR_USER_LEVEL, level)),
        )
        out.add(
            sem.METRIC_DISPATCHARR_USER_JOINED_TIME,
            "s",
            int(joined.timestamp()) if joined else 0,
            attrs,
        )
        out.add(sem.METRIC_DISPATCHARR_USER_STREAM_LIMIT, "{stream}", limit, attrs)
        if active is not None:
            out.add(
                sem.METRIC_DISPATCHARR_USER_ACTIVE_STREAMS,
                "{stream}",
                active.get(user_id, 0),
                attrs,
            )


def collect_plugins(out: MetricBuffer, models: Models) -> None:
    counts = {False: 0, True: 0}
    for plugin in models.PluginConfig.objects.all():
        counts[plugin.enabled] += 1
        out.add(
            sem.METRIC_DISPATCHARR_PLUGIN_INFO,
            "{info}",
            1,
            (
                (sem.ATTR_DISPATCHARR_PLUGIN_KEY, text(plugin.key)),
                (sem.ATTR_DISPATCHARR_PLUGIN_VERSION, text(plugin.version)),
                (sem.ATTR_DISPATCHARR_PLUGIN_ENABLED, plugin.enabled),
            ),
        )
    for enabled, count in counts.items():
        out.add(
            sem.METRIC_DISPATCHARR_PLUGIN_COUNT,
            "{plugin}",
            count,
            ((sem.ATTR_DISPATCHARR_PLUGIN_ENABLED, enabled),),
        )

    repos = models.PluginRepo.objects.all()
    out.add(sem.METRIC_DISPATCHARR_PLUGIN_REPO_COUNT, "{repo}", len(repos))
    for repo in repos:
        out.add(
            sem.METRIC_DISPATCHARR_PLUGIN_REPO_LAST_FETCH_TIME,
            "s",
            int(repo.last_fetched.timestamp()) if repo.last_fetched else 0,
            ((sem.ATTR_DISPATCHARR_PLUGIN_REPO_NAME, text(repo.name)),),
        )


def collect_celery(out: MetricBuffer, redis: RedisClient | None) -> None:
    if redis is not None:
        for queue in ("celery", "plugins", "dvr"):
            out.add(
                sem.METRIC_DISPATCHARR_CELERY_QUEUE_DEPTH,
                "{task}",
                integer(redis.llen(queue)),
                ((sem.ATTR_MESSAGING_DESTINATION_NAME, queue),),
            )
