# ruff: noqa: E501 - PromQL, LogQL and TraceQL strings stay whole so they can be pasted into Explore.
"""Generate the example Grafana dashboard for dispatcharr2otel.

Emits deploy/grafana/dispatcharr.json, a Grafana dashboard schema v2 resource with tabs,
for `gcx resources push`. Edit this generator, not the emitted JSON:

    just gen-dashboard
    gcx resources push -p deploy/grafana/dispatcharr.json --omit-manager-fields

Queries use the names an OpenTelemetry-compatible Prometheus receiver stores (see the
migration table in docs/reference/telemetry.md): dots become underscores, units add a
suffix such as _seconds or _bytes, and counters end in _total. Every metric carries
job="<service.namespace>/<service.name>", or just the service name with no namespace.

Logs select service_instance_id=~".+" because only the plugin's OTLP stream carries it,
which keeps a Docker log collector's copy of the same container output out of the panels.

Panels that legitimately show no data:
  * Per-user metrics cover only active users with an Xtream password.
  * Speed test and stream usage panels need the Packet Slapper and Stream Usage plugins
    and the matching integration settings.
  * Stream and client panels are empty while nothing is playing.
  * Only Xtream profiles report expiry. An unreported expiry is shown as Unknown.
  * Frames per second and buffering speed need a stream profile that runs FFmpeg.
"""

from __future__ import annotations

import copy
import json
import os
import sys

OUT = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "deploy",
    "grafana",
    "dispatcharr.json",
)

PROM = "${ds_prometheus}"
LOKI = "${ds_loki}"
TEMPO = "${ds_tempo}"
UID = "dispatcharr-overview"
VIZ_VERSION = "13.2.0"

SEL = 'job="$job"'
LOGS = '{service_name="$service", service_instance_id=~".+"}'
SVC = 'resource.service.name = "$service"'
# Resource labels every OTLP metric carries; hidden from tables.
JUNK = [
    "Time",
    "__name__",
    "job",
    "instance",
    "service_instance_id",
    "service_name",
    "service_version",
    "deployment_environment_name",
    "Value",
]

_elements: dict = {}
_next_id = [1]


def _panel(
    title,
    viz,
    options=None,
    defaults=None,
    queries=None,
    description="",
    overrides=None,
    transformations=None,
):
    pid = _next_id[0]
    _next_id[0] += 1
    name = f"panel-{pid}"
    # refIds by position: two queries sharing "A" render as "No data" with a badge.
    for i, query in enumerate(queries or []):
        query["spec"]["refId"] = chr(ord("A") + i)
    _elements[name] = {
        "kind": "Panel",
        "spec": {
            "data": {
                "kind": "QueryGroup",
                "spec": {
                    "queries": queries or [],
                    "queryOptions": {},
                    "transformations": transformations or [],
                },
            },
            "description": description,
            "id": pid,
            "links": [],
            "title": title,
            "vizConfig": {
                "group": viz,
                "kind": "VizConfig",
                "version": VIZ_VERSION,
                "spec": {
                    "fieldConfig": {"defaults": defaults or {}, "overrides": overrides or []},
                    "options": options or {},
                },
            },
        },
    }
    return name


def _query(ds, group, spec):
    return {
        "kind": "PanelQuery",
        "spec": {
            "hidden": False,
            "refId": "A",
            "query": {
                "datasource": {"name": ds},
                "group": group,
                "kind": "DataQuery",
                "spec": spec,
                "version": "v0",
            },
        },
    }


def q(expr, legend="", instant=False, table=False):
    spec = {
        "expr": expr,
        "legendFormat": legend,
        "instant": instant or table,
        "range": not (instant or table),
    }
    if table:
        spec["format"] = "table"
    return _query(PROM, "prometheus", spec)


def lq(expr, legend=""):
    return _query(LOKI, "loki", {"expr": expr, "legendFormat": legend, "queryType": "range"})


def tq(query):
    return _query(
        TEMPO,
        "tempo",
        {"query": query, "queryType": "traceql", "limit": 30, "tableType": "traces"},
    )


def tmq(query, legend=""):
    return _query(
        TEMPO,
        "tempo",
        {
            "query": query,
            "queryType": "traceql",
            "metricsQueryType": "range",
            "legendFormat": legend,
        },
    )


def thresholds(steps):
    return {"mode": "absolute", "steps": steps}


GREEN = {"color": "green", "value": None}
TEXT = {"color": "text", "value": None}
RED0 = [GREEN, {"color": "red", "value": 1}]

LEGEND_TABLE = {
    "calcs": ["lastNotNull", "max"],
    "displayMode": "table",
    "showLegend": True,
}
LEGEND_RIGHT = {**LEGEND_TABLE, "placement": "right", "width": 280}
LEGEND_BOTTOM = {**LEGEND_TABLE, "placement": "bottom"}


def stat(
    title,
    expr,
    *,
    unit="none",
    steps=None,
    description="",
    decimals=None,
    legend="",
    colormode="value",
    mappings=None,
    textmode="auto",
):
    defaults = {
        "thresholds": thresholds(steps or [TEXT]),
        "unit": unit,
        "mappings": mappings or [],
        "color": {"mode": "thresholds"},
    }
    if decimals is not None:
        defaults["decimals"] = decimals
    opts = {
        "colorMode": colormode,
        "graphMode": "none",
        "justifyMode": "auto",
        "orientation": "auto",
        "textMode": textmode,
        "wideLayout": True,
        "showPercentChange": False,
        "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
    }
    return _panel(title, "stat", opts, defaults, [q(expr, legend, instant=True)], description)


def ts(
    title,
    queries,
    *,
    unit="none",
    description="",
    fill=10,
    stack=False,
    bars=False,
    overrides=None,
):
    defaults = {
        "color": {"mode": "palette-classic"},
        "unit": "short" if unit == "none" else unit,
        "thresholds": thresholds([GREEN]),
        "mappings": [],
        "custom": {
            "drawStyle": "bars" if bars else "line",
            "fillOpacity": 60 if bars else fill,
            "lineWidth": 1,
            "spanNulls": False,
            "showPoints": "never",
            "lineInterpolation": "linear",
            "gradientMode": "none",
            "stacking": {"group": "A", "mode": "normal" if stack else "none"},
            "axisPlacement": "auto",
            "thresholdsStyle": {"mode": "off"},
        },
    }
    opts = {"legend": LEGEND_RIGHT, "tooltip": {"mode": "multi", "sort": "desc"}}
    return _panel(title, "timeseries", opts, defaults, queries, description, overrides)


def _transform(name, options):
    # v2 wraps each transformation; the v1 {"id", "options"} shape is silently ignored.
    return {"group": name, "kind": "Transformation", "spec": {"options": options}}


def table(title, queries, *, rename=None, description="", overrides=None, sort=None):
    exclude = dict.fromkeys(JUNK, True)
    for k in rename or {}:
        exclude.pop(k, None)
    transforms = []
    if len(queries) > 1:
        transforms.append(_transform("merge", {}))
    transforms.append(
        _transform(
            "organize", {"excludeByName": exclude, "renameByName": rename or {}, "indexByName": {}}
        )
    )
    defaults = {
        "custom": {"align": "auto", "cellOptions": {"type": "auto"}, "filterable": True},
        "thresholds": thresholds([TEXT]),
        "mappings": [],
    }
    opts = {"cellHeight": "sm", "showHeader": True, "footer": {"show": False}}
    if sort:
        opts["sortBy"] = [{"displayName": sort[0], "desc": sort[1]}]
    return _panel(title, "table", opts, defaults, queries, description, overrides, transforms)


def bargauge(
    title, expr, legend, *, unit="none", steps=None, description="", maxval=None, mappings=None
):
    defaults = {
        # Grafana hides the name of a lone gauge unless the panel sets a display name.
        "displayName": legend.replace("{{", "${__field.labels.").replace("}}", "}"),
        "unit": unit,
        "thresholds": thresholds(steps or [GREEN]),
        "mappings": mappings or [],
        "color": {"mode": "thresholds"},
        "min": 0,
    }
    if maxval is not None:
        defaults["max"] = maxval
    opts = {
        "displayMode": "gradient",
        "orientation": "horizontal",
        "showUnfilled": True,
        "valueMode": "color",
        "namePlacement": "auto",
        "sizing": "manual",
        "minVizHeight": 24,
        "maxVizHeight": 48,
        "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
    }
    return _panel(title, "bargauge", opts, defaults, [q(expr, legend, instant=True)], description)


def logs(title, expr, description=""):
    opts = {
        "enableLogDetails": True,
        "showLabels": False,
        "showTime": True,
        "sortOrder": "Descending",
        "wrapLogMessage": True,
        "dedupStrategy": "none",
        "prettifyLogMessage": False,
        "enableInfiniteScrolling": True,
    }
    return _panel(title, "logs", opts, {}, [lq(expr)], description)


def traces(title, query, description=""):
    return _panel(
        title,
        "table",
        {"cellHeight": "sm", "showHeader": True},
        {},
        [tq(query)],
        description,
    )


def dup(name):
    """Copy an element under a new name: one element referenced from two tabs shares panel state."""
    pid = _next_id[0]
    _next_id[0] += 1
    new = f"panel-{pid}"
    _elements[new] = copy.deepcopy(_elements[name])
    _elements[new]["spec"]["id"] = pid
    return new


def grid(rows):
    """rows: list of (height, [(element_name, width), ...])."""
    items, y = [], 0
    for height, cells in rows:
        x = 0
        for name, width in cells:
            viz = _elements[name]["spec"]["vizConfig"]
            if viz["group"] == "timeseries" and width <= 12:
                viz["spec"]["options"]["legend"] = LEGEND_BOTTOM
            items.append(
                {
                    "kind": "GridLayoutItem",
                    "spec": {
                        "element": {"kind": "ElementReference", "name": name},
                        "height": height,
                        "width": width,
                        "x": x,
                        "y": y,
                    },
                }
            )
            x += width
        y += height
    return {"kind": "GridLayout", "spec": {"items": items}}


def row(title, rows, *, collapse=False):
    return {
        "kind": "RowsLayoutRow",
        "spec": {
            "title": title,
            "collapse": collapse,
            "hideHeader": not title,
            "layout": grid(rows),
        },
    }


def tab(title, rows):
    return {
        "kind": "TabsLayoutTab",
        "spec": {"title": title, "layout": {"kind": "RowsLayout", "spec": {"rows": rows}}},
    }


def sum0(expr):
    return f"sum({expr}) or vector(0)"


UPDOWN = [
    {
        "type": "value",
        "options": {
            "0": {"text": "Not reporting", "color": "red", "index": 0},
            "1": {"text": "Reporting", "color": "green", "index": 1},
        },
    }
]

# ---------------------------------------------------------------------------
# Overview
# ---------------------------------------------------------------------------

o_up = stat(
    "Plugin",
    f"max(last_over_time(dispatcharr_instance_info{{{SEL}}}[5m])) or vector(0)",
    mappings=UPDOWN,
    colormode="background",
    steps=[{"color": "red", "value": None}, {"color": "green", "value": 1}],
    description="Whether dispatcharr2otel has pushed its instance metric in the last five minutes.",
)
o_ver = stat(
    "Dispatcharr version",
    f"dispatcharr_instance_info{{{SEL}}}",
    legend="{{service_version}}",
    textmode="name",
    description="Running Dispatcharr version reported by the plugin.",
)
o_streams = stat(
    "Active streams",
    sum0(f"dispatcharr_stream_active{{{SEL}}}"),
    steps=[TEXT],
    description="Live, VOD and timeshift proxy streams.",
)
o_clients = stat(
    "Active clients",
    sum0(f"dispatcharr_client_active{{{SEL}}}"),
    description="Connected proxy clients across every stream.",
)
o_slots = stat(
    "Provider slots",
    f"max(dispatcharr_m3u_profile_connections_utilization_ratio{{{SEL}}}) or vector(0)",
    unit="percentunit",
    decimals=0,
    colormode="background",
    steps=[GREEN, {"color": "yellow", "value": 0.75}, {"color": "red", "value": 1}],
    description="Highest M3U profile connection utilisation. 100% means the next tune on that profile has no free slot.",
)
o_channels = stat("Channels", f"max(dispatcharr_channel_count{{{SEL}}})")
o_errors = stat(
    "M3U and EPG errors",
    f'(sum(dispatcharr_m3u_account_count{{{SEL}, dispatcharr_m3u_account_status="error"}}) or vector(0)) + '
    f'(sum(dispatcharr_epg_source_count{{{SEL}, dispatcharr_epg_source_status="error"}}) or vector(0))',
    steps=RED0,
    colormode="background",
)
o_backlog = stat(
    "Celery backlog",
    sum0(f"dispatcharr_celery_queue_depth{{{SEL}}}"),
    steps=[GREEN, {"color": "yellow", "value": 10}, {"color": "red", "value": 100}],
    description="Waiting tasks across the celery, plugins and dvr queues.",
)
o_streams_ts = ts(
    "Streams and clients",
    [
        q(
            f"sum by (dispatcharr_stream_type) (dispatcharr_stream_active{{{SEL}}})",
            "{{dispatcharr_stream_type}} streams",
        ),
        q(f"sum(dispatcharr_client_active{{{SEL}}})", "clients"),
    ],
    description="Proxy streams by type and the total number of connected clients.",
)
M3U_DETAIL = "Requires 'M3U statistics' in Dispatcharr2OTel."
EPG_DETAIL = "Requires 'EPG statistics' in Dispatcharr2OTel."
PLUGIN_DETAIL = "Requires 'Plugin statistics' in Dispatcharr2OTel."
CLIENT_DETAIL = (
    "Requires 'Client statistics' in Dispatcharr2OTel. Empty while no clients are connected."
)
LOGS_DETAIL = "Requires 'Export OTLP logs' in Dispatcharr2OTel."
IDLE_STREAM = "Empty while nothing is playing."

o_slots_ts = ts(
    "Provider connections vs limit",
    [
        q(
            f"dispatcharr_m3u_profile_connections{{{SEL}}}",
            "{{dispatcharr_m3u_account_name}} / {{dispatcharr_m3u_profile_name}} in use",
        ),
        q(
            f"dispatcharr_m3u_profile_connections_limit{{{SEL}}}",
            "{{dispatcharr_m3u_account_name}} / {{dispatcharr_m3u_profile_name}} limit",
        ),
    ],
    description=M3U_DETAIL,
    overrides=[
        {
            "matcher": {"id": "byRegexp", "options": ".* limit"},
            "properties": [
                {"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [10, 10]}},
                {"id": "custom.fillOpacity", "value": 0},
            ],
        }
    ],
)
o_bitrate = ts(
    "Stream bitrate",
    [
        q(
            f'dispatcharr_stream_bitrate_bit_per_second{{{SEL}, dispatcharr_stream_bitrate_kind="current"}}',
            "{{dispatcharr_channel_number}} {{dispatcharr_channel_name}}",
        )
    ],
    unit="bps",
    description=IDLE_STREAM,
)
o_events = ts(
    "SystemEvents",
    [
        lq(
            f'sum by (event_name) (count_over_time({LOGS} | event_name=~".+" [$__auto]))',
            "{{event_name}}",
        )
    ],
    bars=True,
    stack=True,
    description=f"Dispatcharr SystemEvents exported as OTLP logs. {LOGS_DETAIL}",
)
o_clients_tbl = table(
    "Who is watching",
    [q(f"dispatcharr_client_info{{{SEL}}}", table=True)],
    rename={
        "dispatcharr_channel_number": "Channel",
        "dispatcharr_client_device": "Device",
        "dispatcharr_stream_type": "Type",
        "user_name": "User",
        "user_agent_name": "Client app",
    },
    description=f"One row per connected client. Device names come from the plugin's client identity policy. {CLIENT_DETAIL}",
)

# ---------------------------------------------------------------------------
# Streams and clients
# ---------------------------------------------------------------------------

s_active = ts(
    "Active streams by type",
    [
        q(
            f"sum by (dispatcharr_stream_type) (dispatcharr_stream_active{{{SEL}}})",
            "{{dispatcharr_stream_type}}",
        )
    ],
    stack=True,
    fill=30,
    description=IDLE_STREAM,
)
s_clients = ts(
    "Clients per stream",
    [
        q(
            f"dispatcharr_stream_clients{{{SEL}}}",
            "{{dispatcharr_channel_number}} {{dispatcharr_channel_name}}",
        )
    ],
    stack=True,
    fill=30,
    description=IDLE_STREAM,
)
s_bitrate = ts(
    "Stream bitrate (current and average)",
    [
        q(
            f'dispatcharr_stream_bitrate_bit_per_second{{{SEL}, dispatcharr_stream_bitrate_kind="current"}}',
            "{{dispatcharr_channel_name}} current",
        ),
        q(
            f'dispatcharr_stream_bitrate_bit_per_second{{{SEL}, dispatcharr_stream_bitrate_kind="avg"}}',
            "{{dispatcharr_channel_name}} avg",
        ),
    ],
    unit="bps",
    description=IDLE_STREAM,
)
s_ingress = ts(
    "Stream throughput (from transferred bytes)",
    [
        q(
            f"sum by (dispatcharr_channel_name) (deriv(dispatcharr_stream_transfer_bytes{{{SEL}}}[$__rate_interval])) > 0",
            "{{dispatcharr_channel_name}}",
        )
    ],
    unit="Bps",
    description="Rate of change of each stream's transferred-bytes gauge. The gauge resets when a stream ends.",
)
s_buffer = ts(
    "Buffering speed",
    [
        q(
            f'{{__name__=~"dispatcharr_stream_buffering_speed.*", {SEL}}}',
            "{{dispatcharr_channel_name}}",
        )
    ],
    unit="percentunit",
    description="Buffering speed relative to real time; below 100% means the source is falling behind. Requires a stream profile that runs FFmpeg.",
)
s_fps = ts(
    "Frames per second",
    [q(f'{{__name__=~"dispatcharr_stream_fps.*", {SEL}}}', "{{dispatcharr_channel_name}}")],
    unit="fps",
    description="Requires a stream profile that runs FFmpeg.",
)
s_failover = ts(
    "Failover index and available sources",
    [
        q(
            f"dispatcharr_stream_failover_index{{{SEL}}}",
            "{{dispatcharr_channel_name}} source index",
        ),
        q(
            f"dispatcharr_stream_available{{{SEL}}}",
            "{{dispatcharr_channel_name}} sources available",
        ),
    ],
    description="Index 0 is the primary source. A rising index means the channel has failed over.",
)
s_uptime = bargauge(
    "Stream uptime",
    f"dispatcharr_stream_uptime_seconds{{{SEL}}}",
    "{{dispatcharr_channel_number}} {{dispatcharr_channel_name}}",
    unit="s",
    description=IDLE_STREAM,
)
s_meta = table(
    "Stream codecs and resolution",
    [q(f"dispatcharr_stream_metadata_info{{{SEL}}}", table=True)],
    rename={
        "dispatcharr_channel_number": "Channel",
        "dispatcharr_channel_name": "Name",
        "dispatcharr_m3u_profile_name": "Profile",
        "dispatcharr_stream_type": "Type",
        "dispatcharr_stream_codec_video": "Video",
        "dispatcharr_stream_codec_audio": "Audio",
        "dispatcharr_stream_resolution": "Resolution",
    },
    description=IDLE_STREAM,
)
c_rate = ts(
    "Client transfer rate",
    [
        q(
            f'dispatcharr_client_transfer_rate_bit_per_second{{{SEL}, dispatcharr_rate_kind="current"}}',
            "{{dispatcharr_client_device}} ch {{dispatcharr_channel_number}} current",
        ),
        q(
            f'dispatcharr_client_transfer_rate_bit_per_second{{{SEL}, dispatcharr_rate_kind="avg"}}',
            "{{dispatcharr_client_device}} ch {{dispatcharr_channel_number}} avg",
        ),
    ],
    unit="bps",
    description=CLIENT_DETAIL,
)
c_dur = bargauge(
    "Client connection duration",
    f"dispatcharr_client_connection_duration_seconds{{{SEL}}}",
    "{{dispatcharr_client_device}} ch {{dispatcharr_channel_number}}",
    unit="s",
    description=CLIENT_DETAIL,
)
c_bytes = ts(
    "Bytes sent per client",
    [
        q(
            f"dispatcharr_client_transfer_bytes{{{SEL}}}",
            "{{dispatcharr_client_device}} ch {{dispatcharr_channel_number}}",
        )
    ],
    unit="bytes",
    description=CLIENT_DETAIL,
)
c_apps = ts(
    "Clients by app and device",
    [
        q(
            f"sum by (user_agent_name, dispatcharr_client_device) (dispatcharr_client_active{{{SEL}}})",
            "{{user_agent_name}} on {{dispatcharr_client_device}}",
        )
    ],
    stack=True,
    fill=30,
    description=CLIENT_DETAIL,
)

# ---------------------------------------------------------------------------
# Providers and guide
# ---------------------------------------------------------------------------

p_util = bargauge(
    "Profile utilisation",
    f"dispatcharr_m3u_profile_connections_utilization_ratio{{{SEL}}}",
    "{{dispatcharr_m3u_account_name}} / {{dispatcharr_m3u_profile_name}}",
    unit="percentunit",
    maxval=1,
    steps=[GREEN, {"color": "yellow", "value": 0.75}, {"color": "red", "value": 1}],
    description=M3U_DETAIL,
)
p_expiry = bargauge(
    "Profile expiry",
    f'{{__name__=~"dispatcharr_m3u_profile_expiry.*", {SEL}}}',
    "{{dispatcharr_m3u_account_name}} / {{dispatcharr_m3u_profile_name}}",
    unit="d",
    steps=[
        {"color": "red", "value": None},
        {"color": "yellow", "value": 7},
        {"color": "green", "value": 30},
    ],
    mappings=[
        {"type": "value", "options": {"-1": {"text": "Unknown", "color": "gray", "index": 0}}}
    ],
    description="Days until each Xtream profile's subscription expires. Expired subscriptions show zero days. Unknown means the provider did not report a usable expiry date.",
)
p_status = table(
    "M3U accounts",
    [q(f"dispatcharr_m3u_account_streams{{{SEL}}}", table=True)],
    rename={
        "dispatcharr_m3u_account_name": "Account",
        "dispatcharr_m3u_account_status": "Status",
        "dispatcharr_m3u_account_type": "Type",
        "server_address": "Server",
        "Value": "Streams",
    },
    overrides=[
        {
            "matcher": {"id": "byName", "options": "Status"},
            "properties": [
                {"id": "custom.cellOptions", "value": {"type": "color-background"}},
                {
                    "id": "mappings",
                    "value": [
                        {
                            "type": "value",
                            "options": {
                                "success": {"color": "green", "index": 0},
                                "error": {"color": "red", "index": 1},
                                "disabled": {"color": "gray", "index": 2},
                            },
                        }
                    ],
                },
            ],
        }
    ],
    description=M3U_DETAIL,
)
p_count = ts(
    "M3U accounts by status",
    [
        q(
            f"sum by (dispatcharr_m3u_account_status) (dispatcharr_m3u_account_count{{{SEL}}}) > 0",
            "{{dispatcharr_m3u_account_status}}",
        )
    ],
    stack=True,
    fill=40,
    description=M3U_DETAIL,
)
p_streams = ts(
    "Streams per account",
    [q(f"dispatcharr_m3u_account_streams{{{SEL}}}", "{{dispatcharr_m3u_account_name}}")],
    description=M3U_DETAIL,
)
p_refresh = ts(
    "M3U refresh results",
    [
        lq(
            f'sum by (dispatcharr_m3u_account_name) (sum_over_time({LOGS} | event_name="dispatcharr.m3u.refresh" | unwrap dispatcharr_m3u_streams_processed [$__auto]))',
            "{{dispatcharr_m3u_account_name}} processed",
        ),
        lq(
            f'sum (count_over_time({LOGS} | event_name="dispatcharr.m3u.error" [$__auto]))',
            "refresh errors",
        ),
    ],
    bars=True,
    description=f"Streams processed per refresh, from m3u_refresh SystemEvents. {LOGS_DETAIL}",
)
e_status = table(
    "EPG sources",
    [q(f"dispatcharr_epg_source_priority{{{SEL}}}", table=True)],
    rename={
        "dispatcharr_epg_source_name": "Source",
        "dispatcharr_epg_source_status": "Status",
        "dispatcharr_epg_source_type": "Type",
        "Value": "Priority",
    },
    overrides=[
        {
            "matcher": {"id": "byName", "options": "Status"},
            "properties": [
                {"id": "custom.cellOptions", "value": {"type": "color-background"}},
                {
                    "id": "mappings",
                    "value": [
                        {
                            "type": "value",
                            "options": {
                                "success": {"color": "green", "index": 0},
                                "error": {"color": "red", "index": 1},
                                "disabled": {"color": "gray", "index": 2},
                            },
                        }
                    ],
                },
            ],
        }
    ],
    description=EPG_DETAIL,
)
e_count = ts(
    "EPG sources by status",
    [
        q(
            f"sum by (dispatcharr_epg_source_status) (dispatcharr_epg_source_count{{{SEL}}}) > 0",
            "{{dispatcharr_epg_source_status}}",
        )
    ],
    stack=True,
    fill=40,
    description=EPG_DETAIL,
)
e_refresh = ts(
    "Guide refresh: programmes and unmapped channels",
    [
        lq(
            f'sum by (dispatcharr_epg_source_name) (sum_over_time({LOGS} | event_name="dispatcharr.epg.refresh" | unwrap dispatcharr_epg_programmes [$__auto]))',
            "{{dispatcharr_epg_source_name}} programmes",
        ),
        lq(
            f'sum by (dispatcharr_epg_source_name) (max_over_time({LOGS} | event_name="dispatcharr.epg.refresh" | unwrap dispatcharr_epg_channels_unmapped [$__auto]))',
            "{{dispatcharr_epg_source_name}} unmapped channels",
        ),
    ],
    bars=True,
    description=f"{LOGS_DETAIL} Empty until an EPG refresh completes.",
)

# ---------------------------------------------------------------------------
# Channels and plugins
# ---------------------------------------------------------------------------

CHANNEL_DETAIL = "Enable 'Per-channel source information' in Dispatcharr2OTel."
CHANNEL_COUNT_DETAIL = f"{CHANNEL_DETAIL} If the metric is absent, the count shows zero."

ch_count = stat("Channels", f"max(dispatcharr_channel_count{{{SEL}}})")
ch_groups = stat("Channel groups", f"max(dispatcharr_channel_group_count{{{SEL}}})")
ch_nosrc = stat(
    "Channels without a source",
    f"count(dispatcharr_channel_sources{{{SEL}}} == 0) or vector(0)",
    steps=[GREEN, {"color": "orange", "value": 1}],
    colormode="background",
    description=f"Channels with no stream source configured; they cannot play. {CHANNEL_COUNT_DETAIL}",
)
ch_catchup = stat(
    "Channels with catch-up",
    f"count(dispatcharr_channel_catchup_window_days{{{SEL}}} > 0) or vector(0)",
    description=CHANNEL_COUNT_DETAIL,
)
pl_enabled = stat(
    "Plugins enabled",
    f'sum(dispatcharr_plugin_count{{{SEL}, dispatcharr_plugin_enabled="true"}}) or vector(0)',
)
pl_disabled = stat(
    "Plugins disabled",
    f'sum(dispatcharr_plugin_count{{{SEL}, dispatcharr_plugin_enabled="false"}}) or vector(0)',
)
ch_tbl = table(
    "Channel sources",
    [q(f"dispatcharr_channel_sources{{{SEL}}}", table=True)],
    rename={
        "dispatcharr_channel_number": "Number",
        "dispatcharr_channel_name": "Channel",
        "dispatcharr_channel_group": "Group",
        "Value": "Sources",
    },
    sort=("Number", False),
    overrides=[
        {
            "matcher": {"id": "byName", "options": "Sources"},
            "properties": [
                {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                {
                    "id": "thresholds",
                    "value": thresholds(
                        [{"color": "red", "value": None}, {"color": "green", "value": 1}]
                    ),
                },
            ],
        }
    ],
    description=f"Per-channel source counts. {CHANNEL_DETAIL}",
)
ch_groups_bar = bargauge(
    "Channels per group",
    f"count by (dispatcharr_channel_group) (dispatcharr_channel_sources{{{SEL}}})",
    "{{dispatcharr_channel_group}}",
    description=CHANNEL_DETAIL,
)
pl_tbl = table(
    "Installed plugins",
    [q(f"dispatcharr_plugin_info{{{SEL}}}", table=True)],
    rename={
        "dispatcharr_plugin_key": "Plugin",
        "dispatcharr_plugin_version": "Version",
        "dispatcharr_plugin_enabled": "Enabled",
    },
    overrides=[
        {
            "matcher": {"id": "byName", "options": "Enabled"},
            "properties": [
                {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                {
                    "id": "mappings",
                    "value": [
                        {
                            "type": "value",
                            "options": {
                                "true": {"color": "green", "index": 0},
                                "false": {"color": "gray", "index": 1},
                            },
                        }
                    ],
                },
            ],
        }
    ],
    description=PLUGIN_DETAIL,
)
pl_repo = table(
    "Plugin repositories",
    [q(f"time() - dispatcharr_plugin_repo_last_fetch_time_seconds{{{SEL}}}", table=True)],
    rename={"dispatcharr_plugin_repo_name": "Repository", "Value": "Last fetch"},
    overrides=[
        {
            "matcher": {"id": "byName", "options": "Last fetch"},
            "properties": [
                {"id": "unit", "value": "s"},
                {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                {
                    "id": "thresholds",
                    "value": thresholds([GREEN, {"color": "orange", "value": 172800}]),
                },
            ],
        }
    ],
    description=f"Time since each plugin repository was last fetched. {PLUGIN_DETAIL}",
)

# ---------------------------------------------------------------------------
# Users and integrations
# ---------------------------------------------------------------------------

USER_DETAIL = (
    "Covers active users with an Xtream password. Enable 'Per-user statistics' in Dispatcharr2OTel."
)

u_tbl = table(
    "Xtream users",
    [q(f"dispatcharr_user_stream_limit{{{SEL}}}", table=True)],
    rename={"user_name": "User", "Value": "Stream limit"},
    description=USER_DETAIL,
)
u_active = ts(
    "Active streams per user",
    [
        q(f"dispatcharr_user_active_streams{{{SEL}}}", "{{user_name}}"),
        q(f"dispatcharr_user_stream_limit{{{SEL}}}", "{{user_name}} limit"),
    ],
    description=USER_DETAIL,
)
u_logins = ts(
    "Sign-ins",
    [
        lq(
            f'sum by (event_name) (count_over_time({LOGS} | event_name=~"dispatcharr.auth.*" [$__auto]))',
            "{{event_name}}",
        )
    ],
    bars=True,
    stack=True,
    description=f"{LOGS_DETAIL} Empty until sign-in events occur.",
    overrides=[
        {
            "matcher": {"id": "byName", "options": "dispatcharr.auth.login_failed"},
            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}}],
        }
    ],
)
u_dl = ts(
    "Playlist and guide downloads by client",
    [
        lq(
            f'sum by (user_agent_original) (count_over_time({LOGS} | event_name=~"dispatcharr.(m3u|epg).download" [$__auto]))',
            "{{user_agent_original}}",
        )
    ],
    bars=True,
    stack=True,
    description=f"{LOGS_DETAIL} Empty until playlist or guide downloads occur.",
)
u_blocked = ts(
    "Blocked playlist and guide requests",
    [
        lq(
            f'sum by (event_name, dispatcharr_event_reason) (count_over_time({LOGS} | event_name=~"dispatcharr.(m3u|epg).blocked" [$__auto]))',
            "{{event_name}} {{dispatcharr_event_reason}}",
        )
    ],
    bars=True,
    stack=True,
    description=f"{LOGS_DETAIL} Empty unless playlist or guide requests are blocked.",
)
STREAM_USAGE = "Requires the Stream Usage plugin with metric publishing on and 'Stream Usage statistics' enabled in Dispatcharr2OTel."
PACKET_SLAPPER = "Requires the Packet Slapper plugin with metric publishing on and 'Packet Slapper statistics' enabled in Dispatcharr2OTel."

i_usage = ts(
    "Stream usage: transfer rate",
    [
        q(
            f"sum by (network_io_direction) (rate(dispatcharr_usage_transfer_bytes_total{{{SEL}}}[$__rate_interval]))",
            "{{network_io_direction}}",
        )
    ],
    unit="Bps",
    description=STREAM_USAGE,
)
i_period = bargauge(
    "Stream usage by period",
    f"dispatcharr_usage_period_transfer_bytes{{{SEL}}}",
    "{{dispatcharr_usage_period}} {{network_io_direction}}",
    unit="bytes",
    description=STREAM_USAGE,
)
i_user = bargauge(
    "Stream usage by user (lifetime)",
    f'dispatcharr_usage_user_transfer_bytes_total{{{SEL}, network_io_direction="transmit"}}',
    "{{user_name}}",
    unit="bytes",
    description=STREAM_USAGE,
)
i_chan = bargauge(
    "Stream usage by channel (lifetime)",
    f'topk(15, dispatcharr_usage_channel_transfer_bytes_total{{{SEL}, network_io_direction="receive"}})',
    "{{dispatcharr_channel_name}}",
    unit="bytes",
    description=STREAM_USAGE,
)
i_bw = ts(
    "Speed test bandwidth",
    [
        q(
            f"dispatcharr_speedtest_bandwidth_bit_per_second{{{SEL}}}",
            "{{dispatcharr_speedtest_direction}}",
        )
    ],
    unit="bps",
    description=PACKET_SLAPPER,
)
i_lat = ts(
    "Speed test latency",
    [
        q(
            f"dispatcharr_speedtest_latency_seconds{{{SEL}}}",
            "{{dispatcharr_speedtest_latency_kind}}",
        )
    ],
    unit="s",
    description=PACKET_SLAPPER,
)
i_last = stat(
    "Last successful speed test",
    f"time() - dispatcharr_speedtest_last_success_time_seconds{{{SEL}}}",
    unit="s",
    steps=[GREEN, {"color": "orange", "value": 86400}],
    description=PACKET_SLAPPER,
)
i_ok = stat(
    "Last speed test attempt",
    f"dispatcharr_speedtest_last_attempt_success{{{SEL}}}",
    mappings=[
        {
            "type": "value",
            "options": {
                "0": {"text": "Failed", "color": "red", "index": 0},
                "1": {"text": "Succeeded", "color": "green", "index": 1},
            },
        }
    ],
    colormode="background",
    steps=[{"color": "red", "value": None}, {"color": "green", "value": 1}],
    description=PACKET_SLAPPER,
)
i_srv = table(
    "Speed test server",
    [q(f"dispatcharr_speedtest_server_info{{{SEL}}}", table=True)],
    rename={
        "dispatcharr_speedtest_server_name": "Server",
        "dispatcharr_speedtest_server_country": "Country",
        "dispatcharr_speedtest_isp": "ISP",
        "dispatcharr_speedtest_bufferbloat_grade": "Bufferbloat grade",
        "dispatcharr_speedtest_via_vpn": "Via VPN",
    },
    description=PACKET_SLAPPER,
)
i_loss = stat(
    "Speed test packet loss",
    f"dispatcharr_speedtest_packet_loss_ratio{{{SEL}}}",
    unit="percentunit",
    decimals=1,
    colormode="background",
    steps=[GREEN, {"color": "orange", "value": 0.01}, {"color": "red", "value": 0.05}],
    description=PACKET_SLAPPER,
)

# ---------------------------------------------------------------------------
# Events and logs
# ---------------------------------------------------------------------------

l_volume = ts(
    "Log volume by source and level",
    [
        lq(
            f"sum by (dispatcharr_log_source, detected_level) (count_over_time({LOGS} [$__auto]))",
            "{{dispatcharr_log_source}} {{detected_level}}",
        )
    ],
    bars=True,
    stack=True,
    description=LOGS_DETAIL,
)
l_errors = ts(
    "Warnings and errors",
    [
        lq(
            f'sum by (dispatcharr_log_source, detected_level) (count_over_time({LOGS} | detected_level=~"warn|warning|error|critical|fatal" [$__auto]))',
            "{{dispatcharr_log_source}} {{detected_level}}",
        )
    ],
    bars=True,
    stack=True,
    description=f"{LOGS_DETAIL} Empty when no warnings or errors are logged.",
    overrides=[
        {
            "matcher": {"id": "byRegexp", "options": ".*error.*"},
            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}}],
        }
    ],
)
l_playback = ts(
    "Playback events",
    [
        lq(
            f'sum by (event_name) (count_over_time({LOGS} | event_name=~"dispatcharr.(channel|stream|client|vod|recording).*" [$__auto]))',
            "{{event_name}}",
        )
    ],
    bars=True,
    stack=True,
    description=f"{LOGS_DETAIL} Empty until playback events occur.",
)
l_events = logs(
    "SystemEvents",
    f'{LOGS} | event_name=~".+"',
    description=f"Each line is the event name; expand a row for its attributes and trace link. {LOGS_DETAIL}",
)
l_err = logs(
    "Dispatcharr warnings and errors",
    f'{LOGS} | detected_level=~"warn|warning|error|critical|fatal"',
    description=f"{LOGS_DETAIL} Empty when no warnings or errors are logged.",
)
l_all = logs("All Dispatcharr logs", f'{LOGS} | event_name=""', description=LOGS_DETAIL)

# ---------------------------------------------------------------------------
# Traces
# ---------------------------------------------------------------------------

TRACES_DETAIL = "Requires 'Export OTLP traces' in Dispatcharr2OTel."

t_rate = ts(
    "Spans per second by name",
    [tmq(f"{{ {SVC} }} | rate() by (name)", "{{name}}")],
    unit="reqps",
    stack=True,
    fill=30,
    description=f"{TRACES_DETAIL} Uses Tempo TraceQL metrics.",
)
t_p95 = ts(
    "p95 span duration by name",
    [tmq(f"{{ {SVC} }} | quantile_over_time(duration, .95) by (name)", "{{name}}")],
    unit="s",
    description=f"{TRACES_DETAIL} Uses Tempo TraceQL metrics.",
)
t_err = ts(
    "Error spans per second",
    [tmq(f"{{ {SVC} && status = error }} | rate() by (name)", "{{name}}")],
    unit="reqps",
    bars=True,
    description=f"{TRACES_DETAIL} Uses Tempo TraceQL metrics. Empty when no error spans exist.",
)
t_sessions = traces(
    "Channel sessions",
    f'{{ {SVC} && name = "dispatcharr.channel.session" }}',
    f"Playback sessions with client, failover, switch and reconnect children. {TRACES_DETAIL}",
)
t_failover = traces(
    "Failovers and stream errors",
    f'{{ {SVC} && name = "dispatcharr.stream.failover" }}',
    f"{TRACES_DETAIL} Empty until a stream failover or error occurs.",
)
t_errors = traces(
    "Error traces",
    f"{{ {SVC} && status = error }}",
    f"{TRACES_DETAIL} Empty when no error traces exist.",
)
INPROCESS_TRACES = "Enable both 'Export OTLP traces' and 'Trace Django requests and Celery tasks' in Dispatcharr2OTel."
t_slow = traces(
    "Slow web requests (> 500 ms)",
    f'{{ {SVC} && name = "dispatcharr.django.request" && duration > 500ms }}',
    INPROCESS_TRACES,
)
t_celery = traces(
    "Celery tasks",
    f'{{ {SVC} && name =~ "dispatcharr.celery.*" }}',
    f"Publish and process spans linked across workers by W3C context in task headers. {INPROCESS_TRACES}",
)
t_ingest = traces(
    "Ingestion, VOD and DVR",
    f'{{ {SVC} && name =~ "dispatcharr.(m3u|epg|vod|recording).*" }}',
    f"{TRACES_DETAIL} Empty until M3U, EPG, VOD or recording activity occurs.",
)

# ---------------------------------------------------------------------------
# Exporter health
# ---------------------------------------------------------------------------

x_operations = ts(
    "Export operations by signal and outcome",
    [
        q(
            f"sum by (otel_component_type, error_type) (rate(otel_sdk_exporter_operation_duration_seconds_count{{{SEL}}}[$__rate_interval]))",
            "{{otel_component_type}} {{error_type}}",
        )
    ],
    unit="ops",
    description="Operations per second, not HTTP requests per second. A chunk and any HTTP retry count as the same operation.",
)
x_failed_operations = stat(
    "Failed export operations (1h)",
    f'sum(increase(otel_sdk_exporter_operation_duration_seconds_count{{{SEL}, error_type!=""}}[1h])) or vector(0)',
    steps=RED0,
    colormode="background",
    decimals=0,
    description="Counts a failed final outcome once. A successful retry does not count as a failed operation.",
)
FAILED_ITEMS = f'{{__name__=~"otel_sdk_exporter_(metric_data_point|log|span)_exported_total", {SEL}, error_type!=""}}'
x_failed_items = stat(
    "Items that failed to export (1h)",
    sum0(f"increase({FAILED_ITEMS}[1h])"),
    steps=RED0,
    colormode="background",
    decimals=0,
    description="Unacknowledged items may be retried and counted again. This does not measure permanent loss.",
)
x_items_and_bridge = ts(
    "Failed-export items and bridge saturation",
    [
        q(
            f"sum by (otel_component_type, error_type) (increase({FAILED_ITEMS}[$__rate_interval]))",
            "Items: {{otel_component_type}} {{error_type}}",
        ),
        q(
            f"sum by (dispatcharr_signal, dispatcharr_drop_reason) (increase(dispatcharr_otel_export_dropped_total{{{SEL}}}[$__rate_interval]))",
            "Bridge drains: {{dispatcharr_signal}} {{dispatcharr_drop_reason}}",
        ),
    ],
    bars=True,
    description="Item counts include unacknowledged items that may be retried. Bridge counts are saturated Redis drains, not dropped spans.",
)
x_dur = ts(
    "Mean export duration",
    [
        q(
            f"sum by (otel_component_type, error_type) (rate(otel_sdk_exporter_operation_duration_seconds_sum{{{SEL}}}[$__rate_interval]))"
            f" / sum by (otel_component_type, error_type) (rate(otel_sdk_exporter_operation_duration_seconds_count{{{SEL}}}[$__rate_interval]))",
            "{{otel_component_type}} {{error_type}}",
        )
    ],
    unit="s",
)
x_coll = ts(
    "Mean collector duration",
    [
        q(
            f"sum by (io_m7kni_exporter_collector_name) (rate(io_m7kni_exporter_collector_duration_seconds_sum{{{SEL}}}[$__rate_interval]))"
            f" / sum by (io_m7kni_exporter_collector_name) (rate(io_m7kni_exporter_collector_duration_seconds_count{{{SEL}}}[$__rate_interval]))",
            "{{io_m7kni_exporter_collector_name}}",
        )
    ],
    unit="s",
    stack=True,
    fill=30,
)
x_age = ts(
    "Time since each collector last succeeded",
    [
        q(
            f"time() - io_m7kni_exporter_collector_last_success_timestamp_seconds{{{SEL}}}",
            "{{io_m7kni_exporter_collector_name}}",
        )
    ],
    unit="s",
)
x_errors = ts(
    "Collector errors",
    [
        q(
            f"sum by (io_m7kni_exporter_collector_name, error_type) (increase(io_m7kni_exporter_collector_errors_total{{{SEL}}}[$__rate_interval]))",
            "{{io_m7kni_exporter_collector_name}} {{error_type}}",
        )
    ],
    bars=True,
    description="Empty when all collectors succeed.",
)
x_celery = ts(
    "Celery queue depth",
    [q(f"dispatcharr_celery_queue_depth{{{SEL}}}", "{{messaging_destination_name}}")],
)
x_series = stat(
    "Active metric series",
    f'count({{{SEL}, __name__=~"(dispatcharr|io_m7kni|otel_sdk)_.*"}})',
    description="Series the plugin is pushing now. Watch this after turning on per-channel or client identity options.",
)

# ---------------------------------------------------------------------------
# Layout
# ---------------------------------------------------------------------------

TABS = [
    tab(
        "Overview",
        [
            row(
                "",
                [
                    (
                        4,
                        [
                            (o_up, 3),
                            (o_ver, 3),
                            (o_streams, 3),
                            (o_clients, 3),
                            (o_slots, 3),
                            (o_channels, 3),
                            (o_errors, 3),
                            (o_backlog, 3),
                        ],
                    )
                ],
            ),
            row(
                "Now",
                [
                    (8, [(o_streams_ts, 12), (o_slots_ts, 12)]),
                    (8, [(o_bitrate, 12), (o_clients_tbl, 12)]),
                    (8, [(o_events, 24)]),
                ],
            ),
        ],
    ),
    tab(
        "Streams and clients",
        [
            row(
                "Streams",
                [
                    (8, [(s_active, 8), (s_clients, 8), (s_uptime, 8)]),
                    (8, [(s_bitrate, 12), (s_ingress, 12)]),
                    (8, [(s_buffer, 8), (s_fps, 8), (s_failover, 8)]),
                    (7, [(s_meta, 24)]),
                ],
            ),
            row(
                "Clients",
                [
                    (8, [(c_rate, 12), (c_bytes, 12)]),
                    (8, [(c_dur, 12), (c_apps, 12)]),
                    (8, [(dup(o_clients_tbl), 24)]),
                ],
            ),
        ],
    ),
    tab(
        "Providers and guide",
        [
            row(
                "M3U providers",
                [
                    (7, [(p_util, 12), (p_expiry, 12)]),
                    (8, [(dup(o_slots_ts), 12), (p_status, 12)]),
                    (8, [(p_count, 8), (p_streams, 8), (p_refresh, 8)]),
                ],
            ),
            row("Programme guide", [(8, [(e_status, 12), (e_count, 12)]), (8, [(e_refresh, 24)])]),
        ],
    ),
    tab(
        "Channels and plugins",
        [
            row(
                "",
                [
                    (
                        4,
                        [
                            (ch_count, 4),
                            (ch_groups, 4),
                            (ch_nosrc, 4),
                            (ch_catchup, 4),
                            (pl_enabled, 4),
                            (pl_disabled, 4),
                        ],
                    )
                ],
            ),
            row("Channels", [(12, [(ch_tbl, 14), (ch_groups_bar, 10)])]),
            row("Plugins", [(10, [(pl_tbl, 14), (pl_repo, 10)])]),
        ],
    ),
    tab(
        "Users and integrations",
        [
            row(
                "Users",
                [
                    (8, [(u_tbl, 8), (u_active, 16)]),
                    (8, [(u_logins, 8), (u_dl, 8), (u_blocked, 8)]),
                ],
            ),
            row(
                "Stream usage plugin",
                [(8, [(i_usage, 12), (i_period, 12)]), (8, [(i_user, 12), (i_chan, 12)])],
                collapse=True,
            ),
            row(
                "Packet Slapper speed tests",
                [
                    (8, [(i_bw, 9), (i_lat, 9), (i_last, 6)]),
                    (5, [(i_ok, 6), (i_loss, 6), (i_srv, 12)]),
                ],
                collapse=True,
            ),
        ],
    ),
    tab(
        "Events and logs",
        [
            row(
                "",
                [
                    (8, [(l_volume, 8), (l_errors, 8), (l_playback, 8)]),
                    (12, [(l_events, 12), (l_err, 12)]),
                    (12, [(l_all, 24)]),
                ],
            ),
        ],
    ),
    tab(
        "Traces",
        [
            row("Span metrics", [(8, [(t_rate, 8), (t_p95, 8), (t_err, 8)])]),
            row("Playback", [(9, [(t_sessions, 12), (t_failover, 12)])]),
            row(
                "Application",
                [(9, [(t_errors, 12), (t_slow, 12)]), (9, [(t_celery, 12), (t_ingest, 12)])],
            ),
        ],
    ),
    tab(
        "Exporter health",
        [
            row(
                "",
                [
                    (
                        4,
                        [
                            (x_failed_operations, 6),
                            (x_failed_items, 6),
                            (x_series, 6),
                            (dup(o_up), 6),
                        ],
                    )
                ],
            ),
            row(
                "Export pipeline",
                [
                    (8, [(x_operations, 12), (x_dur, 12)]),
                    (8, [(x_items_and_bridge, 12), (x_coll, 12)]),
                    (8, [(x_age, 12), (x_errors, 12)]),
                    (8, [(x_celery, 24)]),
                ],
            ),
        ],
    ),
]


def _datasource(name, label, plugin, default):
    return {
        "kind": "DatasourceVariable",
        "spec": {
            "name": name,
            "label": label,
            "pluginId": plugin,
            "current": {"text": default, "value": default},
            "options": [],
            "multi": False,
            "includeAll": False,
            "allowCustomValue": True,
            "hide": "dontHide",
            "refresh": "onDashboardLoad",
            "regex": "",
            "skipUrlSync": False,
        },
    }


VARIABLES = [
    _datasource("ds_prometheus", "Metrics", "prometheus", "grafanacloud-prom"),
    _datasource("ds_loki", "Logs", "loki", "grafanacloud-logs"),
    _datasource("ds_tempo", "Traces", "tempo", "grafanacloud-traces"),
    {
        "kind": "QueryVariable",
        "spec": {
            "name": "job",
            "label": "Job",
            "hide": "dontHide",
            "description": "service.namespace/service.name, or the service name alone when no namespace is set.",
            "query": {
                "kind": "DataQuery",
                "version": "v0",
                "group": "prometheus",
                "datasource": {"name": PROM},
                "spec": {"query": "label_values(dispatcharr_instance_info, job)", "refId": "job"},
            },
            "current": {"text": "dispatcharr", "value": "dispatcharr"},
            "options": [],
            "multi": False,
            "includeAll": False,
            "allowCustomValue": True,
            "refresh": "onTimeRangeChanged",
            "regex": "",
            "skipUrlSync": False,
            "sort": "alphabeticalAsc",
        },
    },
    {
        "kind": "TextVariable",
        "spec": {
            "name": "service",
            "label": "Service name",
            "hide": "dontHide",
            "skipUrlSync": False,
            "description": "The plugin's service_name setting, used to select logs and traces.",
            "current": {"text": "dispatcharr", "value": "dispatcharr"},
            "query": "dispatcharr",
        },
    },
]

DASHBOARD = {
    "apiVersion": "dashboard.grafana.app/v2",
    "kind": "Dashboard",
    "metadata": {"name": UID},
    "spec": {
        "title": "Dispatcharr",
        "description": "Dispatcharr from the dispatcharr2otel plugin: streams, clients, providers, guide, "
        "channels, plugins, users, SystemEvents, logs, traces and exporter health.",
        "tags": ["dispatcharr", "opentelemetry"],
        "annotations": [],
        "cursorSync": "Crosshair",
        "editable": True,
        "elements": _elements,
        "layout": {"kind": "TabsLayout", "spec": {"tabs": TABS}},
        "links": [
            {
                "title": "dispatcharr2otel",
                "type": "link",
                "url": "https://github.com/rknightion/dispatcharr2otel",
                "targetBlank": True,
                "icon": "external link",
                "asDropdown": False,
                "includeVars": False,
                "keepTime": False,
                "tags": [],
                "tooltip": "",
            }
        ],
        "liveNow": False,
        "preload": False,
        "timeSettings": {
            "autoRefresh": "1m",
            "autoRefreshIntervals": ["30s", "1m", "5m", "15m"],
            "from": "now-6h",
            "to": "now",
            "timezone": "browser",
            "fiscalYearStartMonth": 0,
            "hideTimepicker": False,
            "weekStart": "monday",
        },
        "variables": VARIABLES,
    },
}


def main() -> None:
    out = sys.argv[1] if len(sys.argv) > 1 else OUT
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        json.dump(DASHBOARD, f, indent=2)
        f.write("\n")
    print(f"{out}: {len(_elements)} panels, {len(TABS)} tabs")


if __name__ == "__main__":
    main()
