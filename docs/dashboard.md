---
kind: guide
reader: operator
---

# Grafana dashboard

[`deploy/grafana/dispatcharr.json`](https://github.com/rknightion/dispatcharr2otel/blob/main/deploy/grafana/dispatcharr.json) is an example dashboard for everything the plugin exports. It is a Grafana dashboard schema v2 resource with tabs, so it needs Grafana 12 or newer with the v2 dashboard API. Push it with [gcx](https://github.com/grafana/gcx):

```sh
gcx resources push -p deploy/grafana/dispatcharr.json --omit-manager-fields
```

`tools/build_dashboard.py` generates the JSON. Change the generator and run `just gen-dashboard`, never edit the JSON by hand: `just check` fails when the two differ, and a test checks every metric name in its queries against the registry.

![Overview tab](images/dashboard-overview.png)

## Variables

- **Metrics**, **Logs** and **Traces** pick the Prometheus, Loki and Tempo data sources. The defaults are the Grafana Cloud names.
- **Job** selects metrics. A Prometheus-compatible receiver sets `job` to `service.namespace/service.name`, or to the service name alone when `service_namespace` is empty.
- **Service name** selects logs and traces by `service_name`. Set it to the plugin's `service_name` setting.

Queries use the names that an OpenTelemetry-compatible Prometheus receiver stores, as listed in the [migration table](reference/telemetry.md#migrating-from-dispatcharr_exporter-v340). A receiver that keeps the OTLP names needs different queries.

Log panels also match `service_instance_id=~".+"`. Only the plugin's OTLP logs carry that label, so a Docker log collector that labels the container's output with the same `service_name` does not double the counts.

## Tabs

- **Overview**: health, streams, clients, provider slots and SystemEvents.
- **Streams and clients**: bitrate, throughput, failover, codecs, and each client's rate, bytes and connection time.
- **Providers and guide**: M3U profile use, expiry, account status and refresh results, plus guide sources.
- **Channels and plugins**: channel sources and groups, installed plugins and plugin repositories.
- **Users and integrations**: per-user limits, sign-ins, playlist downloads, Stream Usage and Packet Slapper.
- **Events and logs**: log volume, warnings, playback events and the raw log stream.
- **Traces**: span rate, latency and errors from TraceQL metrics, and trace tables for playback, web requests, Celery and ingestion.
- **Exporter health**: export operations, items that failed to export, trace bridge saturation, export and collector duration, each collector's last success and errors, series count and Celery queues.

The **Client transfer rate** panel shows current and average rates with separate legends. For VOD and catch-up clients, only average rates are available when the source data provides them. See the [catch-up data caveat](signals.md#metrics).

An export operation includes any HTTP retry. If the retry succeeds, the operation counts as a success.
An item left unacknowledged can be counted again on a later retry, so item failures do not measure
permanent loss. Read the bridge drain series separately: it counts drains where the Redis trace bridge
held 4096 spans, not the number of spans dropped.

![Streams and clients tab](images/dashboard-streams.png)

## Panels without data

An empty panel usually means the source data does not exist, not that the plugin failed:

- Stream and client panels are empty while nothing is playing.
- Channel sources and channels per group need `include_channel_info`. The channels without a source and channels with catch-up counts show zero when their metrics are absent, including when this setting is off.
- Per-user panels need `include_user_stats` and users with an Xtream password.
- Frames per second and buffering speed need a stream profile that runs FFmpeg, because Dispatcharr reports them only from FFmpeg's output.
- Profile expiry covers Xtream profiles only. **Unknown** means the provider did not report a usable expiry date. Expired subscriptions show zero days.
- Stream Usage and Packet Slapper panels need those plugins installed with their publishing settings on, and `include_integration_stream_usage` or `include_integration_packet_slapper` on here. Their rows under **Users and integrations** start collapsed by default.
- Event-derived trace panels need `enable_traces`. The web request and Celery tables need both `enable_traces` and `enable_inprocess_traces`.

![Users and integrations tab](images/dashboard-integrations.png)

![Traces tab](images/dashboard-traces.png)
