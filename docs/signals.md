---
kind: explanation
reader: operator
---

# Telemetry signals

The plugin exports three signals using OTLP/HTTP binary protobuf. The [generated telemetry reference](reference/telemetry.md) defines the names, units, attributes and migration from `dispatcharr_exporter` v3.4.0. The plugin does not export profiles.

## Metrics

The elected service reads Dispatcharr inventory, Redis proxy state and Celery queue depths. It reports live, VOD and catch-up streams and clients, plus exporter health. Use `include_integration_packet_slapper` and `include_integration_stream_usage` to read the corresponding producers' Redis snapshots when available. Per-user and per-channel inventory detail is also opt-in. Configure the export cadence with `metrics_interval_seconds`.

Catch-up client transfer and rate rows retain a legacy approximation: the host can report the same shared upstream observations for each connection, not measured traffic for each client. Do not sum those client rows to get upstream traffic. Use the de-duplicated catch-up stream sample, such as `dispatcharr.stream.transfer`, for the shared total.

The plugin reports on itself under the names every exporter shares. Each collector has a duration histogram (`io.m7kni.exporter.collector.duration`, with `error.type` when the collection failed), an error count and the time of its last success, all labelled `io.m7kni.exporter.collector.name`. A collector has no last success series until it first succeeds. Delivery to your receiver uses OpenTelemetry's `otel.sdk.exporter` metrics. These histograms and counts restart when another worker becomes the leader. If you are upgrading, see the [old and new names](reference/telemetry.md#migrating-to-the-shared-exporter-names).

When upgrading, update your dashboards and alerts to use the replacement names and attributes in that mapping. The removed series stop being emitted, so queries using them no longer report the exporter health they tracked. Duration metrics are now histograms, and each export operation includes any retries in one observation.

If a telemetry item cannot fit in a protobuf request on its own, the exporter counts it once with `error.type=oversized` on that signal's item counter. It does not acknowledge the item or count the items left unsent after it. A later export that retries and rejects the same item counts it again, so this is not a measure of permanent loss.

When the receiver answers HTTP 200 with a `partial_success` rejection count, the exporter counts the rejected items once with `error.type=rejected` and the accepted remainder normally, warns, acknowledges the chunk, and carries on without retrying it.

By default `client_identity_mode` groups sessions by device and app instead of putting a client ID on every series. `client_device_map` takes precedence over `resolve_client_hostnames`, which enables cached UDP PTR lookups via the container's resolver. Lookups are bounded by a 250 ms budget per miss and eight misses per metrics tick; an unresolved name falls back to the normal identity rules. Use `channel_aggregate` to reduce cardinality further. Enable `full_client_id` only if the added dimensions on numeric client metrics are useful. Review `include_client_ip` separately if your receiver must not retain client IPs in metrics.

## Logs

The file tailer follows `/data/logs/dispatcharr.log` across rotation and truncation. It preserves severity, groups continuation lines with their record across polls, and uses a bounded flush so the last entry is still sent. The separate `SystemEvent` poller emits named, structured lifecycle records using a field allowlist. `start_from_end` controls where a new cursor begins, not where an existing cursor resumes. `log_poll_interval_seconds` controls the polling cadence.

Credentials are scrubbed from recognised log formats even with `include_source_urls` on. Keep it off to hide remaining HTTP(S) URLs in logs and event-derived traces. Where supported, the metric opt-in adds an M3U server hostname, not a provider URL. Structured events can still include client addresses, usernames and user agents where the schema allows them. The metric client-identity controls do not switch off these event fields.

Blocked M3U and EPG requests and failed sign-ins omit attempted usernames from their SystemEvent records. Successful sign-ins and sign-outs can include the authenticated username. Event reasons are limited to recognised values, including `Invalid XC credentials` and `Network access denied (XC API)`; unrecognised reasons are omitted.

## Traces

Event-derived spans follow channel playback and clients, including stream switches and failovers. The same pipeline covers M3U and EPG activity, VOD and DVR lifecycle events. Relevant structured logs carry trace and span IDs for correlation.

Enable both `enable_traces` and `enable_inprocess_traces` to add public Django request and Celery task hooks. Workers put scrubbed spans on a bounded Redis bridge instead of sending OTLP themselves. Celery propagates W3C trace context in task headers and emits `messaging.system.name=celery` with operation `send` or `process`. Django signals provide a scrubbed path and method, not a route template or response status. No middleware or database query wrapper is installed, and neither hook exports request or task bodies.

Each worker process caches the tracing opt-in for `5s`. When the cache expires, one callback reads Redis; concurrent callbacks skip capture rather than wait for that read. This can leave spans or Celery trace context missing, including when an existing capture finishes during the refresh. The callback that refreshes the flag can still wait for Redis.
