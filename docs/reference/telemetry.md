---
kind: reference
reader: user
---

# Telemetry Reference

> Generated from the Weaver registry by `just gen-semconv`. Edit the registry or the template, not this page.

This is the target telemetry schema, not a list of signals enabled by default. The schema URL
is `https://github.com/rknightion/dispatcharr2otel/schemas/<plugin version>`. Standard attributes and the `otel.sdk.exporter`
metrics come from
[OpenTelemetry Semantic Conventions](https://opentelemetry.io/schemas/1.45.0).
The `io.m7kni.exporter` metrics come from the
[shared exporter names](https://github.com/rknightion/.github/tree/main/telemetry/registry).


## Resource identity

One resource describes the Dispatcharr instance for all three signals. `service.name` defaults
to `dispatcharr`; `service.instance.id` is configured or persisted as a stable UUID.
`service.version` is the Dispatcharr version, while `telemetry.sdk.version` is the plugin
version. `telemetry.sdk.name` is `dispatcharr2otel` and `telemetry.sdk.language` is `python`.
Set `service.namespace` or `host.name` explicitly to include them. The deployment environment
defaults to `production`; `staging`, `development` and `test` are also supported.

| Entity | Identity attributes | Other resource attributes |
| --- | --- | --- |
| `dispatcharr` | `service.instance.id`, `service.name` | `deployment.environment.name`, `host.name` (opt-in), `service.namespace` (opt-in), `service.version`, `telemetry.sdk.language`, `telemetry.sdk.name`, `telemetry.sdk.version` |

## Metrics

Metric dimensions describe bounded categories by default. Raw user-agent strings, full source
URLs, stream IDs and programme titles are not metric dimensions. Client addresses are optional;
client session IDs require explicit full client identity mode. Channel aggregation drops all
per-client identity dimensions. Account `server.address` is the host only when source URL
visibility is enabled.

`Gauge` values describe the current sample and can fall, including when an active stream or
client connection closes. The plugin's cumulative monotonic sums and histograms start at leader
acquisition.
External stream usage counters leave the start time unset so leader changes do not look like
counter resets. Stream usage direction is `receive` for ingress and `transmit` for egress.

| Metric | OTLP data type | Value | Unit | Datapoint attributes | Meaning |
| --- | --- | --- | --- | --- | --- |
| `dispatcharr.celery.queue.depth` | Gauge | `int` | `{task}` | `messaging.destination.name` | Number of waiting tasks in a Celery queue. |
| `dispatcharr.channel.catchup_window` | Gauge | `int` | `d` | `dispatcharr.channel.group`, `dispatcharr.channel.name`, `dispatcharr.channel.number` | Configured catch-up window for the channel. |
| `dispatcharr.channel.count` | Gauge | `int` | `{channel}` | None | Number of configured channels. |
| `dispatcharr.channel.group.count` | Gauge | `int` | `{group}` | None | Number of configured channel groups. |
| `dispatcharr.channel.sources` | Gauge | `int` | `{stream}` | `dispatcharr.channel.group`, `dispatcharr.channel.name`, `dispatcharr.channel.number` | Number of stream sources configured for the channel. |
| `dispatcharr.client.active` | Gauge | `int` | `{client}` | `dispatcharr.channel.number`, `dispatcharr.client.device`, `dispatcharr.stream.type`, `user_agent.name` | Number of active proxy clients. |
| `dispatcharr.client.connection.duration` | Gauge | `double` | `s` | `client.address` (opt-in), `dispatcharr.channel.number`, `dispatcharr.client.device`, `dispatcharr.client.id` (opt-in), `dispatcharr.stream.type`, `user_agent.name` | Elapsed time of a client connection. |
| `dispatcharr.client.info` | Gauge | `int` | `{info}` | `dispatcharr.channel.number`, `dispatcharr.client.device`, `dispatcharr.stream.type`, `user.name`, `user_agent.name` | Presence of a client with the reported identity dimensions. |
| `dispatcharr.client.transfer` | Gauge | `int` | `By` | `client.address` (opt-in), `dispatcharr.channel.number`, `dispatcharr.client.device`, `dispatcharr.client.id` (opt-in), `dispatcharr.stream.type`, `user_agent.name` | Bytes transferred to connected clients. This gauge can fall when clients disconnect. |
| `dispatcharr.client.transfer.rate` | Gauge | `double` | `bit/s` | `client.address` (opt-in), `dispatcharr.channel.number`, `dispatcharr.client.device`, `dispatcharr.client.id` (opt-in), `dispatcharr.rate.kind`, `dispatcharr.stream.type`, `user_agent.name` | Transfer rate to connected clients. |
| `dispatcharr.epg.source.count` | Gauge | `int` | `{source}` | `dispatcharr.epg.source.status` | Number of programme guide sources by status. |
| `dispatcharr.epg.source.priority` | Gauge | `int` | `{priority}` | `dispatcharr.epg.source.name`, `dispatcharr.epg.source.status`, `dispatcharr.epg.source.type` | Configured priority of the programme guide source. |
| `dispatcharr.epg.source.status` | Gauge | `int` | `{status}` | `dispatcharr.epg.source.name`, `dispatcharr.epg.source.status`, `dispatcharr.epg.source.type` | Presence of a programme guide source in the reported status. |
| `dispatcharr.instance.info` | Gauge | `int` | `{info}` | `service.version` | Presence of a Dispatcharr instance with its running version. |
| `dispatcharr.m3u.account.count` | Gauge | `int` | `{account}` | `dispatcharr.m3u.account.status` | Number of M3U accounts by status. |
| `dispatcharr.m3u.account.status` | Gauge | `int` | `{status}` | `dispatcharr.m3u.account.name`, `dispatcharr.m3u.account.status`, `dispatcharr.m3u.account.type`, `server.address` (opt-in) | Presence of an M3U account in the reported status. |
| `dispatcharr.m3u.account.streams` | Gauge | `int` | `{stream}` | `dispatcharr.m3u.account.name`, `dispatcharr.m3u.account.status`, `dispatcharr.m3u.account.type`, `server.address` (opt-in) | Number of streams in an M3U account. |
| `dispatcharr.m3u.profile.connections` | Gauge | `int` | `{connection}` | `dispatcharr.m3u.account.name`, `dispatcharr.m3u.profile.name` | Active connections for an M3U profile. |
| `dispatcharr.m3u.profile.connections.limit` | Gauge | `int` | `{connection}` | `dispatcharr.m3u.account.name`, `dispatcharr.m3u.profile.name` | Configured connection limit for an M3U profile. |
| `dispatcharr.m3u.profile.connections.utilization` | Gauge | `double` | `1` | `dispatcharr.m3u.account.name`, `dispatcharr.m3u.profile.name` | Fraction of an M3U profile's connection limit in use. |
| `dispatcharr.m3u.profile.expiry` | Gauge | `double` | `d` | `dispatcharr.m3u.account.name`, `dispatcharr.m3u.profile.name` | Days remaining until the M3U profile expires. |
| `dispatcharr.otel.export.dropped` | Monotonic Sum (cumulative) | `int` | `{item}` | `dispatcharr.drop.reason`, `dispatcharr.signal` | Number of drains of the in-process trace bridge that found its queue at capacity. Cumulative monotonic Sum with the current leader's start time. Items that fail to export are counted by the otel.sdk.exporter metrics. |
| `dispatcharr.plugin.count` | Gauge | `int` | `{plugin}` | `dispatcharr.plugin.enabled` | Number of installed plugins by enabled state. |
| `dispatcharr.plugin.info` | Gauge | `int` | `{info}` | `dispatcharr.plugin.enabled`, `dispatcharr.plugin.key`, `dispatcharr.plugin.version` | Presence of an installed plugin and its version and enabled state. |
| `dispatcharr.plugin.repo.count` | Gauge | `int` | `{repo}` | None | Number of configured plugin repositories. |
| `dispatcharr.plugin.repo.last_fetch_time` | Gauge | `int` | `s` | `dispatcharr.plugin.repo.name` | Unix time of the last fetch from a plugin repository. |
| `dispatcharr.speedtest.bandwidth` | Gauge | `double` | `bit/s` | `dispatcharr.speedtest.direction` | Bandwidth from the latest successful speed test by direction. |
| `dispatcharr.speedtest.last_attempt_success` | Gauge | `int` | `{success}` | None | One if the last speed test attempt succeeded, otherwise zero. |
| `dispatcharr.speedtest.last_attempt_time` | Gauge | `int` | `s` | None | Unix time of the last speed test attempt. |
| `dispatcharr.speedtest.last_skip_time` | Gauge | `int` | `s` | None | Unix time of the last skipped speed test. |
| `dispatcharr.speedtest.last_success_time` | Gauge | `int` | `s` | None | Unix time of the last successful speed test. |
| `dispatcharr.speedtest.latency` | Gauge | `double` | `s` | `dispatcharr.speedtest.latency.kind` | Idle, loaded and bufferbloat latency from the latest successful speed test. Loaded and bufferbloat kinds are absent when the speed test does not report them. |
| `dispatcharr.speedtest.packet_loss` | Gauge | `double` | `1` | None | Fraction of packets lost in the latest successful speed test. Absent when the speed test does not report packet loss. |
| `dispatcharr.speedtest.server.info` | Gauge | `int` | `{info}` | `dispatcharr.speedtest.bufferbloat.grade`, `dispatcharr.speedtest.isp`, `dispatcharr.speedtest.server.country`, `dispatcharr.speedtest.server.name`, `dispatcharr.speedtest.via_vpn` | Presence of server and network metadata from the latest successful speed test. |
| `dispatcharr.stream.active` | Gauge | `int` | `{stream}` | `dispatcharr.stream.type` | Number of active proxy streams by type. |
| `dispatcharr.stream.available` | Gauge | `int` | `{stream}` | `dispatcharr.channel.name`, `dispatcharr.channel.number`, `dispatcharr.m3u.profile.name`, `dispatcharr.stream.type` | Number of available sources for a proxy stream. |
| `dispatcharr.stream.bitrate` | Gauge | `double` | `bit/s` | `dispatcharr.channel.name`, `dispatcharr.channel.number`, `dispatcharr.m3u.profile.name`, `dispatcharr.stream.bitrate.kind`, `dispatcharr.stream.type` | Measured proxy stream bitrate. |
| `dispatcharr.stream.buffering_speed` | Gauge | `double` | `1` | `dispatcharr.channel.name`, `dispatcharr.channel.number`, `dispatcharr.m3u.profile.name`, `dispatcharr.stream.type` | Stream buffering speed relative to real time. |
| `dispatcharr.stream.clients` | Gauge | `int` | `{client}` | `dispatcharr.channel.name`, `dispatcharr.channel.number`, `dispatcharr.m3u.profile.name`, `dispatcharr.stream.type` | Number of connected clients of a proxy stream. |
| `dispatcharr.stream.failover_index` | Gauge | `int` | `{index}` | `dispatcharr.channel.name`, `dispatcharr.channel.number`, `dispatcharr.m3u.profile.name`, `dispatcharr.stream.type` | Index of the active source in the stream's failover list. |
| `dispatcharr.stream.fps` | Gauge | `double` | `{frame}/s` | `dispatcharr.channel.name`, `dispatcharr.channel.number`, `dispatcharr.m3u.profile.name`, `dispatcharr.stream.type` | Video frames per second for a proxy stream. |
| `dispatcharr.stream.metadata.info` | Gauge | `int` | `{info}` | `dispatcharr.channel.name`, `dispatcharr.channel.number`, `dispatcharr.m3u.profile.name`, `dispatcharr.stream.codec.audio`, `dispatcharr.stream.codec.video`, `dispatcharr.stream.resolution`, `dispatcharr.stream.type` | Presence of stream codec and resolution metadata. |
| `dispatcharr.stream.transfer` | Gauge | `int` | `By` | `dispatcharr.channel.name`, `dispatcharr.channel.number`, `dispatcharr.m3u.profile.name`, `dispatcharr.stream.type` | Bytes transferred by an active stream. This gauge can fall when an active stream ends. |
| `dispatcharr.stream.uptime` | Gauge | `double` | `s` | `dispatcharr.channel.name`, `dispatcharr.channel.number`, `dispatcharr.m3u.profile.name`, `dispatcharr.stream.type` | Elapsed time since the proxy stream started. |
| `dispatcharr.usage.channel.transfer` | Monotonic Sum (cumulative) | `int` | `By` | `dispatcharr.channel.name`, `network.io.direction` | Lifetime sampled stream bytes by channel and direction. External cumulative monotonic Sum with an unset start time. |
| `dispatcharr.usage.last_poll_time` | Gauge | `int` | `s` | None | Unix time of the last stream usage poll. |
| `dispatcharr.usage.period.transfer` | Gauge | `int` | `By` | `dispatcharr.usage.period`, `network.io.direction` | Sampled stream bytes in the reported period and direction. |
| `dispatcharr.usage.transfer` | Monotonic Sum (cumulative) | `int` | `By` | `network.io.direction` | Lifetime sampled stream bytes by direction. External cumulative monotonic Sum with an unset start time. |
| `dispatcharr.usage.user.transfer` | Monotonic Sum (cumulative) | `int` | `By` | `network.io.direction`, `user.name` | Lifetime sampled stream bytes by user and direction. External cumulative monotonic Sum with an unset start time. |
| `dispatcharr.user.active_streams` | Gauge | `int` | `{stream}` | `user.name` | Number of active streams for the user. |
| `dispatcharr.user.info` | Gauge | `int` | `{info}` | `dispatcharr.user.level`, `user.id`, `user.name` | Presence of the user and their account level. |
| `dispatcharr.user.joined_time` | Gauge | `int` | `s` | `user.name` | Unix time at which the user joined. |
| `dispatcharr.user.stream_limit` | Gauge | `int` | `{stream}` | `user.name` | Configured stream limit for the user. |
| `io.m7kni.exporter.collector.duration` | Histogram (cumulative) | `double` | `s` | `error.type`, `io.m7kni.exporter.collector.name` | Time one collection took, whether it succeeded or failed. The count of this histogram is the number of collections. The points that carry error.type are the failed ones. |
| `io.m7kni.exporter.collector.errors` | Monotonic Sum (cumulative) | `int` | `{error}` | `error.type`, `io.m7kni.exporter.collector.name` | Errors a collector met, including those that did not fail the whole collection. A failed collection adds at least one. An error that a retry cleared adds none. Do not read this as the number of failed collections, which the duration metric gives. |
| `io.m7kni.exporter.collector.last_success.timestamp` | Gauge | `double` | `s` | `io.m7kni.exporter.collector.name` | Unix time at which the collector last finished a collection without failing. Report nothing until the first success, so that a missing series means never. A collection that finds no new data is a success. |
| `otel.sdk.exporter.log.exported` | Monotonic Sum (cumulative) | `int` | `{log_record}` | `error.type`, `otel.component.name`, `otel.component.type`, `server.address`, `server.port` | The number of log records for which the export has finished, either successful or failed. |
| `otel.sdk.exporter.metric_data_point.exported` | Monotonic Sum (cumulative) | `int` | `{data_point}` | `error.type`, `otel.component.name`, `otel.component.type`, `server.address`, `server.port` | The number of metric data points for which the export has finished, either successful or failed. |
| `otel.sdk.exporter.operation.duration` | Histogram (cumulative) | `double` | `s` | `error.type`, `http.response.status_code`, `otel.component.name`, `otel.component.type`, `rpc.status_code`, `server.address`, `server.port` | The duration of exporting a batch of telemetry records. |
| `otel.sdk.exporter.span.exported` | Monotonic Sum (cumulative) | `int` | `{span}` | `error.type`, `otel.component.name`, `otel.component.type`, `server.address`, `server.port` | The number of spans for which the export has finished, either successful or failed. |

## Logs

### Unified container log

Attributes of a record parsed from the unified Dispatcharr container log. File records have no event name. The log timestamp, severity and scrubbed message are OTLP LogRecord fields, not attributes. Multiline continuations belong to the body.

Attributes: `dispatcharr.log.source`, `log.file.name`, `log.file.path`.

### SystemEvent records

The Dispatcharr type maps to the OTLP `eventName`. Trace and span IDs are OTLP log fields
when event correlation is available. Unstructured text is scrubbed before export; provider
credentials and authorisation headers must not enter telemetry.

| Dispatcharr type | OTLP event name | Attributes | Meaning |
| --- | --- | --- | --- |
| `channel_buffering` | `dispatcharr.channel.buffering` | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.stream.buffering_speed`, `dispatcharr.stream.id` | A proxy channel buffered its stream. |
| `channel_error` | `dispatcharr.channel.error` | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.stream.id`, `dispatcharr.stream.reconnect.attempt`, `error.type` | The proxy encountered a channel error. |
| `channel_failover` | `dispatcharr.channel.failover` | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.event.duration`, `dispatcharr.event.reason`, `dispatcharr.stream.id`, `dispatcharr.stream.previous.id` | A proxy channel failed over to another stream. |
| `channel_reconnect` | `dispatcharr.channel.reconnect` | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.event.reason`, `dispatcharr.stream.id`, `dispatcharr.stream.reconnect.attempt`, `dispatcharr.stream.reconnect.limit` | The proxy attempted or completed a stream reconnection. |
| `channel_start` | `dispatcharr.channel.start` | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.stream.id` | A proxy channel started. |
| `channel_stop` | `dispatcharr.channel.stop` | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.event.duration`, `dispatcharr.stream.id` | A proxy channel stopped. |
| `client_connect` | `dispatcharr.client.connect` | `client.address`, `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.client.id`, `user.name`, `user_agent.original` | A client connected to a proxy channel. |
| `client_disconnect` | `dispatcharr.client.disconnect` | `client.address`, `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.client.bytes_sent`, `dispatcharr.client.id`, `dispatcharr.event.duration`, `user.name`, `user_agent.original` | A client disconnected from a proxy channel. |
| `epg_blocked` | `dispatcharr.epg.blocked` | `client.address`, `dispatcharr.event.reason`, `dispatcharr.output.profile.name`, `user.name`, `user_agent.original` | A request for a programme guide was blocked. |
| `epg_download` | `dispatcharr.epg.download` | `client.address`, `dispatcharr.event.channels`, `dispatcharr.output.profile.name`, `user.name`, `user_agent.original` | A client downloaded a programme guide. |
| `epg_error` | `dispatcharr.epg.error` | `dispatcharr.epg.source.name`, `error.type` | Dispatcharr encountered a programme guide refresh error. |
| `epg_refresh` | `dispatcharr.epg.refresh` | `dispatcharr.epg.channels.unmapped`, `dispatcharr.epg.programmes`, `dispatcharr.epg.programmes.skipped`, `dispatcharr.epg.source.name`, `dispatcharr.event.channels` | A programme guide source was refreshed. |
| `login_failed` | `dispatcharr.auth.login_failed` | `client.address`, `dispatcharr.event.reason`, `user.name`, `user_agent.original` | A sign-in attempt failed. |
| `login_success` | `dispatcharr.auth.login_success` | `client.address`, `user.name`, `user_agent.original` | A user signed in successfully. |
| `logout` | `dispatcharr.auth.logout` | `client.address`, `user.name`, `user_agent.original` | A user signed out. |
| `m3u_blocked` | `dispatcharr.m3u.blocked` | `client.address`, `dispatcharr.event.reason`, `dispatcharr.output.profile.name`, `user.name`, `user_agent.original` | A request for an M3U playlist was blocked. |
| `m3u_download` | `dispatcharr.m3u.download` | `client.address`, `dispatcharr.event.channels`, `dispatcharr.output.profile.name`, `user.name`, `user_agent.original` | A client downloaded an M3U playlist. |
| `m3u_error` | `dispatcharr.m3u.error` | `dispatcharr.m3u.account.name`, `error.type` | Dispatcharr encountered an M3U refresh error. |
| `m3u_refresh` | `dispatcharr.m3u.refresh` | `dispatcharr.event.duration`, `dispatcharr.m3u.account.name`, `dispatcharr.m3u.streams.created`, `dispatcharr.m3u.streams.deleted`, `dispatcharr.m3u.streams.processed`, `dispatcharr.m3u.streams.stale`, `dispatcharr.m3u.streams.updated` | An M3U account was refreshed. |
| `recording_end` | `dispatcharr.recording.end` | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.event.reason`, `dispatcharr.recording.bytes_written`, `dispatcharr.recording.id`, `dispatcharr.recording.outcome` | A DVR recording finished or was cancelled. |
| `recording_start` | `dispatcharr.recording.start` | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.recording.id` | A DVR recording began. |
| `stream_switch` | `dispatcharr.stream.switch` | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.event.reason`, `dispatcharr.stream.id`, `dispatcharr.stream.previous.id` | A proxy channel switched its stream source. |
| `vod_start` | `dispatcharr.vod.start` | `client.address`, `dispatcharr.vod.content.uuid`, `user.name` | A video-on-demand session began. |
| `vod_stop` | `dispatcharr.vod.stop` | `client.address`, `dispatcharr.vod.content.uuid`, `user.name` | A video-on-demand session ended. |

## Traces

Playback uses a channel session with child spans for clients and failovers. Ingestion, VOD
and DVR events also produce spans. Optional in-process Django and Celery spans use the same
resource as event-derived spans; the Celery hooks propagate trace context across processes.

| Span name | Kind | Source | Attributes | Meaning |
| --- | --- | --- | --- | --- |
| `dispatcharr.celery.process` | `consumer` | Opt-in hook | `dispatcharr.celery.task.name`, `error.type`, `messaging.destination.name`, `messaging.operation.type`, `messaging.system.name` | Task execution observed by the optional Celery hooks. Continues the W3C trace context from task headers when available. |
| `dispatcharr.celery.publish` | `producer` | Opt-in hook | `dispatcharr.celery.task.name`, `error.type`, `messaging.destination.name`, `messaging.operation.type`, `messaging.system.name` | Task publication observed by the optional Celery hooks. Propagates W3C trace context in task headers. |
| `dispatcharr.channel.session` | `server` | SystemEvent | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.session.close_reason`, `dispatcharr.stream.id`, `error.type` | Playback session derived from a channel's SystemEvents. Started by channel start or the first mid-stream event. Ends on channel stop, when reconciled absent, or at leader handoff. Span events: `dispatcharr.stream.switch`, `dispatcharr.channel.failover`, `dispatcharr.channel.buffering`, `dispatcharr.channel.reconnect`, `dispatcharr.channel.error`. |
| `dispatcharr.client.session` | `internal` | SystemEvent | `client.address`, `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.client.bytes_sent`, `dispatcharr.client.id`, `dispatcharr.stream.id`, `user.name`, `user_agent.original` | Client connection span under the channel session, emitted on disconnect. |
| `dispatcharr.django.request` | `server` | Opt-in hook | `error.type`, `http.request.method`, `url.path` | HTTP request observed by the optional Django lifecycle hooks. Record the scrubbed path without query strings, not a guessed route or status code. |
| `dispatcharr.epg.download` | `internal` | SystemEvent | `client.address`, `dispatcharr.event.channels`, `dispatcharr.output.profile.name`, `user.name`, `user_agent.original` | Programme guide download reported by a SystemEvent. |
| `dispatcharr.epg.error` | `internal` | SystemEvent | `dispatcharr.epg.source.name`, `error.type` | Failed programme guide refresh reported by a SystemEvent. |
| `dispatcharr.epg.refresh` | `internal` | SystemEvent | `dispatcharr.epg.channels.unmapped`, `dispatcharr.epg.programmes`, `dispatcharr.epg.programmes.skipped`, `dispatcharr.epg.source.name`, `dispatcharr.event.channels` | Programme guide refresh reported by a SystemEvent. |
| `dispatcharr.m3u.download` | `internal` | SystemEvent | `client.address`, `dispatcharr.event.channels`, `dispatcharr.output.profile.name`, `user.name`, `user_agent.original` | M3U download reported by a SystemEvent. |
| `dispatcharr.m3u.error` | `internal` | SystemEvent | `dispatcharr.m3u.account.name`, `error.type` | Failed M3U refresh reported by a SystemEvent. |
| `dispatcharr.m3u.refresh` | `internal` | SystemEvent | `dispatcharr.event.duration`, `dispatcharr.m3u.account.name`, `dispatcharr.m3u.streams.created`, `dispatcharr.m3u.streams.deleted`, `dispatcharr.m3u.streams.processed`, `dispatcharr.m3u.streams.stale`, `dispatcharr.m3u.streams.updated` | Refresh of an M3U account, timed using the event's elapsed duration. |
| `dispatcharr.recording.end` | `internal` | SystemEvent | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.event.reason`, `dispatcharr.recording.bytes_written`, `dispatcharr.recording.id`, `dispatcharr.recording.outcome` | DVR recording end reported by a SystemEvent. |
| `dispatcharr.recording.start` | `internal` | SystemEvent | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.recording.id` | DVR recording start reported by a SystemEvent. |
| `dispatcharr.stream.failover` | `internal` | SystemEvent | `dispatcharr.channel.name`, `dispatcharr.channel.uuid`, `dispatcharr.event.duration`, `dispatcharr.event.reason`, `dispatcharr.stream.id`, `dispatcharr.stream.previous.id`, `dispatcharr.stream.reconnect.attempt`, `error.type` | Atomic child span for a failover or channel error during playback. Sets span error status and records error.type. |
| `dispatcharr.vod.start` | `internal` | SystemEvent | `client.address`, `dispatcharr.vod.content.uuid`, `user.name` | Video-on-demand start reported by a SystemEvent. |
| `dispatcharr.vod.stop` | `internal` | SystemEvent | `client.address`, `dispatcharr.vod.content.uuid`, `user.name` | Video-on-demand stop reported by a SystemEvent. |

## Dispatcharr attribute keys

| Key | Value type or known values | Meaning |
| --- | --- | --- |
| `dispatcharr.celery.task.name` | `string` | Registered name of the Celery task, never its arguments. |
| `dispatcharr.channel.group` | `string` | Display name of the channel group. |
| `dispatcharr.channel.name` | `string` | Display name of the channel. |
| `dispatcharr.channel.number` | `double` | Display number of the channel, including fractional numbers. |
| `dispatcharr.channel.uuid` | `string` | Channel UUID for log and trace correlation. |
| `dispatcharr.client.bytes_sent` | `int` | Total bytes sent to the client before disconnection. |
| `dispatcharr.client.device` | `string` | Device identity as resolved by the configured client identity policy. |
| `dispatcharr.client.id` | `string` | Proxy client session identifier. Do not use in metrics except when full client identity is explicitly enabled. |
| `dispatcharr.drop.reason` | `redis_overflow` | Why a telemetry item was dropped. |
| `dispatcharr.epg.channels.unmapped` | `int` | Number of unmapped channels seen during a guide refresh. |
| `dispatcharr.epg.programmes` | `int` | Number of programme entries processed by a guide refresh. |
| `dispatcharr.epg.programmes.skipped` | `int` | Number of programme entries skipped by a guide refresh. |
| `dispatcharr.epg.source.name` | `string` | Configured display name of the programme guide source. |
| `dispatcharr.epg.source.status` | `disabled`, `error`, `fetching`, `idle`, `parsing`, `success` | Programme guide source refresh status. |
| `dispatcharr.epg.source.type` | `dummy`, `schedules_direct`, `xmltv` | Type of programme guide source. |
| `dispatcharr.event.channels` | `int` | Channel count reported in a refresh or download event. |
| `dispatcharr.event.duration` | `double` | Duration reported in the system event details, in seconds. |
| `dispatcharr.event.reason` | `string` | Scrubbed reason reported for a system event. |
| `dispatcharr.log.source` | `string` | Logger name parsed from the unified container log. |
| `dispatcharr.m3u.account.name` | `string` | Configured display name of the M3U account. |
| `dispatcharr.m3u.account.status` | `disabled`, `error`, `fetching`, `idle`, `parsing`, `pending_setup`, `success` | M3U account refresh status. |
| `dispatcharr.m3u.account.type` | `STD`, `XC` | M3U account type. |
| `dispatcharr.m3u.profile.name` | `string` | Configured display name of the M3U connection profile. |
| `dispatcharr.m3u.streams.created` | `int` | Number of streams created by the M3U refresh. |
| `dispatcharr.m3u.streams.deleted` | `int` | Number of streams deleted by the M3U refresh. |
| `dispatcharr.m3u.streams.processed` | `int` | Total number of streams processed by the M3U refresh. |
| `dispatcharr.m3u.streams.stale` | `int` | Number of stale streams seen during the M3U refresh. |
| `dispatcharr.m3u.streams.updated` | `int` | Number of streams updated by the M3U refresh. |
| `dispatcharr.output.profile.name` | `string` | Display name of the profile selected for playlist or guide output. |
| `dispatcharr.plugin.enabled` | `boolean` | Whether the plugin is enabled. |
| `dispatcharr.plugin.key` | `string` | Dispatcharr plugin key. |
| `dispatcharr.plugin.repo.name` | `string` | Configured display name of a plugin repository. |
| `dispatcharr.plugin.version` | `string` | Installed Dispatcharr plugin version. |
| `dispatcharr.rate.kind` | `avg`, `current` | Which transfer rate a client datapoint represents. |
| `dispatcharr.recording.bytes_written` | `int` | Number of bytes written during the DVR recording. |
| `dispatcharr.recording.id` | `int` | Dispatcharr recording row ID. |
| `dispatcharr.recording.outcome` | `cancelled`, `failed`, `success` | Outcome reported when a DVR recording ends. |
| `dispatcharr.session.close_reason` | `channel_stop`, `leader_handoff`, `reconciled_absent` | How a channel session span ended. |
| `dispatcharr.signal` | `logs`, `metrics`, `traces` | Telemetry signal being exported. |
| `dispatcharr.speedtest.bufferbloat.grade` | `string` | Bufferbloat grade from A+ to F reported by the speed test. |
| `dispatcharr.speedtest.direction` | `download`, `upload` | Speed test traffic direction. |
| `dispatcharr.speedtest.isp` | `string` | ISP display name reported by the speed test. |
| `dispatcharr.speedtest.latency.kind` | `bufferbloat`, `download_loaded`, `jitter`, `ping`, `upload_loaded` | Which speed test latency measurement is reported. |
| `dispatcharr.speedtest.server.country` | `string` | Reported country of the speed test server. |
| `dispatcharr.speedtest.server.name` | `string` | Display name of the speed test server, not its host address. |
| `dispatcharr.speedtest.via_vpn` | `boolean` | Whether the speed test left through a VPN interface. |
| `dispatcharr.stream.bitrate.kind` | `avg`, `current`, `transcode`, `video` | Which bitrate measurement a stream datapoint represents. |
| `dispatcharr.stream.buffering_speed` | `double` | Buffering speed relative to real time. |
| `dispatcharr.stream.codec.audio` | `string` | Reported audio codec. |
| `dispatcharr.stream.codec.video` | `string` | Reported video codec. |
| `dispatcharr.stream.id` | `int` | Dispatcharr stream row ID for log and trace correlation. |
| `dispatcharr.stream.previous.id` | `int` | Dispatcharr stream row ID before a switch or failover. |
| `dispatcharr.stream.reconnect.attempt` | `int` | Reconnect attempt number or attempts made before error. |
| `dispatcharr.stream.reconnect.limit` | `int` | Maximum number of reconnect attempts. |
| `dispatcharr.stream.resolution` | `string` | Reported video dimensions in pixels. |
| `dispatcharr.stream.type` | `live`, `timeshift`, `vod` | Proxy stream type. |
| `dispatcharr.usage.period` | `hour`, `month`, `today`, `week` | Sampling period for a stream usage datapoint. |
| `dispatcharr.user.level` | `int` | Dispatcharr user account level. |
| `dispatcharr.vod.content.uuid` | `string` | VOD content UUID. |

## Migrating to the shared exporter names

These names changed in one release, with no period with both. A collector has no last success
series until it first succeeds. Delivery metrics carry `otel.component.type` and
`otel.component.name` in place of `dispatcharr.signal`, and `error.type` on failures in place of
`dispatcharr.export.outcome` and `dispatcharr.drop.reason`.

| Old OTLP name | New OTLP name | Old Prometheus name | New Prometheus name |
| --- | --- | --- | --- |
| `dispatcharr.otel.collection.duration` (gauge) | `io.m7kni.exporter.collector.duration` (histogram) | `dispatcharr_otel_collection_duration_seconds` | `io_m7kni_exporter_collector_duration_seconds` |
| Attribute `dispatcharr.collector.name` | `io.m7kni.exporter.collector.name` | `dispatcharr_collector_name` | `io_m7kni_exporter_collector_name` |
| None | `io.m7kni.exporter.collector.last_success.timestamp` | None | `io_m7kni_exporter_collector_last_success_timestamp_seconds` |
| None | `io.m7kni.exporter.collector.errors` | None | `io_m7kni_exporter_collector_errors_total` |
| `dispatcharr.otel.export.duration` (gauge) | `otel.sdk.exporter.operation.duration` (histogram) | `dispatcharr_otel_export_duration_seconds` | `otel_sdk_exporter_operation_duration_seconds` |
| `dispatcharr.otel.export.batches` | Count of `otel.sdk.exporter.operation.duration` | `dispatcharr_otel_export_batches_total` | `otel_sdk_exporter_operation_duration_seconds_count` |
| `dispatcharr.otel.export.dropped` (metrics) | `otel.sdk.exporter.metric_data_point.exported` with `error.type` | `dispatcharr_otel_export_dropped_total` | `otel_sdk_exporter_metric_data_point_exported_total` |
| `dispatcharr.otel.export.dropped` (logs) | `otel.sdk.exporter.log.exported` with `error.type` | `dispatcharr_otel_export_dropped_total` | `otel_sdk_exporter_log_exported_total` |
| `dispatcharr.otel.export.dropped` (traces) | `otel.sdk.exporter.span.exported` with `error.type` | `dispatcharr_otel_export_dropped_total` | `otel_sdk_exporter_span_exported_total` |

`dispatcharr.otel.export.dropped` remains only for saturated drains of the in-process trace bridge
(`dispatcharr.drop.reason=redis_overflow`).

## Migrating from `dispatcharr_exporter` v3.4.0

The Prometheus name is what an OTLP receiver that follows the OpenTelemetry Prometheus
compatibility rules stores, such as Grafana Cloud, Mimir or Prometheus with
`translation_strategy: UnderscoreEscapingWithSuffixes`: dots become underscores, the unit adds
a suffix and counters end in `_total`. Other receivers may keep the OTLP name. Select bitrate and transfer-rate variants using their `kind` attribute.
Sum M3U account counts across status values for the old total. The old active-account total
is not exported separately from refresh status.
Speed test bandwidth combines download and upload using `dispatcharr.speedtest.direction`
and converts Mbps to bit/s. Idle, loaded and bufferbloat latency use `dispatcharr.speedtest.latency.kind`
and convert milliseconds to seconds. Packet loss is a fraction, not a percentage. Stream transfer uses bytes rather than megabytes.
Server information retains display name, country and ISP, not the host or location labels.

| Legacy metric | OTLP metric or replacement | Prometheus name |
| --- | --- | --- |
| `dispatcharr_channel_catchup_days` | `dispatcharr.channel.catchup_window` | `dispatcharr_channel_catchup_window_days` |
| `dispatcharr_channels` | `dispatcharr.channel.count` | `dispatcharr_channel_count` |
| `dispatcharr_channel_groups` | `dispatcharr.channel.group.count` | `dispatcharr_channel_group_count` |
| `dispatcharr_channel_info` | `dispatcharr.channel.sources` | `dispatcharr_channel_sources` |
| `dispatcharr_channel_source_count` | `dispatcharr.channel.sources` | `dispatcharr_channel_sources` |
| `dispatcharr_active_clients` | `dispatcharr.client.active` | `dispatcharr_client_active` |
| `dispatcharr_client_connection_duration_seconds` | `dispatcharr.client.connection.duration` | `dispatcharr_client_connection_duration_seconds` |
| `dispatcharr_client_info` | `dispatcharr.client.info` | `dispatcharr_client_info` |
| `dispatcharr_client_bytes_sent` | `dispatcharr.client.transfer` | `dispatcharr_client_transfer_bytes` |
| `dispatcharr_client_avg_transfer_rate_bps` | `dispatcharr.client.transfer.rate` | `dispatcharr_client_transfer_rate_bit_per_second` |
| `dispatcharr_client_current_transfer_rate_bps` | `dispatcharr.client.transfer.rate` | `dispatcharr_client_transfer_rate_bit_per_second` |
| `dispatcharr_epg_sources` | `dispatcharr.epg.source.count` | `dispatcharr_epg_source_count` |
| `dispatcharr_epg_source_priority` | `dispatcharr.epg.source.priority` | `dispatcharr_epg_source_priority` |
| `dispatcharr_epg_source_status` | `dispatcharr.epg.source.status` | `dispatcharr_epg_source_status` |
| `dispatcharr_exporter_info` | `dispatcharr.instance.info` | `dispatcharr_instance_info` |
| `dispatcharr_info` | `dispatcharr.instance.info` | `dispatcharr_instance_info` |
| `dispatcharr_m3u_account_status` | `dispatcharr.m3u.account.count` | `dispatcharr_m3u_account_count` |
| `dispatcharr_m3u_accounts` | `dispatcharr.m3u.account.count` | `dispatcharr_m3u_account_count` |
| `dispatcharr_m3u_account_info` | `dispatcharr.m3u.account.status` | `dispatcharr_m3u_account_status` |
| `dispatcharr_m3u_account_stream_count` | `dispatcharr.m3u.account.streams` | `dispatcharr_m3u_account_streams` |
| `dispatcharr_profile_connections` | `dispatcharr.m3u.profile.connections` | `dispatcharr_m3u_profile_connections` |
| `dispatcharr_stream_profile_connections` | `dispatcharr.m3u.profile.connections` | `dispatcharr_m3u_profile_connections` |
| `dispatcharr_profile_max_connections` | `dispatcharr.m3u.profile.connections.limit` | `dispatcharr_m3u_profile_connections_limit` |
| `dispatcharr_stream_profile_max_connections` | `dispatcharr.m3u.profile.connections.limit` | `dispatcharr_m3u_profile_connections_limit` |
| `dispatcharr_profile_connection_usage` | `dispatcharr.m3u.profile.connections.utilization` | `dispatcharr_m3u_profile_connections_utilization_ratio` |
| `dispatcharr_profile_days_to_expiry` | `dispatcharr.m3u.profile.expiry` | `dispatcharr_m3u_profile_expiry_days` |
| `dispatcharr_plugins` | `dispatcharr.plugin.count` | `dispatcharr_plugin_count` |
| `dispatcharr_plugin_info` | `dispatcharr.plugin.info` | `dispatcharr_plugin_info` |
| `dispatcharr_plugin_repos` | `dispatcharr.plugin.repo.count` | `dispatcharr_plugin_repo_count` |
| `dispatcharr_plugin_repo_info` | `dispatcharr.plugin.repo.last_fetch_time` | `dispatcharr_plugin_repo_last_fetch_time_seconds` |
| `dispatcharr_plugin_repo_last_fetch_timestamp` | `dispatcharr.plugin.repo.last_fetch_time` | `dispatcharr_plugin_repo_last_fetch_time_seconds` |
| `dispatcharr_speedtest_download_mbps` | `dispatcharr.speedtest.bandwidth` | `dispatcharr_speedtest_bandwidth_bit_per_second` |
| `dispatcharr_speedtest_upload_mbps` | `dispatcharr.speedtest.bandwidth` | `dispatcharr_speedtest_bandwidth_bit_per_second` |
| `dispatcharr_speedtest_last_attempt_success` | `dispatcharr.speedtest.last_attempt_success` | `dispatcharr_speedtest_last_attempt_success` |
| `dispatcharr_speedtest_last_attempt_timestamp_seconds` | `dispatcharr.speedtest.last_attempt_time` | `dispatcharr_speedtest_last_attempt_time_seconds` |
| `dispatcharr_speedtest_last_skip_timestamp_seconds` | `dispatcharr.speedtest.last_skip_time` | `dispatcharr_speedtest_last_skip_time_seconds` |
| `dispatcharr_speedtest_last_success_timestamp_seconds` | `dispatcharr.speedtest.last_success_time` | `dispatcharr_speedtest_last_success_time_seconds` |
| `dispatcharr_speedtest_download_latency_ms` | `dispatcharr.speedtest.latency` | `dispatcharr_speedtest_latency_seconds` |
| `dispatcharr_speedtest_jitter_ms` | `dispatcharr.speedtest.latency` | `dispatcharr_speedtest_latency_seconds` |
| `dispatcharr_speedtest_latency_ms` | `dispatcharr.speedtest.latency` | `dispatcharr_speedtest_latency_seconds` |
| `dispatcharr_speedtest_upload_latency_ms` | `dispatcharr.speedtest.latency` | `dispatcharr_speedtest_latency_seconds` |
| `dispatcharr_speedtest_packet_loss_percent` | `dispatcharr.speedtest.packet_loss` | `dispatcharr_speedtest_packet_loss_ratio` |
| `dispatcharr_speedtest_server_info` | `dispatcharr.speedtest.server.info` | `dispatcharr_speedtest_server_info` |
| `dispatcharr_active_streams` | `dispatcharr.stream.active` | `dispatcharr_stream_active` |
| `dispatcharr_stream_available_streams` | `dispatcharr.stream.available` | `dispatcharr_stream_available` |
| `dispatcharr_stream_avg_bitrate_bps` | `dispatcharr.stream.bitrate` | `dispatcharr_stream_bitrate_bit_per_second` |
| `dispatcharr_stream_current_bitrate_bps` | `dispatcharr.stream.bitrate` | `dispatcharr_stream_bitrate_bit_per_second` |
| `dispatcharr_stream_transcode_bitrate_bps` | `dispatcharr.stream.bitrate` | `dispatcharr_stream_bitrate_bit_per_second` |
| `dispatcharr_stream_video_bitrate_bps` | `dispatcharr.stream.bitrate` | `dispatcharr_stream_bitrate_bit_per_second` |
| `dispatcharr_stream_buffering_speed` | `dispatcharr.stream.buffering_speed` | `dispatcharr_stream_buffering_speed_ratio` |
| `dispatcharr_stream_active_clients` | `dispatcharr.stream.clients` | `dispatcharr_stream_clients` |
| `dispatcharr_stream_index` | `dispatcharr.stream.failover_index` | `dispatcharr_stream_failover_index` |
| `dispatcharr_stream_fps` | `dispatcharr.stream.fps` | `dispatcharr_stream_fps_per_second` |
| `dispatcharr_stream_metadata` | `dispatcharr.stream.metadata.info` | `dispatcharr_stream_metadata_info` |
| `dispatcharr_stream_total_transfer_mb` | `dispatcharr.stream.transfer` | `dispatcharr_stream_transfer_bytes` |
| `dispatcharr_stream_uptime_seconds` | `dispatcharr.stream.uptime` | `dispatcharr_stream_uptime_seconds` |
| `dispatcharr_usage_channel_bytes_total` | `dispatcharr.usage.channel.transfer` | `dispatcharr_usage_channel_transfer_bytes_total` |
| `dispatcharr_usage_last_poll_timestamp_seconds` | `dispatcharr.usage.last_poll_time` | `dispatcharr_usage_last_poll_time_seconds` |
| `dispatcharr_usage_period_bytes` | `dispatcharr.usage.period.transfer` | `dispatcharr_usage_period_transfer_bytes` |
| `dispatcharr_usage_bytes_total` | `dispatcharr.usage.transfer` | `dispatcharr_usage_transfer_bytes_total` |
| `dispatcharr_usage_user_bytes_total` | `dispatcharr.usage.user.transfer` | `dispatcharr_usage_user_transfer_bytes_total` |
| `dispatcharr_user_active_streams` | `dispatcharr.user.active_streams` | `dispatcharr_user_active_streams` |
| `dispatcharr_user_info` | `dispatcharr.user.info` | `dispatcharr_user_info` |
| `dispatcharr_user_date_joined_timestamp` | `dispatcharr.user.joined_time` | `dispatcharr_user_joined_time_seconds` |
| `dispatcharr_user_stream_limit` | `dispatcharr.user.stream_limit` | `dispatcharr_user_stream_limit` |
| `dispatcharr_stream_channel_number` | Attribute `dispatcharr.channel.number` on stream metrics. | - |
| `dispatcharr_stream_id` | Attribute `dispatcharr.stream.id` on logs and spans, not a metric dimension. | - |
| `dispatcharr_stream_programming` | No replacement metric. Programme titles would cause high series churn. | - |
| `dispatcharr_exporter_port` | Not exported. | - |
| `dispatcharr_exporter_settings_info` | Not exported. | - |
