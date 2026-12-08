# Telemetry Signals

`dispatcharr2otel` targets standard OTLP/HTTP JSON export across four signal areas:

## Metrics

Collected from the leader-elected persistent service by reading Dispatcharr ORM state, live-proxy Redis state, Celery task state, and plugin health. Emitted to `/v1/metrics` on a configurable interval, with cardinality controls and no source URLs or credentials in attributes.

## Logs

Combines two Dispatcharr sources and exports to `/v1/logs`:

- **Unified container log tail**: Tails `/data/logs/dispatcharr.log` across log rotations, preserving the canonical severity and source fields written by Dispatcharr's `log_collector.py`.
- **Structured `SystemEvent` records**: Streams lifecycle events (`channel_start`, `channel_stop`, `channel_failover`, `client_connect`, `stream_switch`, `m3u_refresh`, `epg_refresh`, and DVR events).

## Traces

Designed around two complementary layers exported to `/v1/traces`:

- **Event-derived lifecycle traces** (default, leader-only): Builds spans from channel playback lifecycles, stream failovers, M3U/EPG refreshes, and DVR jobs without per-worker monkey-patching.
- **In-process hooks** (opt-in): Public Django signals, database query wrappers, and Celery task signals for request-to-task tracing.

## On-demand Profiles (experimental)

Provides a manual diagnostic action for capturing a short Python stack or allocation sample from the plugin process. Continuous whole-container profiling (covering FFmpeg, PostgreSQL, Nginx, and every uWSGI/Celery worker) is deliberately left to host-side eBPF profilers such as Grafana Alloy `pyroscope.ebpf`.
