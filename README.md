# dispatcharr2otel - OpenTelemetry plugin for Dispatcharr

[![Docs](https://img.shields.io/badge/docs-m7kni.io-003f40)](https://m7kni.io/dispatcharr2otel/)
[![Release](https://img.shields.io/github/v/release/rknightion/dispatcharr2otel)](https://github.com/rknightion/dispatcharr2otel/releases/latest)
[![CI](https://github.com/rknightion/dispatcharr2otel/actions/workflows/ci.yml/badge.svg)](https://github.com/rknightion/dispatcharr2otel/actions/workflows/ci.yml)
[![Dispatcharr](https://img.shields.io/badge/Dispatcharr-v0.34.0%2B-003f40)](https://github.com/Dispatcharr/Dispatcharr)
[![Licence: MIT](https://img.shields.io/badge/licence-MIT-blue)](LICENSE)

OpenTelemetry plugin (`manifest_version: 2`) for [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) IPTV and stream management (v0.34.0 or newer). It pushes metrics, logs and traces to an OTLP/HTTP receiver as binary protobuf with gzip enabled by default. The packaged ZIP runs on Dispatcharr's Python 3.13 runtime with zero external Python dependencies and no listening port to expose.

The plugin runs inside Dispatcharr's elected leader service. Send telemetry to an OTLP/HTTP
receiver such as OpenTelemetry Collector, Grafana Alloy or Grafana Cloud. For a Prometheus-based
metrics setup, use an OTLP receiver to ingest the metrics.

![Grafana overview dashboard showing Dispatcharr plugin health, active streams and clients, provider slot usage, stream bitrate and SystemEvents](docs/images/dashboard-overview.png)

## Quick start

1. Download `dispatcharr2otel-<version>.zip` and its `.sha256` checksum from [GitHub Releases](https://github.com/rknightion/dispatcharr2otel/releases/latest).
   The [setup guide](docs/index.md#verify-the-release-zip) shows how to verify the build attestation before uploading.
2. In Dispatcharr, open **Plugins**, upload the ZIP, review the manifest v2 capabilities (`persistent_service`, `outbound_network`, `proxy_internals`, `user_data`) and enable the plugin.
3. Set **OTLP/HTTP base endpoint** (`otlp_endpoint`) to your receiver's base URL (for example `https://collector.example` - omit `/v1/metrics`, `/v1/logs` and `/v1/traces`), configure `otlp_headers` over HTTPS if authentication is required, and run **Test OTLP Connection**.
4. Optionally push the bundled 8-tab Grafana v2 dashboard (`deploy/grafana/dispatcharr.json`, requires Grafana 12 or newer) with [gcx](https://github.com/grafana/gcx):

```sh
gcx resources push -p deploy/grafana/dispatcharr.json --omit-manager-fields
```

Use **OTLP Exporter Status** to see the last delivery attempt for each signal. The
[setup guide](https://m7kni.io/dispatcharr2otel/) covers TLS CA bundles, privacy defaults and troubleshooting.

## Telemetry signals

| Signal | Coverage | Controls and correlation |
| --- | --- | --- |
| **Metrics** | Inventory, live/VOD/catch-up streams and clients, M3U accounts and profiles, EPG sources, Celery queues and exporter health | Opt-in Packet Slapper and Stream Usage snapshots, per-user and per-channel stats, and client identity controls (static device map or opt-in UDP PTR lookups) |
| **Logs** | Rotating container log (`/data/logs/dispatcharr.log`) and structured `SystemEvent` records | Independent checkpoints, credential scrubbing and trace/span ID correlation on lifecycle events |
| **Traces** | Event-derived spans for channel playback, stream switches, failovers, M3U/EPG refreshes, VOD and recordings | Opt-in Django request and Celery task hooks bridged through Redis with W3C trace context propagation |

Migrating from `dispatcharr_exporter` v3.4.0? The generated [telemetry reference](docs/reference/telemetry.md#migrating-from-dispatcharr_exporter-v340) maps legacy metric names to their OpenTelemetry and Prometheus equivalents.

## Architecture

```mermaid
flowchart LR
    subgraph Dispatcharr["Dispatcharr (v0.34.0+)"]
        sources["ORM, Redis proxy state, Celery queues"]
        logs["Container log file and SystemEvents"]
        workers["Django and Celery workers (opt-in hooks)"]
        bridge["Bounded Redis span bridge"]
        leader["dispatcharr2otel (elected leader service)"]

        sources --> leader
        logs --> leader
        workers --> bridge
        bridge --> leader
    end

    receiver["OTLP/HTTP receiver (Collector, Alloy or Grafana Cloud)"]
    grafana["Grafana (metrics, logs and traces)"]

    leader -->|"OTLP/HTTP protobuf (/v1/metrics, /v1/logs, /v1/traces)"| receiver
    receiver --> grafana
```

Only the elected leader generation collects and exports telemetry, keeping durable checkpoints under `context["data_dir"]`. Workers never block on collector HTTP requests. See [architecture](docs/architecture.md) for delivery semantics and leadership handoff budgets.

## Documentation

Full documentation is published at [m7kni.io/dispatcharr2otel](https://m7kni.io/dispatcharr2otel/) and maintained in [`docs/`](docs/index.md):

- [Setup guide](docs/index.md) - installation, OTLP settings and connection checks
- [Telemetry signals](docs/signals.md) - collectors, privacy controls and tracing options
- [Telemetry reference](docs/reference/telemetry.md) - Weaver-generated schema and `dispatcharr_exporter` migration mapping
- [Grafana dashboard](docs/dashboard.md) - tabs, variables and panel notes for `deploy/grafana/dispatcharr.json`
- [Architecture](docs/architecture.md) - runtime ownership, checkpoints and handoff limits
- [Development](DEVELOPMENT.md) - local tooling, Weaver validation and dev deployment (for contributors)

## Development

Install [`uv`](https://docs.astral.sh/uv/) and [`just`](https://github.com/casey/just), then run:

```sh
just setup </dev/null
just check </dev/null
just check-semconv </dev/null
```

`just check` runs formatting, Ruff lint, `ty` type-checking, pytest, plugin ZIP validation and dashboard sync checks. `just check-semconv` validates the registry and generated files, then sends real protobuf from synthetic Dispatcharr sources to the pinned Weaver receiver.

## Licence

[MIT](LICENSE)
