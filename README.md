# dispatcharr2otel

OpenTelemetry plugin for [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) (`manifest_version: 2`, Dispatcharr `>= v0.34.0`).

> **Status**: Repository scaffolding and CI are in place. Signal collectors, OTLP transport, and plugin settings are queued for the architecture design phase before implementation.

## Planned signal scope

- **OTLP Metrics**: Leader-elected persistent service exporting channel, stream, client, M3U, EPG, Celery, and plugin metrics over OTLP/HTTP.
- **OTLP Logs**: Log tailing of Dispatcharr's unified `/data/logs/dispatcharr.log` plus structured `SystemEvent` records.
- **OTLP Traces**: Event-derived lifecycle traces (channel playback sessions, stream failovers, M3U/EPG refreshes, DVR recordings) plus optional in-process Django/Celery hooks.
- **On-demand Profiles (experimental)**: Manual diagnostic profile capture action; continuous profiling remains best handled host-side (for example via Alloy `pyroscope.ebpf`).

## Design constraints

- **Self-contained pure Python (`>= 3.13`)**: Dispatcharr does not install third-party plugin packages yet, so the packaged plugin uses only Python stdlib and packages already present in Dispatcharr, speaking standard OTLP/HTTP JSON.
- **Manifest v2 compliant**: Declares explicit capabilities (`persistent_service`, `outbound_network`, `proxy_internals`, `user_data`), uses `context["start_service"]`, and avoids `Dispatcharr/Plugins` CodeQL bypass patterns.
- **Privacy by default**: Never exports IPTV source URLs, secrets, or unredacted credentials in telemetry attributes.

## Development

Requires [`uv`](https://docs.astral.sh/uv/) and [`just`](https://github.com/casey/just).

```bash
just setup
just check
just package
```

## Documentation

Project documentation lives in [`docs/`](docs/) and is published on [m7kni.io](https://m7kni.io).

## Licence

[MIT](LICENSE)
