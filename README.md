# dispatcharr2otel

OpenTelemetry plugin for [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) v0.34.0 or newer. It pushes metrics, logs and traces to an OTLP/HTTP receiver as binary protobuf, with gzip on by default. The manifest v2 ZIP needs no extra Python packages in the Dispatcharr container.

- **Metrics** cover inventory, live/VOD/catch-up streams and clients, Celery queues and exporter health. Packet Slapper and Stream Usage snapshots are opt-in. Client device names can use a static map or opt-in UDP PTR lookups.
- **Logs** combine the rotating container log with structured `SystemEvent` records.
- **Traces** follow playback, refreshes and recordings from `SystemEvent` records. Optional Django and Celery hooks send spans through Redis to the elected exporter.

On-demand profiling is deferred to v0.2.0. There is no profiling action in v0.1.0.

## Get started

Install the plugin ZIP, review the requested capabilities and set the OTLP/HTTP base endpoint. See the [setup guide](docs/index.md) and the generated [telemetry reference and exporter migration mapping](docs/reference/telemetry.md). An example [Grafana dashboard](docs/dashboard.md) covers every signal.

For development, see the [development guide](docs/development.md). `just check-semconv` checks the registry and generated files, then sends real protobuf from synthetic Dispatcharr sources to the pinned Weaver receiver.

## Licence

[MIT](LICENSE)
