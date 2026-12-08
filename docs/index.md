# dispatcharr2otel

OpenTelemetry plugin for Dispatcharr (`manifest_version: 2`, Dispatcharr `v0.34.0` or newer).

`dispatcharr2otel` exports OpenTelemetry signals over standard OTLP/HTTP without requiring third-party packages to be installed into the Dispatcharr container.

## Status

The repository scaffolding, manifest v2 skeleton, packaging checks, and CI pipeline are in place. Detailed signal schemas, transport design, and configuration fields are being finalised in the design round before implementation begins.

## Next steps

- Read [Telemetry Signals](signals.md) for the planned Metrics, Logs, Traces, and Profiles scope.
- Read [Architecture](architecture.md) for Dispatcharr plugin runtime and security constraints.
- Read [Development](development.md) to run `just check` and build plugin ZIP archives locally.
