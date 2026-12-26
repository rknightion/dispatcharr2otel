# dispatcharr2otel

An OpenTelemetry plugin for Dispatcharr v0.34.0 or newer. The plugin pushes metrics, logs and traces as OTLP/HTTP protobuf. It does not run a Prometheus endpoint or use OTLP/gRPC. On-demand profiling is deferred to v0.2.0.

## Verify the release ZIP

Before importing a ZIP from [GitHub Releases](https://github.com/rknightion/dispatcharr2otel/releases),
use the GitHub CLI to verify that the downloaded file matches one built by this repository's release workflow.
Replace `VERSION` with the version in the file name.

```sh
gh attestation verify dispatcharr2otel-VERSION.zip --repo rknightion/dispatcharr2otel
```

Releases published before build attestations were enabled cannot be verified this way.

## Set up the plugin

1. Import the plugin ZIP in Dispatcharr. Review its manifest v2 capabilities before enabling it: `persistent_service`, `outbound_network`, `proxy_internals` and `user_data`.
2. Set `otlp_endpoint` to the receiver's base URL, such as `https://collector.example`. Do not add `/v1/metrics`, `/v1/logs` or `/v1/traces`; the plugin appends them. Do not put credentials, query strings or fragments in the URL.
3. Use HTTPS if the receiver needs `otlp_headers`. Enter comma-separated `key=value` pairs, percent-encoding any commas in values. Use `otlp_ca_bundle` for a private trust chain. Keep the gzip default unless the receiver needs `otlp_compression` set to `none`.
4. Use **Test OTLP Connection** in Dispatcharr. This sends an empty metrics request to check the endpoint and authentication, not to prove that all three signals are routed. Check the receiver for actual samples after enabling the plugin. If exports fail later, the Dispatcharr log carries a warning naming the signal and the cause, such as rejected credentials (which pause exports until the OTLP settings change), rate limiting, a failed DNS lookup, an untrusted TLS certificate or a refused connection, at most once every five minutes for each cause. An info line follows when that signal succeeds again.

Keep the default `service_name` unless your deployment groups services differently. An unset `service_instance_id` uses the stable ID in plugin storage. Set `deployment_environment` appropriately; `service_namespace` and `host_name` are optional. See the [signal guide](signals.md) for privacy controls to review before sending telemetry outside the dev environment.

## Further reading

- [Telemetry signals and settings](signals.md)
- [Generated telemetry reference and migration mapping](reference/telemetry.md)
- [Example Grafana dashboard](dashboard.md)
- [Runtime architecture and delivery limits](architecture.md)
- [Development, Weaver checks and dev validation](https://github.com/rknightion/dispatcharr2otel/blob/main/DEVELOPMENT.md) (for contributors, on GitHub)
