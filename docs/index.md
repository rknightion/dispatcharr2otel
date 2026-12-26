# dispatcharr2otel

An OpenTelemetry plugin for Dispatcharr v0.34.0 or newer. The plugin pushes metrics, logs and traces as OTLP/HTTP protobuf. It does not run a Prometheus endpoint or use OTLP/gRPC. On-demand profiling is deferred to v0.2.0.

## Set up the plugin

1. Import the plugin ZIP in Dispatcharr. Review its manifest v2 capabilities before enabling it: `persistent_service`, `outbound_network`, `proxy_internals` and `user_data`.
2. Set `otlp_endpoint` to the receiver's base URL, such as `https://collector.example`. Do not add `/v1/metrics`, `/v1/logs` or `/v1/traces`; the plugin appends them. Do not put credentials, query strings or fragments in the URL. When upgrading, remove any of these signal suffixes from an existing endpoint, including after a path prefix. Otherwise validation pauses exports until you correct the setting.
3. Use HTTPS if the receiver needs `otlp_headers`. Enter comma-separated `key=value` pairs, percent-encoding any commas in values. Use `otlp_ca_bundle` for a private trust chain. Keep the gzip default unless the receiver needs `otlp_compression` set to `none`.
4. Use **Test OTLP Connection** in Dispatcharr. This sends an empty metrics request to check the endpoint and authentication, not to prove that all three signals are routed. If it fails, use the reported cause to check your settings and receiver. Check the receiver for actual samples after enabling the plugin.

Keep the default `service_name` unless your deployment groups services differently. An unset `service_instance_id` uses the stable ID in plugin storage. Set `deployment_environment` appropriately; `service_namespace` and `host_name` are optional. See the [signal guide](signals.md) for privacy controls to review before sending telemetry outside the dev environment.

## Check delivery

Use **OTLP Exporter Status** and select **View Status** in Dispatcharr to see whether exports are paused after an authentication failure. It shows the leader's last success and failure times in UTC and the last failure cause for metrics, logs and traces. A past failure remains visible after a success. If neither has occurred for a signal, it reports no delivery attempts. The action reads a Redis snapshot; it does not send a test request. The leader refreshes the snapshot at most once every 10 seconds, except when the authentication pause changes. It expires after 30 seconds and is cleared on leadership loss when possible. If status is unavailable, check that a leader is running and Redis is reachable. Times and causes start fresh with a new leader.

A successful connection test does not resume exports paused after an HTTP 401 or 403 response. Correct the settings and save a change, or reload the plugin, to resume exports. The status reports authentication pauses only; invalid settings can also pause exports. If the Dispatcharr log says `OTLP exports are paused`, correct the reported setting. This warning repeats at most every five minutes while settings remain invalid.

For delivery failures, the Dispatcharr log carries a warning naming the signal and the cause, such as rejected credentials, rate limiting, a failed DNS lookup, an untrusted TLS certificate or a refused connection, at most once every five minutes for each cause. An info line follows when that signal succeeds again.

## Further reading

- [Telemetry signals and settings](signals.md)
- [Generated telemetry reference and migration mapping](reference/telemetry.md)
- [Example Grafana dashboard](dashboard.md)
- [Runtime architecture and delivery limits](architecture.md)
- [Development, Weaver checks and dev validation](https://github.com/rknightion/dispatcharr2otel/blob/main/DEVELOPMENT.md) (for contributors, on GitHub)
