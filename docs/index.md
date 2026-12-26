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
2. Set `otlp_endpoint` to the receiver's base URL, such as `https://collector.example`, or [route signals separately](#route-signals-separately). The plugin appends `/v1/metrics`, `/v1/logs` or `/v1/traces` to the base URL. When upgrading, remove any of these suffixes from an existing base URL, including after a path prefix. Otherwise validation pauses exports until you correct the setting. Do not put credentials, query strings or fragments in any endpoint URL.
3. Use HTTPS if the receiver needs `otlp_headers`. Enter comma-separated `key=value` pairs, percent-encoding any commas in values. Use `otlp_ca_bundle` for a private trust chain. If your receiver requires a client certificate, [configure mutual TLS](#configure-mutual-tls). Keep the gzip default unless the receiver needs `otlp_compression` set to `none`.
4. Use **Test OTLP Connection** in Dispatcharr. This sends an empty metrics request to check the endpoint and authentication, not to prove that all three signals are routed. If it fails, use the reported cause to check your settings and receiver. Check the receiver for actual samples after enabling the plugin.

Keep the default `service_name` unless your deployment groups services differently. An unset `service_instance_id` uses the stable ID in plugin storage. Set `deployment_environment` appropriately; `service_namespace` and `host_name` are optional. See the [signal guide](signals.md) for privacy controls to review before sending telemetry outside the dev environment.

## Route signals separately

Set `otlp_metrics_endpoint`, `otlp_logs_endpoint` or `otlp_traces_endpoint` to the complete URL, including any path the receiver expects. The plugin sends to that URL without appending a signal path. Leave a setting blank to use the base URL for that signal. You can omit the base URL if every enabled signal has its own URL. An invalid endpoint or header setting pauses all exports, even if its signal is disabled. **Test OTLP Connection** uses the metrics URL or falls back to the base URL. It needs one of these URLs even when metrics export is disabled.

A signal inherits `otlp_headers` only if it uses the base endpoint or an override with the same scheme, host and port. If you omit the base URL, shared headers are not sent to any signal endpoint. Set `otlp_metrics_headers`, `otlp_logs_headers` or `otlp_traces_headers` to supply headers for that signal instead. These use the same format as `otlp_headers` and replace the shared values, rather than merging with them.

## Configure mutual TLS

Set `otlp_client_certificate` to the PEM client certificate or certificate chain and `otlp_client_key` to its unencrypted PEM private key. Set both files or leave both blank. As with `otlp_ca_bundle`, paths can be absolute or relative to the plugin's data directory. Encrypted keys fail to load without a prompt.

These settings apply to every HTTPS endpoint, including signal-specific endpoints. Use only endpoints you trust with this client identity. The receiver's certificate is still verified against `otlp_ca_bundle` or the system trust store.

## Check delivery

Use **OTLP Exporter Status** and select **View Status** in Dispatcharr to see whether any signal is paused after an authentication failure. It shows the leader's last success and failure times in UTC and the last failure cause for metrics, logs and traces. A past failure remains visible after a success. If neither has occurred for a signal, it reports no delivery attempts. The action reads a Redis snapshot; it does not send a test request. The leader refreshes the snapshot at most once every 10 seconds, except when the overall authentication pause flag changes. It expires after 30 seconds and is cleared on leadership loss when possible. If status is unavailable, check that a leader is running and Redis is reachable. Times and causes start fresh with a new leader.

An HTTP 401 or 403 pauses only the affected signal. A successful connection test does not clear that pause. Correct the settings and save a change, or reload the plugin, to resume exports. The status reports authentication pauses only; invalid settings can also pause exports. If the Dispatcharr log says `OTLP exports are paused`, correct the reported setting. Messages about invalid endpoints, headers and TLS files use the setting's label in the Dispatcharr form. This warning repeats at most every five minutes while settings remain invalid.

For delivery failures, the Dispatcharr log carries a warning naming the signal and the cause, such as rejected credentials, rate limiting, a failed DNS lookup, an untrusted TLS certificate or a refused connection, at most once every five minutes for each cause. An info line follows when that signal succeeds again.

## Further reading

- [Telemetry signals and settings](signals.md)
- [Generated telemetry reference and migration mapping](reference/telemetry.md)
- [Example Grafana dashboard](dashboard.md)
- [Runtime architecture and delivery limits](architecture.md)
- [Development, Weaver checks and dev validation](https://github.com/rknightion/dispatcharr2otel/blob/main/DEVELOPMENT.md) (for contributors, on GitHub)
