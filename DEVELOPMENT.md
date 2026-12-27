# Development

## Local workflow

Install [`uv`](https://docs.astral.sh/uv/) and [`just`](https://github.com/casey/just), then run:

```bash
just setup </dev/null
just check </dev/null
just package </dev/null
```

`just check` runs formatting, linting, types, tests and ZIP checks. Local tooling targets Python 3.15, while the shipped runtime must work on Dispatcharr's Python 3.13. CI checks both versions.

## Check telemetry with Weaver

```bash
just setup-weaver </dev/null
just check-semconv </dev/null
```

Setup verifies the pinned Weaver CLI checksum. The registry imports the [shared exporter names](https://github.com/rknightion/.github/tree/main/telemetry/registry) from a release of `rknightion/.github`, listed in `registry/shared.yaml`. They need Weaver 0.30.0 or later. The SemConv job checks the `registry/` schema and compares the [generated telemetry reference](docs/reference/telemetry.md) and Python constants with fresh output. Change the registry or templates and run `just gen-semconv` rather than editing the generated files.

Blocked M3U and EPG requests and failed sign-ins omit attempted usernames from SystemEvent logs for privacy. Successful sign-ins and sign-outs carry the authenticated username when present.

The final step runs the actual collectors, log tailer, event correlator and opt-in worker hooks with synthetic sources. It posts uncompressed protobuf on loopback and checks Weaver's JSON report for receipt, definition matches and zero violations. It does not connect to Dispatcharr or need credentials. The registry dependency is public; the gate may need network access to resolve it. The check is not evidence that an external receiver, a real worker or a live deployment is healthy.

## Validate on a disposable dev host

The maintainer can preview the recipe without building or connecting. `--yes` below only bypasses the confirmation for the dry run.

```bash
just --yes --dry-run deploy-dev dev.example.test </dev/null
```

Only run the real recipe against an isolated dev instance that can tolerate a reload of **all** plugins. Disable this plugin before replacing its code. Use a trusted SSH host with a known host key, Python 3 on the dev host and permission to install into the plugin directory. The recipe builds and validates a fresh ZIP, installs it with UID/GID `1000:1000` via non-interactive `sudo`, and preserves any previous code at the path it prints. It does not enable the plugin, change settings or replace its separate data directory.

`deploy-dev` takes `host`, optional `remote_dir` (under the host's plugin mount) and optional `api_url` (resolved from the SSH host, not your laptop). Use the numeric loopback origin for local HTTP; use HTTPS for a non-loopback origin. Set the short-lived admin JWT access token in `DISPATCHARR_TOKEN` in the invoking environment without typing it as part of a shell command or turning on shell tracing. For example, use Bash's silent `read -rs DISPATCHARR_TOKEN` followed by `export DISPATCHARR_TOKEN`, run `just deploy-dev dev.example.test` and confirm, then `unset DISPATCHARR_TOKEN`. The recipe sends the token on SSH stdin, not in a command argument. Never store it in a tracked file. If reload fails, inspect the installed and saved previous code before retrying; the recipe does not roll back an ambiguous HTTP result.

After installation:

1. Enable the plugin in Dispatcharr, review the manifest v2 capabilities and verify `GET /api/plugins/plugins/dispatcharr2otel/service-health/` reports `running`. Configure a dev OTLP/HTTP receiver using the [setup guide](docs/index.md#set-up-the-plugin).
2. Tune one test channel with two clients, switch streams or trigger a failover, and check that the receiver sees metrics, scrubbed file logs, structured logs and linked playback traces. With default client identity, check for no client IDs on metrics and no provider URLs. For explicit opt-in testing, send a test API request that queues a Celery task and verify the request and task spans share trace context.
3. Disable the plugin. Check the service stops within the host's expected join window, inspect database connection behaviour and confirm the test playback was not interrupted. See the [handoff limits](docs/architecture.md#delivery-and-handoff) if the service is slow to stop.
