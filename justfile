set shell := ["bash", "-euo", "pipefail", "-c"]

# Weaver uses the same clone error heading for bad refs and transport failures,
# and can wrap the heading and cause onto different lines. Retry only the latter.
weaver_retry := '''
weaver_retry() (
    log=$(mktemp)
    trap 'rm -f "$log"' EXIT
    for attempt in 1 2 3; do
        if "$@" > "$log" 2>&1; then
            cat "$log"
            exit
        else
            status=$?
        fi
        cat "$log" >&2
        if [ "$attempt" -eq 3 ] ||
            ! grep -Fq 'Git error occurred while cloning' "$log" ||
            ! grep -Eq 'An I/?O error occurred when talking to the server' "$log"; then
            exit "$status"
        fi
        printf 'Weaver registry clone failed (attempt %s/3); retrying in %ss\n' "$attempt" "$attempt" >&2
        sleep "$attempt"
    done
)
'''

# Show the task surface
default:
    @just --list

# Sync the development environment from uv.lock
setup:
    uv sync --locked

# Format Python sources and this justfile in place
[group('check')]
fmt:
    uv run --locked ruff format .
    just --fmt

# Verify formatting of Python sources and this justfile without modifying files
[group('check')]
fmt-check:
    uv run --locked ruff format --check .
    just --fmt --check

# Lint Python sources without autofix
[group('check')]
lint:
    uv run --locked ruff check --no-fix .

# Static type-check with ty
[group('check')]
typecheck:
    uv run --locked ty check

# Run the unit test suite
[group('check')]
test:
    uv run --locked pytest

# Byte-compile shipped modules, verify version sync and validate the packaged plugin ZIP
[group('check')]
check-plugin:
    uv run --locked python -m compileall -q dispatcharr2otel
    uv run --locked python tools/check_versions.py
    uv run --locked python tools/build_zip.py --check

# Build the distributable Dispatcharr plugin ZIP into dist/
[group('build')]
package:
    uv run --locked python tools/build_zip.py

# Regenerate the example Grafana dashboard
[group('gen')]
gen-dashboard:
    uv run --locked python tools/build_dashboard.py

# Verify the committed Grafana dashboard matches its generator
[group('check')]
check-dashboard:
    tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT; \
        uv run --locked python tools/build_dashboard.py "$tmp/dispatcharr.json" > /dev/null; \
        diff -u deploy/grafana/dispatcharr.json "$tmp/dispatcharr.json" || { echo 'Dashboard JSON is stale; run just gen-dashboard.' >&2; exit 1; }

# Install or verify the pinned Weaver CLI
[group('gen')]
setup-weaver:
    python3 tools/install_weaver.py

# Regenerate the checked-in semantic conventions
[group('gen')]
gen-semconv:
    tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT; \
        just _render-semconv "$tmp"; \
        cp "$tmp/_semconv.py" dispatcharr2otel/_semconv.py; \
        mkdir -p docs/reference; \
        cp "$tmp/telemetry.md" docs/reference/telemetry.md

# Validate the registry, generated files and actual OTLP payloads
[group('check')]
check-semconv:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ weaver_retry }}
    weaver_retry .tools/weaver registry check --v2 -r registry/
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    just _render-semconv "$tmp"
    stale=0
    diff -u dispatcharr2otel/_semconv.py "$tmp/_semconv.py" || stale=1
    diff -u docs/reference/telemetry.md "$tmp/telemetry.md" || stale=1
    if (( stale )); then echo 'Generated SemConv files differ; run just gen-semconv.' >&2; exit 1; fi
    python3 -m tools.live_check

# Build, install and reload on a disposable dev host (preview with just --dry-run)
[confirm]
[group('build')]
deploy-dev host remote_dir="/opt/dispatcharr/data/plugins/dispatcharr2otel" api_url="http://127.0.0.1:9191":
    python3 -m tools.deploy_dev -- {{ quote(host) }} {{ quote(remote_dir) }} {{ quote(api_url) }}

_render-semconv output:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ weaver_retry }}
    weaver_retry .tools/weaver registry generate --v2 -r registry/ -t templates/registry python {{ quote(output) }}
    weaver_retry .tools/weaver registry generate --v2 -r registry/ -t templates/registry markdown {{ quote(output) }}

# Run the full local and CI gate
[group('check')]
check: fmt-check lint typecheck test check-plugin check-dashboard
