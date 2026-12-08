set shell := ["bash", "-euo", "pipefail", "-c"]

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

# Run the full local and CI gate
[group('check')]
check: fmt-check lint typecheck test check-plugin
