# Development

## Prerequisites

- [`uv`](https://docs.astral.sh/uv/)
- [`just`](https://github.com/casey/just)

## Local workflow

```bash
just setup        # Sync locked Python dev environment
just check        # Run formatting, linting, type-checking, tests, and ZIP checks
just package      # Build dist/dispatcharr2otel-<version>.zip
```

## Runtime compatibility

Local tooling uses Python 3.15 (`.python-version`) to match the `rknightion` fleet standard, while shipped plugin code under `dispatcharr2otel/` targets Python 3.13 to match Dispatcharr's container runtime. CI runs the test suite on both Python 3.13 and Python 3.15.
