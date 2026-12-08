"""Pure-Python OTLP/HTTP JSON transport placeholder."""

from __future__ import annotations

DEFAULT_METRICS_PATH = "/v1/metrics"
DEFAULT_LOGS_PATH = "/v1/logs"
DEFAULT_TRACES_PATH = "/v1/traces"
DEFAULT_PROFILES_PATH = "/v1development/profiles"


def signal_url(base_endpoint: str, signal_path: str) -> str:
    """Join an OTLP/HTTP base endpoint and signal path without duplicate slashes."""
    return f"{base_endpoint.rstrip('/')}/{signal_path.lstrip('/')}"
