"""OTLP metrics collector scaffold (pending design)."""

from __future__ import annotations

from typing import Any


def collect_once(settings: dict[str, Any]) -> list[dict[str, Any]]:
    """Collect one snapshot of Dispatcharr metrics for OTLP export."""
    del settings
    return []
