"""OTLP logs collector scaffold (pending design)."""

from __future__ import annotations

from typing import Any


def poll_once(settings: dict[str, Any]) -> list[dict[str, Any]]:
    """Poll Dispatcharr log sources and SystemEvent rows for OTLP export."""
    del settings
    return []
