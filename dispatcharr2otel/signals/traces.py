"""OTLP traces collector scaffold (pending design)."""

from __future__ import annotations

from typing import Any


def poll_once(settings: dict[str, Any]) -> list[dict[str, Any]]:
    """Collect lifecycle spans from Dispatcharr events for OTLP export."""
    del settings
    return []
