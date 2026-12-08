"""Experimental on-demand diagnostic profile scaffold (pending design)."""

from __future__ import annotations

from typing import Any


def capture_on_demand(settings: dict[str, Any]) -> dict[str, Any]:
    """Run an on-demand diagnostic profile capture."""
    del settings
    return {
        "status": "partial",
        "message": "On-demand diagnostic profiling is scaffolded and pending design.",
    }
