"""Sentinel for on-demand profiling, not exposed as a plugin action."""

from __future__ import annotations

from typing import Any


def capture_on_demand(settings: dict[str, Any]) -> dict[str, Any]:
    """Return the release status without collecting or exporting a profile."""
    del settings
    return {
        "status": "error",
        "message": "On-demand profiling is deferred to v0.2.0.",
    }
