"""Dispatcharr manifest v2 plugin entrypoint for dispatcharr2otel."""

from __future__ import annotations

import json
import os
from typing import Any, ClassVar

from .signals import logs, metrics, profiles, traces


def _load_manifest() -> dict[str, Any]:
    """Read plugin.json beside this module using built-in open()."""
    manifest_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "plugin.json")
    with open(manifest_path, encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise TypeError("plugin.json must contain a JSON object")
    return data


_MANIFEST = _load_manifest()


class Plugin:
    """Dispatcharr OpenTelemetry plugin (scaffolding pending architecture design)."""

    name: str = str(_MANIFEST["name"])
    version: str = str(_MANIFEST["version"])
    description: str = str(_MANIFEST["description"])
    author: str = str(_MANIFEST["author"])
    help_url: str = str(_MANIFEST["help_url"])
    fields: ClassVar[list[dict[str, Any]]] = list(_MANIFEST.get("fields", []))
    actions: ClassVar[list[dict[str, Any]]] = list(_MANIFEST.get("actions", []))

    def __init__(self) -> None:
        self._running: bool = False

    def on_leader_acquired(self, context: dict[str, Any]) -> None:
        """Start the leader-elected telemetry service when this worker holds the lease."""
        if self._running:
            return
        start_service = context.get("start_service")
        if not callable(start_service):
            return
        self._running = True
        start_service(lambda stop_event: self._run_service(stop_event, context), name="otlp")

    def on_leader_lost(self, context: dict[str, Any]) -> None:
        """Release local service state after Dispatcharr stops the leader service thread."""
        del context
        self._running = False

    def stop(self, context: dict[str, Any]) -> None:
        """Clean up plugin state on disable, reload, or uninstall."""
        del context
        self._running = False

    def run(self, action: str, params: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
        """Handle manual UI actions."""
        del params
        if action not in ("test_connection", "capture_profile"):
            return {"status": "error", "message": "Unknown plugin action."}
        try:
            settings = self._read_settings(context)
        except Exception:  # noqa: BLE001 - Convert Dispatcharr getter errors to a safe UI result.
            return {"status": "error", "message": "Could not read current plugin settings."}

        if action == "test_connection":
            endpoint = str(settings.get("otlp_endpoint") or "").strip()
            if not endpoint:
                return {
                    "status": "error",
                    "message": "Configure otlp_endpoint before testing connectivity.",
                }
            return {
                "status": "partial",
                "message": "OTLP endpoint is configured; runtime wiring is pending.",
            }

        if not bool(settings.get("enable_on_demand_profiles", False)):
            return {
                "status": "error",
                "message": "Enable on-demand diagnostic profiles in plugin settings first.",
            }
        return profiles.capture_on_demand(settings)

    def _run_service(self, stop_event: Any, context: dict[str, Any]) -> None:
        """Leader-elected background telemetry loop (scaffold)."""
        logger = context.get("logger")
        try:
            while not stop_event.is_set():
                settings = self._read_settings(context)
                interval = max(5.0, float(settings.get("metrics_interval_seconds") or 15))
                if bool(settings.get("enable_metrics", True)):
                    metrics.collect_once(settings)
                if bool(settings.get("enable_logs", True)):
                    logs.poll_once(settings)
                if bool(settings.get("enable_traces", True)):
                    traces.poll_once(settings)
                stop_event.wait(interval)
        except Exception:  # noqa: BLE001 - Do not disclose settings or exceptions from the host.
            message = "dispatcharr2otel leader service stopped with an error"
            if logger is not None:
                logger.error(message)
            raise RuntimeError(message) from None
        finally:
            self._running = False

    @staticmethod
    def _read_settings(context: dict[str, Any]) -> dict[str, Any]:
        getter = context.get("get_settings")
        raw = getter() if callable(getter) else context.get("settings")
        return dict(raw) if isinstance(raw, dict) else {}
