"""Tests for Plugin leader lifecycle, action dispatch, and OTLP URL helper."""

from __future__ import annotations

import threading
from typing import Any

from dispatcharr2otel import Plugin, __version__
from dispatcharr2otel.otlp import DEFAULT_METRICS_PATH, signal_url


def test_plugin_metadata_matches_package_version() -> None:
    plugin = Plugin()
    assert plugin.version == __version__
    assert plugin.name == "Dispatcharr2OTel"
    assert isinstance(plugin.fields, list) and plugin.fields
    assert isinstance(plugin.actions, list) and plugin.actions


def test_leader_lifecycle_starts_service_once_and_stops_cleanly() -> None:
    plugin = Plugin()
    started: list[str] = []
    entered = threading.Event()
    stop_event = threading.Event()

    def fake_start_service(target: Any, *, name: str | None = None) -> None:
        started.append(name or "")
        stop_event.set()
        target(stop_event)
        entered.set()

    context = {
        "settings": {"metrics_interval_seconds": 15},
        "start_service": fake_start_service,
    }
    plugin.on_leader_acquired(context)
    assert entered.is_set()
    assert started == ["otlp"]

    plugin.on_leader_lost(context)
    plugin.stop(context)


def test_run_actions_validate_settings_and_unknown_action() -> None:
    plugin = Plugin()

    missing_endpoint = plugin.run("test_connection", {}, {"settings": {}})
    assert missing_endpoint["status"] == "error"

    configured = plugin.run(
        "test_connection",
        {},
        {"settings": {"otlp_endpoint": "http://127.0.0.1:4318"}},
    )
    assert configured["status"] == "partial"

    profile_disabled = plugin.run("capture_profile", {}, {"settings": {}})
    assert profile_disabled["status"] == "error"

    profile_enabled = plugin.run(
        "capture_profile",
        {},
        {"settings": {"enable_on_demand_profiles": True}},
    )
    assert profile_enabled["status"] == "partial"

    unknown = plugin.run("does_not_exist", {}, {"settings": {}})
    assert unknown["status"] == "error"


def test_signal_url_normalises_slashes() -> None:
    assert signal_url("http://127.0.0.1:4318/", DEFAULT_METRICS_PATH) == (
        "http://127.0.0.1:4318/v1/metrics"
    )
    assert signal_url("http://127.0.0.1:4318", "v1/metrics") == ("http://127.0.0.1:4318/v1/metrics")
