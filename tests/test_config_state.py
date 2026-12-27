"""Settings, secret-safe diagnostics and durable state on a scratch filesystem."""

from __future__ import annotations

import builtins
import json
import os
import re
from dataclasses import fields, replace
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

from dispatcharr2otel import Plugin, __version__, _dispatcharr
from dispatcharr2otel.config import RuntimeConfig, parse_settings
from dispatcharr2otel.otlp import test_connection as probe_connection
from dispatcharr2otel.state import StateStore

_ENDPOINT = "https://collector.example/otlp"


def test_manifest_settings_and_runtime_defaults_agree() -> None:
    plugin = Plugin()
    manifest = {item["id"]: item for item in plugin.fields if item["type"] != "section"}
    config = parse_settings({})
    assert manifest.keys() == {field.name for field in fields(config)} - {"validation_error"}
    for name, item in manifest.items():
        default = getattr(config, name)
        if name == "client_device_map":
            assert item["default"] == [] and default == {}
            assert [(col["id"], col["type"]) for col in item["columns"]] == [
                ("ip", "string"),
                ("device_name", "string"),
            ]
        elif name.startswith("otlp_") and name.endswith("_headers"):
            assert item["input_type"] == "password" and item["default"] == "" and not default
        else:
            assert item["default"] == default
    assert manifest["otlp_ca_bundle"]["accept"] == ".pem,.crt"
    assert manifest["client_identity_mode"]["default"] == "device_and_app"
    assert {option["value"] for option in manifest["client_identity_mode"]["options"]} == {
        "device_and_app",
        "channel_aggregate",
        "full_client_id",
    }
    assert [action["id"] for action in plugin.actions] == ["test_connection", "exporter_status"]


def test_parse_getter_settings_and_resource_identity(tmp_path: Path) -> None:
    context = {
        "settings": {"otlp_endpoint": "stale-value"},
        "get_settings": lambda: {
            "otlp_endpoint": _ENDPOINT + "/",
            "otlp_headers": "Authorization=Basic c3ludGhldGljIQ==,X-Options=a%2Cb+c",
            "otlp_ca_bundle": "certificates/synthetic.pem",
            "otlp_compression": "none",
            "client_identity_mode": "channel_aggregate",
            "client_device_map": [
                {"ip": "2001:0db8::1", "device_name": "Example device"},
                {"ip": "192.0.2.1", "device_name": "Old name"},
                {"ip": "192.0.2.1", "device_name": "New name"},
                {"ip": "not-an-ip", "device_name": "Invalid row"},
            ],
            "service_name": "  ",
            "service_namespace": "example",
            "enable_metrics": False,
            "deployment_environment": "test",
        },
        "data_dir": tmp_path,
    }
    config = parse_settings(context)
    assert config.validation_error is None
    assert config.otlp_endpoint == _ENDPOINT + "/"
    assert config.otlp_headers == (
        ("authorization", "Basic c3ludGhldGljIQ=="),
        ("x-options", "a,b+c"),
    )
    assert config.otlp_ca_bundle == str(tmp_path / "certificates" / "synthetic.pem")
    assert config.otlp_compression == "none"
    assert config.client_identity_mode == "channel_aggregate"
    assert config.client_device_map == {"2001:db8::1": "Example device", "192.0.2.1": "New name"}
    assert not config.enable_metrics

    assert dict(
        config.resource_attributes(dispatcharr_version="0.34.1", instance_id="fallback")
    ) == {
        "service.name": "dispatcharr",
        "service.version": "0.34.1",
        "service.namespace": "example",
        "service.instance.id": "fallback",
        "deployment.environment.name": "test",
        "telemetry.sdk.name": "dispatcharr2otel",
        "telemetry.sdk.version": __version__,
        "telemetry.sdk.language": "python",
    }
    override = replace(config, service_instance_id="Override", host_name="synthetic-host")
    attrs = dict(override.resource_attributes(dispatcharr_version="0.34.1", instance_id="fallback"))
    assert (attrs["service.instance.id"], attrs["host.name"]) == ("Override", "synthetic-host")
    assert "c3ludGhldGljIQ==" not in repr(config)
    assert _ENDPOINT not in repr(config)
    assert "synthetic.pem" not in repr(config)


@pytest.mark.parametrize(
    ("value", "timeout", "metrics", "logs"),
    [
        ("0.25", 1.0, 5.0, 2.0),
        (15_000, 2.5, 300.0, 60.0),
        (float("nan"), 2.0, 15.0, 5.0),
        (True, 2.0, 15.0, 5.0),
    ],
)
def test_intervals_are_clamped_using_snapshot(
    value: object, timeout: float, metrics: float, logs: float
) -> None:
    config = parse_settings(
        {
            "get_settings": lambda: None,
            "settings": {
                "otlp_endpoint": _ENDPOINT,
                "export_timeout_seconds": value,
                "metrics_interval_seconds": value,
                "log_poll_interval_seconds": value,
            },
        }
    )
    assert config.validation_error is None
    assert (
        config.export_timeout_seconds,
        config.metrics_interval_seconds,
        config.log_poll_interval_seconds,
    ) == (timeout, metrics, logs)


@pytest.mark.parametrize(
    "endpoint",
    [
        "ftp://collector.example/endpoint-canary",
        "https:///endpoint-canary",
        "https://collector.example:98765/endpoint-canary",
        "https://[v1.invalid]junk/endpoint-canary",
        "https://endpoint-canary@collector.example",
        "https://collector.example/?token=endpoint-canary",
        "https://collector.example/#endpoint-canary",
        "https://collector.example/\nendpoint-canary",
    ],
)
def test_invalid_endpoints_are_not_raised_or_echoed(endpoint: str) -> None:
    config = parse_settings({"settings": {"otlp_endpoint": endpoint}})
    assert config.validation_error and "OTLP/HTTP base endpoint" in config.validation_error
    assert probe_connection(config) == {"status": "error", "message": config.validation_error}
    assert "endpoint-canary" not in config.validation_error


@pytest.mark.parametrize(
    "headers",
    [
        "Authorization=header-canary\r\nInjected: value",
        "Authorization=header-canary%0d%0ainjected",
        "X%0AExtra=header-canary",
        "X-Extra=header-canary%00",
        "Bad Space=header-canary",
        "Authorization=header-canary,AUTHORIZATION=again",
        "Content-Length=header-canary",
        "header-canary",
    ],
)
def test_unsafe_headers_are_rejected_without_leaking(headers: str) -> None:
    config = parse_settings({"settings": {"otlp_endpoint": _ENDPOINT, "otlp_headers": headers}})
    assert config.validation_error and "OTLP headers" in config.validation_error
    assert not config.otlp_headers
    assert "header-canary" not in str(probe_connection(config))


@pytest.mark.parametrize(
    ("settings", "label", "canary"),
    [
        (
            {"otlp_logs_endpoint": "http://endpoint-canary@collector.example"},
            "OTLP/HTTP logs endpoint",
            "endpoint-canary",
        ),
        (
            {"otlp_metrics_headers": "X-Test=header-canary%0d%0a"},
            "OTLP metrics headers",
            "header-canary",
        ),
    ],
)
def test_invalid_signal_settings_are_not_echoed(
    settings: dict[str, str], label: str, canary: str
) -> None:
    result = Plugin().run(
        "test_connection", {}, {"settings": {"otlp_endpoint": _ENDPOINT, **settings}}
    )
    assert result["status"] == "error"
    assert label in result["message"]
    assert all(setting not in result["message"] for setting in settings)
    assert canary not in result["message"]


def test_missing_data_dir_rejects_relative_ca_and_getter_error_is_safe() -> None:
    ca = parse_settings(
        {"settings": {"otlp_endpoint": _ENDPOINT, "otlp_ca_bundle": "ca-canary.pem"}}
    )
    assert not ca.otlp_ca_bundle
    assert ca.validation_error and "Custom TLS CA bundle" in ca.validation_error
    assert "plugin data folder" in ca.validation_error
    assert "ca-canary.pem" not in str(probe_connection(ca))

    def broken_getter() -> RuntimeConfig:
        raise ValueError("settings-error-canary")

    context = {"get_settings": broken_getter, "settings": {"otlp_endpoint": _ENDPOINT}}
    config = parse_settings(context)
    assert config.validation_error
    public = (probe_connection(config), Plugin().run("test_connection", {}, context))
    assert all(result["status"] == "error" for result in public)
    assert "settings-error-canary" not in str(public)


@pytest.mark.parametrize("setting", ["otlp_client_certificate", "otlp_client_key"])
def test_client_tls_requires_both_files(setting: str, tmp_path: Path) -> None:
    context = {
        "data_dir": tmp_path,
        "settings": {"otlp_endpoint": _ENDPOINT, setting: "client-file-canary.pem"},
    }
    config = parse_settings(context)
    assert config.validation_error
    assert "TLS client certificate" in config.validation_error
    assert "TLS client key" in config.validation_error
    result = Plugin().run("test_connection", {}, context)
    assert result == {"status": "error", "message": config.validation_error}
    assert "client-file-canary" not in result["message"]


@pytest.mark.parametrize(
    ("settings", "expected_label", "forbidden_terms"),
    [
        ({}, "OTLP/HTTP base endpoint", ("otlp_endpoint",)),
        (
            {"otlp_endpoint": f"{_ENDPOINT}/v1/metrics"},
            "OTLP/HTTP base endpoint",
            ("otlp_endpoint",),
        ),
        (
            {"otlp_traces_endpoint": "https://collector.example/\n"},
            "OTLP/HTTP traces endpoint",
            ("otlp_traces_endpoint",),
        ),
        (
            {"enable_metrics": True, "otlp_logs_endpoint": f"{_ENDPOINT}/v1/logs"},
            "OTLP/HTTP base endpoint",
            ("otlp_endpoint",),
        ),
        (
            {"otlp_endpoint": _ENDPOINT, "otlp_ca_bundle": "../outside-canary.pem"},
            "Custom TLS CA bundle",
            ("otlp_ca_bundle", "data_dir", "outside-canary"),
        ),
        (
            {
                "otlp_endpoint": _ENDPOINT,
                "otlp_client_certificate": "../cert-canary.pem",
                "otlp_client_key": "key.pem",
            },
            "TLS client certificate",
            ("otlp_client_certificate", "data_dir", "cert-canary"),
        ),
        (
            {
                "otlp_endpoint": _ENDPOINT,
                "otlp_client_certificate": "cert.pem",
                "otlp_client_key": "../key-canary.pem",
            },
            "TLS client key",
            ("otlp_client_key", "data_dir", "key-canary"),
        ),
    ],
)
def test_validation_errors_use_form_labels_without_internal_keys(
    settings: dict[str, object],
    expected_label: str,
    forbidden_terms: tuple[str, ...],
    tmp_path: Path,
) -> None:
    config = parse_settings({"data_dir": tmp_path, "settings": settings})
    assert config.validation_error
    assert expected_label in config.validation_error
    for term in forbidden_terms:
        assert term not in config.validation_error


def test_plugin_actions_do_not_echo_operator_inputs() -> None:
    plugin = Plugin()
    context = {"settings": {"otlp_endpoint": "ftp://collector.example/endpoint-canary"}}
    configured = plugin.run("test_connection", {}, context)
    unknown = plugin.run("action-canary", {}, context)
    assert "endpoint-canary" not in str(configured)
    assert unknown["status"] == "error" and "action-canary" not in str(unknown)


@pytest.mark.parametrize(
    ("settings", "expected_labels", "forbidden_markers"),
    [
        (
            {
                "otlp_endpoint": "http://collector.example:4318",
                "otlp_headers": "Authorization=Bearer base-secret-canary",
            },
            ("OTLP/HTTP base endpoint", "OTLP headers"),
            ("otlp_endpoint", "otlp_headers", "base-secret-canary", "collector.example", "http://"),
        ),
        (
            {
                "otlp_endpoint": "http://192.0.2.10:4318",
                "otlp_headers": "X-API-Key=ip-secret-canary",
            },
            ("OTLP/HTTP base endpoint", "OTLP headers"),
            ("otlp_endpoint", "otlp_headers", "ip-secret-canary", "192.0.2.10", "http://"),
        ),
        (
            {
                "otlp_endpoint": "http://198.51.100.10:4318",
                "otlp_headers": "X-API-Key=remote-ip-canary",
            },
            ("OTLP/HTTP base endpoint", "OTLP headers"),
            ("otlp_endpoint", "otlp_headers", "remote-ip-canary", "198.51.100.10", "http://"),
        ),
        (
            {
                "otlp_endpoint": "http://[2001:db8::1]:4318",
                "otlp_headers": "Authorization=Bearer v6-secret-canary",
            },
            ("OTLP/HTTP base endpoint", "OTLP headers"),
            ("otlp_endpoint", "otlp_headers", "v6-secret-canary", "2001:db8::1", "http://"),
        ),
        (
            {
                "otlp_endpoint": "http://[::ffff:192.0.2.10]:4318",
                "otlp_headers": "Authorization=Bearer mapped-secret-canary",
            },
            ("OTLP/HTTP base endpoint", "OTLP headers"),
            ("otlp_endpoint", "otlp_headers", "mapped-secret-canary", "192.0.2.10", "http://"),
        ),
        (
            {
                "otlp_endpoint": _ENDPOINT,
                "otlp_metrics_endpoint": "http://metrics.example:4318/v1/metrics",
                "otlp_metrics_headers": "Authorization=Bearer metrics-secret-canary",
                "enable_metrics": False,
            },
            ("OTLP/HTTP metrics endpoint", "OTLP metrics headers"),
            (
                "otlp_metrics_endpoint",
                "otlp_metrics_headers",
                "metrics-secret-canary",
                "metrics.example",
                "http://",
            ),
        ),
        (
            {
                "otlp_endpoint": "",
                "otlp_logs_endpoint": "http://logs.example:4318/v1/logs",
                "otlp_logs_headers": "Authorization=Bearer logs-secret-canary",
                "enable_metrics": False,
                "enable_traces": False,
            },
            ("OTLP/HTTP logs endpoint", "OTLP logs headers"),
            (
                "otlp_logs_endpoint",
                "otlp_logs_headers",
                "logs-secret-canary",
                "logs.example",
                "http://",
            ),
        ),
        (
            {
                "otlp_endpoint": _ENDPOINT,
                "otlp_traces_endpoint": "http://traces.example:4318/v1/traces",
                "otlp_traces_headers": "Authorization=Bearer traces-secret-canary",
            },
            ("OTLP/HTTP traces endpoint", "OTLP traces headers"),
            (
                "otlp_traces_endpoint",
                "otlp_traces_headers",
                "traces-secret-canary",
                "traces.example",
                "http://",
            ),
        ),
        (
            {
                "otlp_endpoint": "http://collector.example:4318",
                "otlp_headers": "Authorization=Bearer inherited-secret-canary",
                "otlp_logs_endpoint": "http://collector.example:4318/custom/logs",
            },
            ("OTLP/HTTP", "OTLP headers"),
            (
                "otlp_endpoint",
                "otlp_logs_endpoint",
                "otlp_headers",
                "inherited-secret-canary",
                "collector.example",
                "http://",
            ),
        ),
    ],
)
def test_non_loopback_http_with_headers_is_rejected_without_leaking(
    settings: dict[str, object],
    expected_labels: tuple[str, ...],
    forbidden_markers: tuple[str, ...],
) -> None:
    config = parse_settings({"settings": settings})
    assert config.validation_error
    assert "HTTPS" in config.validation_error
    for label in expected_labels:
        assert label in config.validation_error
    for marker in forbidden_markers:
        assert marker not in config.validation_error
    probe = probe_connection(config)
    assert probe == {"status": "error", "message": config.validation_error}


@pytest.mark.parametrize(
    "settings",
    [
        {
            "otlp_endpoint": "https://collector.example:4318",
            "otlp_headers": "Authorization=Bearer secret-canary",
            "otlp_traces_endpoint": "https://traces.example:4318/v1/traces",
            "otlp_traces_headers": "Authorization=Bearer trace-canary",
        },
        {
            "otlp_endpoint": "http://localhost:4318",
            "otlp_headers": "Authorization=Bearer loopback-canary",
        },
        {
            "otlp_endpoint": "http://LOCALHOST:4318",
            "otlp_headers": "Authorization=Bearer loopback-canary",
        },
        {
            "otlp_endpoint": "http://127.0.0.1:4318",
            "otlp_headers": "Authorization=Bearer loopback-canary",
        },
        {
            "otlp_endpoint": "http://127.0.1.1:4318",
            "otlp_headers": "Authorization=Bearer loopback-canary",
        },
        {
            "otlp_endpoint": "http://[::1]:4318",
            "otlp_headers": "Authorization=Bearer loopback-canary",
        },
        {
            "otlp_endpoint": "http://[::ffff:127.0.0.1]:4318",
            "otlp_headers": "Authorization=Bearer loopback-canary",
        },
        {
            "otlp_endpoint": "http://localhost:4318",
            "otlp_logs_endpoint": "http://127.0.0.1:4318/v1/logs",
            "otlp_logs_headers": "Authorization=Bearer loopback-logs-canary",
        },
        {
            "otlp_endpoint": "http://collector.example:4318",
            "otlp_logs_endpoint": "http://logs.example:4318/v1/logs",
        },
        {
            "otlp_endpoint": "https://collector.example:4318",
            "otlp_headers": "Authorization=Bearer base-canary",
            "otlp_logs_endpoint": "http://logs.example:4318/v1/logs",
        },
        {
            "otlp_endpoint": "",
            "otlp_headers": "Authorization=Bearer unused-base-canary",
            "otlp_metrics_endpoint": "http://metrics.example:4318/v1/metrics",
            "enable_logs": False,
            "enable_traces": False,
        },
    ],
)
def test_non_loopback_http_exceptions_and_loopback_with_headers_are_accepted(
    settings: dict[str, object],
) -> None:
    config = parse_settings({"settings": settings})
    assert config.validation_error is None


def test_state_replaces_atomically_and_keeps_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = {"data_dir": tmp_path}
    store = StateStore(context)
    initial = store.load()
    state_path = tmp_path / "state.json"
    assert UUID(initial.instance_id).version == 4
    assert StateStore(context).load() == initial
    updated = replace(initial, log_inode=90, log_offset=123, last_system_event_id=42)
    real_replace = os.replace
    observed_names: list[str] = []

    def inspect_replace(source: str, dest: str) -> None:
        temporary = Path(source)
        assert Path(dest) == state_path
        assert temporary.parent == tmp_path
        assert re.fullmatch(rf"state\.json\.{os.getpid()}\.[0-9a-f]{{32}}\.tmp", temporary.name)
        old = json.loads(state_path.read_text(encoding="utf-8"))
        new = json.loads(temporary.read_text(encoding="utf-8"))
        assert (old["log_offset"], new["log_offset"], new["instance_id"]) == (
            0,
            123,
            initial.instance_id,
        )
        observed_names.append(temporary.name)
        real_replace(source, dest)

    monkeypatch.setattr(os, "replace", inspect_replace)
    assert store.save(updated)
    assert len(observed_names) == 1
    assert StateStore(context).load() == updated
    assert list(tmp_path.iterdir()) == [state_path]


def test_state_written_by_the_previous_release_survives_an_upgrade(tmp_path: Path) -> None:
    # The snapshot as dispatcharr2otel wrote it before the shared exporter names.
    saved = (
        '{"instance_id":"00000000-0000-4000-8000-000000000003","log_inode":90,'
        '"log_offset":123,"last_system_event_id":42,"schema_version":1}'
    )
    (tmp_path / "state.json").write_text(saved, encoding="utf-8")
    state = StateStore({"data_dir": tmp_path}).load()
    assert (state.instance_id, state.log_inode, state.log_offset, state.last_system_event_id) == (
        "00000000-0000-4000-8000-000000000003",
        90,
        123,
        42,
    )


def test_failed_replace_keeps_previous_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = {"data_dir": tmp_path}
    store = StateStore(context)
    initial = store.load()

    def interrupted_replace(source: str, dest: str) -> None:
        assert Path(source).is_file() and Path(dest).is_file()
        raise OSError("synthetic-replace-canary")

    monkeypatch.setattr(os, "replace", interrupted_replace)
    assert not store.save(replace(initial, log_inode=10, log_offset=100))
    assert StateStore(context).load() == store.load() == initial
    assert sorted(path.name for path in tmp_path.iterdir()) == ["state.json"]


def test_corrupt_and_future_state_recover_without_overwriting_future_state(tmp_path: Path) -> None:
    state_path = tmp_path / "state.json"
    state_path.write_bytes(b"\xff{broken")
    context = {"data_dir": tmp_path}
    recovered = StateStore(context).load()
    assert recovered.log_inode is None and recovered.log_offset == 0
    assert recovered.last_system_event_id is None
    assert StateStore(context).load() == recovered

    future = b'{"schema_version":2,"new_field":123}'
    state_path.write_bytes(future)
    store = StateStore(context)
    assert not store.save(replace(store.load(), log_inode=123))
    assert state_path.read_bytes() == future


def test_missing_data_dir_stays_in_memory() -> None:
    store = StateStore({})
    initial = store.load()
    advanced = replace(initial, last_system_event_id=0)
    assert not store.save(advanced)
    assert store.load() == advanced


@pytest.mark.parametrize("live_available", [True, False])
def test_adapter_keeps_proxy_prefix_paired_with_its_field_constants(
    monkeypatch: pytest.MonkeyPatch, live_available: bool
) -> None:
    original_import = builtins.__import__
    live_path = "apps.proxy.live_proxy.constants"
    legacy_path = "apps.proxy.ts_proxy.constants"
    live = SimpleNamespace(ChannelMetadataField=SimpleNamespace(STREAM_ID="live-field"))
    legacy = SimpleNamespace(ChannelMetadataField=SimpleNamespace(STREAM_ID="legacy-field"))

    def runtime_import(name, *args, **kwargs):
        if name == live_path:
            if live_available:
                return live
            raise ModuleNotFoundError(name=live_path)
        if name == legacy_path:
            return legacy
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", runtime_import)
    metadata = _dispatcharr.load_channel_metadata()
    assert (metadata.prefix, metadata.fields.STREAM_ID) == (
        ("live", "live-field") if live_available else ("ts_proxy", "legacy-field")
    )
