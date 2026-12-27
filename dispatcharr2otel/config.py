"""Parse Dispatcharr settings without exposing operator inputs in diagnostics."""

from __future__ import annotations

import math
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from ipaddress import ip_address
from types import MappingProxyType
from typing import Any, Final, Literal
from urllib.parse import unquote, urlsplit

from . import _semconv as sem
from ._metadata import MANIFEST, VERSION

ClientIdentityMode = Literal["device_and_app", "channel_aggregate", "full_client_id"]
Signal = Literal["metrics", "logs", "traces"]
SIGNALS: Final[tuple[Signal, ...]] = ("metrics", "logs", "traces")

_FORM_LABELS: Final[dict[str, str]] = {field["id"]: field["label"] for field in MANIFEST["fields"]}
_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_HEADER_VALUE = re.compile(r"[\t\x20-\x7e\x80-\xff]*")
_BAD_ESCAPE = re.compile(r"%(?![0-9a-fA-F]{2})")
_RESERVED_HEADERS = frozenset(
    {
        "accept-encoding",
        "connection",
        "content-encoding",
        "content-length",
        "content-type",
        "expect",
        "host",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)


@dataclass(frozen=True, repr=False)
class RuntimeConfig:
    """Current settings; comparisons include secrets, but repr does not."""

    otlp_endpoint: str = ""
    otlp_metrics_endpoint: str = ""
    otlp_logs_endpoint: str = ""
    otlp_traces_endpoint: str = ""
    otlp_headers: tuple[tuple[str, str], ...] = ()
    otlp_metrics_headers: tuple[tuple[str, str], ...] = ()
    otlp_logs_headers: tuple[tuple[str, str], ...] = ()
    otlp_traces_headers: tuple[tuple[str, str], ...] = ()
    otlp_compression: Literal["gzip", "none"] = "gzip"
    otlp_ca_bundle: str = ""
    otlp_client_certificate: str = ""
    otlp_client_key: str = ""
    export_timeout_seconds: float = 2.0
    service_name: str = "dispatcharr"
    service_namespace: str = ""
    service_instance_id: str = ""
    deployment_environment: str = "production"
    host_name: str = ""
    enable_metrics: bool = True
    metrics_interval_seconds: float = 15.0
    enable_logs: bool = True
    log_poll_interval_seconds: float = 5.0
    start_from_end: bool = True
    enable_traces: bool = True
    enable_inprocess_traces: bool = False
    include_m3u_stats: bool = True
    include_epg_stats: bool = True
    include_plugin_stats: bool = True
    include_client_stats: bool = True
    include_channel_info: bool = False
    include_user_stats: bool = False
    include_source_urls: bool = False
    include_integration_packet_slapper: bool = False
    include_integration_stream_usage: bool = False
    client_identity_mode: ClientIdentityMode = "device_and_app"
    include_client_ip: bool = True
    resolve_client_hostnames: bool = False
    client_device_map: Mapping[str, str] = field(default_factory=dict)
    validation_error: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "client_device_map", MappingProxyType(dict(self.client_device_map))
        )

    def endpoint_override(self, signal: Signal) -> str:
        """Return the full configured URL for a signal, or an empty string."""
        return getattr(self, f"otlp_{signal}_endpoint")

    def headers_override(self, signal: Signal) -> tuple[tuple[str, str], ...]:
        """Return the configured header pairs for a signal, or an empty tuple."""
        return getattr(self, f"otlp_{signal}_headers")

    def resource_attributes(
        self, *, dispatcharr_version: str, instance_id: str
    ) -> tuple[tuple[str, str], ...]:
        """Build resource attributes, taking the fallback instance ID from durable state."""
        return tuple(
            (key, value)
            for key, value in (
                (sem.ATTR_SERVICE_NAME, self.service_name),
                (sem.ATTR_SERVICE_VERSION, dispatcharr_version),
                (sem.ATTR_SERVICE_NAMESPACE, self.service_namespace),
                (sem.ATTR_SERVICE_INSTANCE_ID, self.service_instance_id or instance_id),
                (sem.ATTR_DEPLOYMENT_ENVIRONMENT_NAME, self.deployment_environment),
                (sem.ATTR_HOST_NAME, self.host_name),
                (sem.ATTR_TELEMETRY_SDK_NAME, "dispatcharr2otel"),
                (sem.ATTR_TELEMETRY_SDK_VERSION, VERSION),
                (sem.ATTR_TELEMETRY_SDK_LANGUAGE, "python"),
            )
            if value
        )


def _text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _endpoint_error(endpoint: str, *, setting: str = "otlp_endpoint") -> str | None:
    label = _FORM_LABELS[setting]
    if not endpoint:
        return f"Configure {label} before exporting."
    base = setting == "otlp_endpoint"
    kind = "base URL" if base else "URL"
    invalid = f"{label} must be an HTTP or HTTPS {kind} without credentials, query or fragment."
    if any(not 33 <= ord(char) <= 126 or char in "\\?#" for char in endpoint):
        return invalid
    if _BAD_ESCAPE.search(endpoint):
        return invalid
    try:
        url = urlsplit(endpoint)
        if (
            url.scheme not in {"http", "https"}
            or url.username is not None
            or not url.hostname
            or url.port == 0
        ):
            return invalid
        if url.netloc.startswith("["):
            # urlsplit validates the literal, but can accept junk after its closing bracket.
            if re.fullmatch(r"\[[^\]]+\](?::[0-9]+)?", url.netloc) is None:
                return invalid
        elif re.fullmatch(r"[a-zA-Z0-9_.-]+(?::[0-9]+)?", url.netloc) is None:
            return invalid
    except ValueError:
        return invalid
    if base:
        for signal in SIGNALS:
            suffix = f"/v1/{signal}"
            if url.path.rstrip("/").endswith(suffix):
                return f"Remove the {suffix} suffix from {label} and enter the base URL only."
    return None


def _headers(raw: object) -> tuple[tuple[str, str], ...]:
    if raw is None or raw == "":
        return ()
    if not isinstance(raw, str) or "\r" in raw or "\n" in raw:
        raise ValueError
    headers: dict[str, str] = {}
    for pair in raw.split(","):
        if _BAD_ESCAPE.search(pair):
            raise ValueError
        key, value = (unquote(part.strip(" \t"), encoding="latin-1") for part in pair.split("=", 1))
        key = key.lower()
        if (
            not _HEADER_NAME.fullmatch(key)
            or not _HEADER_VALUE.fullmatch(value)
            or key in _RESERVED_HEADERS
            or key in headers
        ):
            raise ValueError
        headers[key] = value
    return tuple(sorted(headers.items()))


def _client_tls_error(certificate: str, key: str) -> str | None:
    if bool(certificate) != bool(key):
        certificate_label = _FORM_LABELS["otlp_client_certificate"]
        key_label = _FORM_LABELS["otlp_client_key"]
        return f"Configure {certificate_label} and {key_label} together."
    return None


def _origin(endpoint: str) -> tuple[str, str | None, int]:
    url = urlsplit(endpoint)
    return url.scheme, url.hostname, url.port or (443 if url.scheme == "https" else 80)


def _is_loopback_host(host: str) -> bool:
    if host.lower() == "localhost":
        return True
    try:
        address = ip_address(host)
    except ValueError:
        return False
    mapped = getattr(address, "ipv4_mapped", None)
    return address.is_loopback or (mapped is not None and mapped.is_loopback)


def _is_non_loopback_http(endpoint: str) -> bool:
    if not endpoint:
        return False
    try:
        url = urlsplit(endpoint)
        host = url.hostname
    except ValueError:
        return False
    if url.scheme != "http" or not host:
        return False
    return not _is_loopback_host(host)


def _effective_headers(
    base_endpoint: str,
    base_headers: tuple[tuple[str, str], ...],
    override_endpoint: str,
    signal_headers: tuple[tuple[str, str], ...],
) -> tuple[tuple[tuple[str, str], ...], str | None]:
    """Resolve effective headers for a signal and which setting supplied them."""
    if signal_headers:
        return signal_headers, "signal"
    if base_headers and (
        not override_endpoint
        or (base_endpoint and _origin(base_endpoint) == _origin(override_endpoint))
    ):
        return base_headers, "base"
    return (), None


def _https_headers_error(endpoint_setting: str, header_setting: str) -> str:
    endpoint_label = _FORM_LABELS[endpoint_setting]
    header_label = _FORM_LABELS[header_setting]
    return (
        f"{endpoint_label} must use HTTPS for non-loopback receivers "
        f"when {header_label} are configured."
    )


def _base_transport_error(
    base_endpoint: str, base_headers: tuple[tuple[str, str], ...]
) -> str | None:
    if base_endpoint and base_headers and _is_non_loopback_http(base_endpoint):
        return _https_headers_error("otlp_endpoint", "otlp_headers")
    return None


def _signal_transport_error(
    signal: Signal,
    base_endpoint: str,
    base_headers: tuple[tuple[str, str], ...],
    override_endpoint: str,
    signal_headers: tuple[tuple[str, str], ...],
) -> str | None:
    endpoint = override_endpoint or base_endpoint
    if not _is_non_loopback_http(endpoint):
        return None
    effective, source = _effective_headers(
        base_endpoint, base_headers, override_endpoint, signal_headers
    )
    if not effective:
        return None
    endpoint_setting = f"otlp_{signal}_endpoint" if override_endpoint else "otlp_endpoint"
    header_setting = f"otlp_{signal}_headers" if source == "signal" else "otlp_headers"
    return _https_headers_error(endpoint_setting, header_setting)


def _tls_file(path: str, data_dir: Any) -> str:
    if "\x00" in path:
        raise ValueError
    if not path or os.path.isabs(path):
        return path
    if not data_dir:
        raise ValueError
    base = os.path.abspath(data_dir)
    full_path = os.path.abspath(os.path.join(base, path))
    if os.path.commonpath((base, full_path)) != base:
        raise ValueError
    return full_path


def _number(value: object, default: float, low: float, high: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return default
    try:
        number = float(value)
    except (ValueError, OverflowError):
        return default
    return default if math.isnan(number) else max(low, min(high, number))


def _device_map(value: object) -> dict[str, str]:
    result: dict[str, str] = {}
    if isinstance(value, list):
        for row in value:
            if not isinstance(row, dict):
                continue
            ip, device = _text(row.get("ip")), _text(row.get("device_name"))
            if ip and device:
                try:
                    result[str(ip_address(ip))] = device
                except ValueError:
                    continue  # An incomplete or invalid row does not disable export.
    return result


def parse_settings(context: Mapping[str, Any]) -> RuntimeConfig:
    """Read current settings, falling back to the discovery snapshot if unavailable."""
    getter = context.get("get_settings")
    raw = None
    if callable(getter):
        try:
            raw = getter()
        except Exception:  # noqa: BLE001 - Dispatcharr getter errors can carry settings or DB data.
            # The database-backed getter can fail once the plugin is deleted.
            return RuntimeConfig(validation_error="Could not read current plugin settings.")
    if not isinstance(raw, Mapping):
        raw = context.get("settings")
    settings: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}

    def flag(name: str, *, default: bool = True) -> bool:
        value = settings.get(name)
        return value if isinstance(value, bool) else default

    endpoints: dict[str, str] = {}
    headers: dict[str, tuple[tuple[str, str], ...]] = {}
    error = None
    for prefix in ("otlp", *(f"otlp_{signal}" for signal in SIGNALS)):
        endpoint_setting = f"{prefix}_endpoint"
        raw_endpoint = settings.get(endpoint_setting)
        endpoint = endpoints[prefix] = _text(raw_endpoint)
        if isinstance(raw_endpoint, str) and any(ord(char) < 32 for char in raw_endpoint):
            error = error or f"{_FORM_LABELS[endpoint_setting]} contains an invalid character."
        elif endpoint:
            error = error or _endpoint_error(endpoint, setting=endpoint_setting)
        header_setting = f"{prefix}_headers"
        try:
            headers[prefix] = _headers(settings.get(header_setting))
        except ValueError:
            label = _FORM_LABELS[header_setting]
            error = error or f"{label} must contain valid, unique key=value headers."
            headers[prefix] = ()
    if not any(endpoints.values()):
        error = error or _endpoint_error("")
    elif not endpoints["otlp"] and any(
        flag(f"enable_{signal}") and not endpoints[f"otlp_{signal}"] for signal in SIGNALS
    ):
        base_label = _FORM_LABELS["otlp_endpoint"]
        error = error or f"Configure {base_label} or a full URL for every enabled OTLP signal."
    if error is None:
        error = _base_transport_error(endpoints["otlp"], headers["otlp"])
        for signal in SIGNALS:
            error = error or _signal_transport_error(
                signal,
                endpoints["otlp"],
                headers["otlp"],
                endpoints[f"otlp_{signal}"],
                headers[f"otlp_{signal}"],
            )

    certificate = _text(settings.get("otlp_client_certificate"))
    key = _text(settings.get("otlp_client_key"))
    error = error or _client_tls_error(certificate, key)
    tls_files: dict[str, str] = {}
    for setting, path in (
        ("otlp_ca_bundle", _text(settings.get("otlp_ca_bundle"))),
        ("otlp_client_certificate", certificate),
        ("otlp_client_key", key),
    ):
        try:
            tls_files[setting] = _tls_file(path, context.get("data_dir"))
        except (TypeError, ValueError, OSError):
            label = _FORM_LABELS[setting]
            error = (
                error or f"{label} must be an absolute path or a file in the plugin data folder."
            )
            tls_files[setting] = ""

    environment = _text(settings.get("deployment_environment"))
    mode = settings.get("client_identity_mode")
    return RuntimeConfig(
        otlp_endpoint=endpoints["otlp"],
        otlp_metrics_endpoint=endpoints["otlp_metrics"],
        otlp_logs_endpoint=endpoints["otlp_logs"],
        otlp_traces_endpoint=endpoints["otlp_traces"],
        otlp_headers=headers["otlp"],
        otlp_metrics_headers=headers["otlp_metrics"],
        otlp_logs_headers=headers["otlp_logs"],
        otlp_traces_headers=headers["otlp_traces"],
        otlp_compression="none" if settings.get("otlp_compression") == "none" else "gzip",
        otlp_ca_bundle=tls_files["otlp_ca_bundle"],
        otlp_client_certificate=tls_files["otlp_client_certificate"],
        otlp_client_key=tls_files["otlp_client_key"],
        export_timeout_seconds=_number(settings.get("export_timeout_seconds"), 2.0, 1.0, 2.5),
        service_name=_text(settings.get("service_name")) or "dispatcharr",
        service_namespace=_text(settings.get("service_namespace")),
        service_instance_id=_text(settings.get("service_instance_id")),
        deployment_environment=environment
        if environment in {"production", "staging", "development", "test"}
        else "production",
        host_name=_text(settings.get("host_name")),
        enable_metrics=flag("enable_metrics"),
        metrics_interval_seconds=_number(settings.get("metrics_interval_seconds"), 15.0, 5, 300),
        enable_logs=flag("enable_logs"),
        log_poll_interval_seconds=_number(settings.get("log_poll_interval_seconds"), 5.0, 2, 60),
        start_from_end=flag("start_from_end"),
        enable_traces=flag("enable_traces"),
        enable_inprocess_traces=flag("enable_inprocess_traces", default=False),
        include_m3u_stats=flag("include_m3u_stats"),
        include_epg_stats=flag("include_epg_stats"),
        include_plugin_stats=flag("include_plugin_stats"),
        include_client_stats=flag("include_client_stats"),
        include_channel_info=flag("include_channel_info", default=False),
        include_user_stats=flag("include_user_stats", default=False),
        include_source_urls=flag("include_source_urls", default=False),
        include_integration_packet_slapper=flag(
            "include_integration_packet_slapper", default=False
        ),
        include_integration_stream_usage=flag("include_integration_stream_usage", default=False),
        client_identity_mode=mode
        if mode in ("channel_aggregate", "full_client_id")
        else "device_and_app",
        include_client_ip=flag("include_client_ip"),
        resolve_client_hostnames=flag("resolve_client_hostnames", default=False),
        client_device_map=_device_map(settings.get("client_device_map")),
        validation_error=error,
    )
