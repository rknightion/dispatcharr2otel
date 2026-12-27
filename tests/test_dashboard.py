"""Keep the example dashboard's queries on metric names the plugin actually exports."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_DASHBOARD = _ROOT / "deploy" / "grafana" / "dispatcharr.json"
_REFERENCE = _ROOT / "docs" / "reference" / "telemetry.md"
# OpenTelemetry Prometheus compatibility suffixes for the units the registry uses.
_SUFFIX = {"By": "_bytes", "s": "_seconds", "d": "_days", "bit/s": "_bit_per_second"}


def _prometheus_names() -> set[str]:
    # The generated reference holds the resolved registry, imported names included.
    rows = re.findall(
        r"^\| `([a-z0-9_.]+)` \| (Gauge|Histogram|Monotonic Sum)[^|]*\| `\w+` \| `([^`]+)` \|",
        _REFERENCE.read_text(encoding="utf-8"),
        re.MULTILINE,
    )
    assert len(rows) > 50
    names = set()
    for name, instrument, unit in rows:
        suffix = _SUFFIX.get(unit, "")
        if unit == "1" and instrument == "Gauge":
            suffix = "_ratio"
        elif unit.endswith("/s") and unit.startswith("{"):
            suffix = "_per_second"
        base = name.replace(".", "_") + suffix
        if instrument == "Histogram":
            names.update(base + part for part in ("_bucket", "_count", "_sum"))
        else:
            names.add(base + ("_total" if instrument == "Monotonic Sum" else ""))
    return names


def _prometheus_queries() -> list[str]:
    dashboard = json.loads(_DASHBOARD.read_text("utf-8"))
    return [
        query["spec"]["query"]["spec"]["expr"]
        for element in dashboard["spec"]["elements"].values()
        for query in element["spec"]["data"]["spec"]["queries"]
        if query["spec"]["query"]["group"] == "prometheus"
    ]


def test_dashboard_queries_use_exported_metric_names() -> None:
    exported = _prometheus_names()
    queries = _prometheus_queries()
    prefix = r"(?:dispatcharr|io_m7kni|otel_sdk)_"
    used = {name for expr in queries for name in re.findall(rf"\b({prefix}[a-z0-9_]+)\{{", expr)}
    patterns = {p for expr in queries for p in re.findall(r'__name__=~"([^"]+)"', expr)}
    assert len(used) > 40
    assert used - exported == set()
    assert {p for p in patterns if not any(re.fullmatch(p, name) for name in exported)} == set()


def test_profile_expiry_distinguishes_unknown_from_expired() -> None:
    dashboard = json.loads(_DASHBOARD.read_text("utf-8"))
    expiry = next(
        element["spec"]
        for element in dashboard["spec"]["elements"].values()
        if element["spec"]["title"] == "Profile expiry"
    )
    field = expiry["vizConfig"]["spec"]["fieldConfig"]["defaults"]
    value_mappings = {
        value: result
        for mapping in field["mappings"]
        if mapping["type"] == "value"
        for value, result in mapping["options"].items()
    }
    assert value_mappings.get("-1", {}).get("text") == "Unknown"
    assert "0" not in value_mappings  # An expired profile still shows zero days.


@pytest.mark.parametrize(
    ("panel_id", "title_terms", "description_terms"),
    [
        (76, ("operations",), ("same operation", "retry")),
        (77, ("failed", "operations"), ("final outcome", "successful retry")),
        (78, ("failed to export",), ("unacknowledged", "retried")),
        (79, ("items", "bridge"), ("saturated redis drains", "not dropped spans")),
    ],
)
def test_dashboard_distinguishes_export_failures_and_bridge_saturation(
    panel_id: int, title_terms: tuple[str, ...], description_terms: tuple[str, ...]
) -> None:
    dashboard = json.loads(_DASHBOARD.read_text("utf-8"))
    panel = dashboard["spec"]["elements"][f"panel-{panel_id}"]["spec"]
    title = panel["title"].lower()
    assert "lost" not in title
    for term in title_terms:
        assert term in title
    for term in description_terms:
        assert term in panel["description"].lower()


def test_optional_integration_rows_are_collapsed_by_default() -> None:
    dashboard = json.loads(_DASHBOARD.read_text("utf-8"))
    users_tab = next(
        tab["spec"]
        for tab in dashboard["spec"]["layout"]["spec"]["tabs"]
        if tab["spec"]["title"] == "Users and integrations"
    )
    rows_by_title = {
        row["spec"]["title"]: row["spec"] for row in users_tab["layout"]["spec"]["rows"]
    }
    assert rows_by_title["Stream usage plugin"]["collapse"] is True
    assert rows_by_title["Packet Slapper speed tests"]["collapse"] is True


def test_opt_in_and_idle_empty_panels_explain_prerequisites() -> None:
    dashboard = json.loads(_DASHBOARD.read_text("utf-8"))
    elements = {
        element["spec"]["title"]: element["spec"]
        for element in dashboard["spec"]["elements"].values()
    }
    traces_tab = next(
        tab["spec"]
        for tab in dashboard["spec"]["layout"]["spec"]["tabs"]
        if tab["spec"]["title"] == "Traces"
    )
    trace_titles = {
        dashboard["spec"]["elements"][item["spec"]["element"]["name"]]["spec"]["title"]
        for row in traces_tab["layout"]["spec"]["rows"]
        for item in row["spec"]["layout"]["spec"]["items"]
    }
    for title in trace_titles:
        desc = elements[title]["description"]
        assert "Export OTLP traces" in desc, title
    assert (
        "Trace Django requests and Celery tasks"
        in elements["Slow web requests (> 500 ms)"]["description"]
    )
    assert "Trace Django requests and Celery tasks" in elements["Celery tasks"]["description"]

    for title in (
        "Active streams by type",
        "Clients per stream",
        "Stream uptime",
        "Stream bitrate (current and average)",
        "Stream codecs and resolution",
    ):
        assert "nothing is playing" in elements[title]["description"].lower(), title

    for title in (
        "Client transfer rate",
        "Bytes sent per client",
        "Client connection duration",
        "Clients by app and device",
    ):
        desc = elements[title]["description"]
        assert "Client statistics" in desc and "no clients" in desc.lower(), title

    for title in ("Installed plugins", "Plugin repositories"):
        assert "Plugin statistics" in elements[title]["description"], title

    for title in ("EPG sources", "EPG sources by status"):
        assert "EPG statistics" in elements[title]["description"], title

    for title in (
        "Profile utilisation",
        "M3U accounts",
        "M3U accounts by status",
        "Streams per account",
    ):
        assert "M3U statistics" in elements[title]["description"], title

    for title in (
        "Log volume by source and level",
        "Warnings and errors",
        "Playback events",
        "Dispatcharr warnings and errors",
        "All Dispatcharr logs",
    ):
        assert "Export OTLP logs" in elements[title]["description"], title


def test_narrow_timeseries_and_bargauge_layouts() -> None:
    dashboard = json.loads(_DASHBOARD.read_text("utf-8"))
    elements = dashboard["spec"]["elements"]
    for tab in dashboard["spec"]["layout"]["spec"]["tabs"]:
        for row in tab["spec"]["layout"]["spec"]["rows"]:
            for item in row["spec"]["layout"]["spec"]["items"]:
                spec = item["spec"]
                panel = elements[spec["element"]["name"]]["spec"]
                viz = panel["vizConfig"]
                if viz["group"] == "timeseries" and spec["width"] <= 12:
                    assert viz["spec"]["options"]["legend"]["placement"] == "bottom", panel["title"]
                if viz["group"] == "bargauge":
                    assert viz["spec"]["fieldConfig"]["defaults"].get("displayName"), panel["title"]
                    assert viz["spec"]["options"].get("sizing") == "manual", panel["title"]


def test_client_transfer_rate_includes_current_and_average_rates() -> None:
    dashboard = json.loads(_DASHBOARD.read_text("utf-8"))
    panel = next(
        element["spec"]
        for element in dashboard["spec"]["elements"].values()
        if element["spec"]["title"] == "Client transfer rate"
    )
    queries = panel["data"]["spec"]["queries"]
    by_kind: dict[str, tuple[str, str]] = {}
    for query in queries:
        spec = query["spec"]["query"]["spec"]
        expr = spec["expr"]
        assert "dispatcharr_client_transfer_rate_bit_per_second" in expr
        match = re.search(r'dispatcharr_rate_kind="([^"]+)"', expr)
        assert match is not None, expr
        by_kind[match.group(1)] = (query["spec"]["refId"], spec["legendFormat"])

    assert set(by_kind) == {"current", "avg"}
    current_ref, current_legend = by_kind["current"]
    avg_ref, avg_legend = by_kind["avg"]
    assert current_ref != avg_ref
    assert current_legend != avg_legend
    assert "current" in current_legend.lower()
    assert "avg" in avg_legend.lower()
