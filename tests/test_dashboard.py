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
