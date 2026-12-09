"""Keep the example dashboard's queries on metric names the plugin actually exports."""

from __future__ import annotations

import json
import re
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
# OpenTelemetry Prometheus compatibility suffixes for the units the registry uses.
_SUFFIX = {"By": "_bytes", "s": "_seconds", "d": "_days", "bit/s": "_bit_per_second"}


def _prometheus_names() -> set[str]:
    text = (_ROOT / "registry" / "metrics.yaml").read_text(encoding="utf-8")
    names = set()
    for block in re.split(r"\n  - name: ", text)[1:]:
        name = block.split("\n", 1)[0].strip()
        instrument = re.search(r"\n    instrument: (\w+)", block)
        unit = re.search(r"\n    unit: '?([^'\n]+)'?", block)
        assert instrument and unit, name
        suffix = _SUFFIX.get(unit[1], "")
        if unit[1] == "1" and instrument[1] == "gauge":
            suffix = "_ratio"
        elif unit[1].endswith("/s") and unit[1].startswith("{"):
            suffix = "_per_second"
        total = "_total" if instrument[1] == "counter" else ""
        names.add(name.replace(".", "_") + suffix + total)
    return names


def _prometheus_queries() -> list[str]:
    dashboard = json.loads((_ROOT / "deploy" / "grafana" / "dispatcharr.json").read_text("utf-8"))
    return [
        query["spec"]["query"]["spec"]["expr"]
        for element in dashboard["spec"]["elements"].values()
        for query in element["spec"]["data"]["spec"]["queries"]
        if query["spec"]["query"]["group"] == "prometheus"
    ]


def test_dashboard_queries_use_exported_metric_names() -> None:
    exported = _prometheus_names()
    queries = _prometheus_queries()
    used = {name for expr in queries for name in re.findall(r"\b(dispatcharr_[a-z0-9_]+)\{", expr)}
    patterns = {p for expr in queries for p in re.findall(r'__name__=~"(dispatcharr_[^"]+)"', expr)}
    assert len(used) > 40
    assert used - exported == set()
    assert {p for p in patterns if not any(re.fullmatch(p, name) for name in exported)} == set()
