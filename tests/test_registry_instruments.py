"""Compare the registry with the metrics a whole collection puts on the wire, both ways."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dispatcharr2otel.otlp import MetricSeries
from tools import live_check

_REFERENCE = Path(__file__).resolve().parents[1] / "docs" / "reference" / "telemetry.md"
_KINDS = {"Gauge": "gauge", "Histogram": "histogram", "Monotonic Sum": "sum"}


def _registry() -> dict[str, tuple[str, str, set[str]]]:
    """Read the resolved registry from the reference page generated from it."""
    metrics = _REFERENCE.read_text(encoding="utf-8").split("## Metrics")[1].split("## Logs")[0]
    return {
        name: (_KINDS[kind], unit, set(re.findall(r"`([^`]+)`", attributes)))
        for name, kind, unit, attributes in re.findall(
            r"^\| `([a-z0-9_.]+)` \| (Gauge|Histogram|Monotonic Sum)[^|]*"
            r"\| `\w+` \| `([^`]+)` \| ([^|]*)\|",
            metrics,
            re.MULTILINE,
        )
    }


def test_emitted_metrics_match_the_registry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    emitted: list[MetricSeries] = []
    encode = live_check.encode_metrics_request

    def capture(resource, series):
        emitted.extend(series)
        return encode(resource, series)

    monkeypatch.setattr(live_check, "encode_metrics_request", capture)
    live_check._payloads(tmp_path)
    registry = _registry()

    assert {series.name for series in emitted} == set(registry)
    for series in emitted:
        kind, unit, declared = registry[series.name]
        assert (series.kind, series.unit) == (kind, unit), series.name
        for point in series.datapoints:
            assert {key for key, _ in point.attributes} <= declared, series.name
