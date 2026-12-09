"""Pin the registry units that decide each metric's Prometheus name."""

from __future__ import annotations

import re
from pathlib import Path

_REGISTRY = Path(__file__).resolve().parents[1] / "registry" / "metrics.yaml"
# A unit of "1" makes Prometheus receivers append "_ratio", so only true fractions may use it.
_RATIOS = {
    "dispatcharr.m3u.profile.connections.utilization",
    "dispatcharr.speedtest.packet_loss",
    "dispatcharr.stream.buffering_speed",
}


def test_only_true_ratios_use_the_dimensionless_unit() -> None:
    text = _REGISTRY.read_text(encoding="utf-8")
    pairs = re.findall(r"- name: (\S+)\n(?:\s+\w+: .*\n)*?\s+unit: '?([^'\n]+)'?", text)
    assert len(pairs) > 50
    assert {name for name, unit in pairs if unit == "1"} == _RATIOS
