"""Tests for Dispatcharr manifest v2 metadata, version sync, and ZIP packaging."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path

from tools.build_zip import build_plugin_zip, validate_plugin_zip
from tools.check_versions import read_versions

ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = ROOT / "dispatcharr2otel" / "plugin.json"


def test_manifest_v2_required_fields() -> None:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    assert manifest["manifest_version"] == 2
    assert manifest["name"] == "Dispatcharr2OTel"
    assert manifest["author"] == "rknightion"
    assert manifest["license"] == "MIT"
    assert manifest["min_dispatcharr_version"] == "v0.34.0"
    assert manifest["repo_url"] == "https://github.com/rknightion/dispatcharr2otel"
    assert "persistent_service" in manifest["capabilities"]
    assert "outbound_network" in manifest["capabilities"]


def test_versions_are_in_sync() -> None:
    versions = read_versions(ROOT)
    assert len(set(versions.values())) == 1, versions


def test_build_and_validate_plugin_zip(tmp_path: Path) -> None:
    archive, version = build_plugin_zip(output_dir=tmp_path)
    validate_plugin_zip(archive, expected_version=version)

    with zipfile.ZipFile(archive, "r") as zf:
        names = set(zf.namelist())
        assert "dispatcharr2otel/plugin.json" in names
        assert "dispatcharr2otel/plugin.py" in names
        assert "dispatcharr2otel/__init__.py" in names
        assert "dispatcharr2otel/otlp.py" in names
        assert "dispatcharr2otel/signals/metrics.py" in names
        assert "dispatcharr2otel/signals/logs.py" in names
        assert "dispatcharr2otel/signals/traces.py" in names
        assert "dispatcharr2otel/signals/profiles.py" in names
