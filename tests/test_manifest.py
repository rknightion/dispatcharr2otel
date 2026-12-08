"""Tests for Dispatcharr manifest v2 metadata, version sync, and ZIP packaging."""

from __future__ import annotations

import json
import sys
import zipfile
from importlib import import_module
from pathlib import Path, PurePosixPath
from types import ModuleType

import pytest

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
        required = {
            "__init__.py",
            "_dispatcharr.py",
            "_metadata.py",
            "_semconv.py",
            "collectors/__init__.py",
            "collectors/integrations.py",
            "collectors/inventory.py",
            "collectors/proxy.py",
            "config.py",
            "identity.py",
            "otlp.py",
            "plugin.json",
            "plugin.py",
            "signals/__init__.py",
            "signals/_inproc.py",
            "signals/logs.py",
            "signals/metrics.py",
            "signals/profiles.py",
            "signals/traces.py",
            "state.py",
        }
        assert {f"dispatcharr2otel/{module}" for module in required} <= names
        assert all(
            {".tools", "registry", "templates"}.isdisjoint(PurePosixPath(name).parts)
            for name in names
        )


def test_packaged_entrypoint_loads_without_package_init(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive, version = build_plugin_zip(output_dir=tmp_path)
    with zipfile.ZipFile(archive) as zf:
        zf.extractall(tmp_path)

    # Dispatcharr v0.34.1 makes a namespace with __path__, then imports plugin.py.
    name = "test_dispatcharr_plugin_namespace"
    package = ModuleType(name)
    package.__path__ = [str(tmp_path / "dispatcharr2otel")]
    monkeypatch.setitem(sys.modules, name, package)
    try:
        entrypoint = import_module(f"{name}.plugin")
        convention = import_module(f"{name}._semconv")
        assert entrypoint.Plugin.version == version
        assert convention.SCHEMA_URL.endswith(f"/{version}")
        assert not hasattr(package, "__version__")
    finally:
        for module in tuple(sys.modules):
            if module.startswith(f"{name}."):
                sys.modules.pop(module)
