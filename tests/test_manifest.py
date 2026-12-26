"""Tests for Dispatcharr manifest v2 metadata, version sync, and ZIP packaging."""

from __future__ import annotations

import builtins
import json
import socket
import sys
import zipfile
from functools import wraps
from importlib import import_module
from importlib.machinery import SOURCE_SUFFIXES, FileFinder, SourceFileLoader
from pathlib import Path, PurePosixPath
from threading import Event
from types import ModuleType, SimpleNamespace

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


def test_all_non_section_fields_define_help_text() -> None:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    fields = [item for item in manifest["fields"] if item["type"] != "section"]
    assert len(fields) == 38
    missing = [item["id"] for item in fields if not str(item.get("help_text", "")).strip()]
    assert missing == []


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


def test_packaged_entrypoint_loads_with_guarded_http_imports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive, version = build_plugin_zip(output_dir=tmp_path)
    with zipfile.ZipFile(archive) as zf:
        zf.extractall(tmp_path)
    root = tmp_path / "dispatcharr2otel"
    manifest = json.loads((root / "plugin.json").read_text(encoding="utf-8"))
    capabilities = set(manifest["capabilities"])
    constructors: list[str] = []
    connections: list[tuple[str, int]] = []

    def require_capability(capability: str) -> None:
        if capability not in capabilities:
            raise PermissionError("Synthetic capability denied")

    # The HTTP slice of Dispatcharr v0.34.1 sandbox.py: plugin-local imports
    # proxy http.client and wrap constructors as functions checking capability.
    # https://github.com/Dispatcharr/Dispatcharr/blob/7448c4ad4e39256c3a810db12fc674ee52147617/apps/plugins/sandbox.py
    class HttpModuleProxy(ModuleType):
        def __init__(self, target: ModuleType) -> None:
            super().__init__(target.__name__)
            self._target = target

        def __getattr__(self, name: str):
            value = getattr(self._target, name)
            if self.__name__ == "http" and name == "client":
                return HttpModuleProxy(value)
            if self.__name__ != "http.client" or name not in {"HTTPConnection", "HTTPSConnection"}:
                return value

            @wraps(value)
            def guarded(*args, **kwargs):
                require_capability("outbound_network")
                constructors.append(name)
                return value(*args, **kwargs)

            return guarded

    def guarded_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "apps.plugins.context":
            return SimpleNamespace(require_plugin_capability=require_capability)
        module = builtins.__import__(name, globals, locals, fromlist, level)
        return HttpModuleProxy(module) if name == "http.client" else module

    # loader.py creates a namespace without executing __init__.py. Its source
    # loader injects the builtins into the entrypoint *and* relative imports.
    # https://github.com/Dispatcharr/Dispatcharr/blob/7448c4ad4e39256c3a810db12fc674ee52147617/apps/plugins/loader.py
    class PluginSourceLoader(SourceFileLoader):
        def exec_module(self, module: ModuleType) -> None:
            module.__dict__["__builtins__"] = dict(vars(builtins), __import__=guarded_import)
            super().exec_module(module)

    name = "test_dispatcharr_plugin_namespace"
    package = ModuleType(name)
    package.__path__ = [str(root)]
    package.__package__ = name
    monkeypatch.setitem(sys.modules, name, package)
    for directory in (root, *(path for path in root.rglob("*") if path.is_dir())):
        path_str = str(directory)
        finder = FileFinder(path_str, (PluginSourceLoader, SOURCE_SUFFIXES))
        monkeypatch.setitem(sys.path_importer_cache, path_str, finder)

    def refuse(address, *_args, **_kwargs):
        connections.append(address)
        raise ConnectionRefusedError

    # Stop at the TCP boundary: no server, DNS request or TLS handshake.
    monkeypatch.setattr(socket, "create_connection", refuse)
    try:
        entrypoint = import_module(f"{name}.plugin")
        convention = import_module(f"{name}._semconv")
        assert entrypoint.Plugin.version == version
        assert convention.SCHEMA_URL.endswith(f"/{version}")
        assert not hasattr(package, "__version__")

        config = import_module(f"{name}.config")
        transport = import_module(f"{name}.otlp")
        spans = [transport.SpanData(b"s" * 16, b"t" * 8, b"", "synthetic.span", 1, 10, 20, ())]

        def send(scheme: str) -> bool:
            settings = config.parse_settings(
                {"settings": {"otlp_endpoint": f"{scheme}://localhost"}}
            )
            return transport.OtlpHttpExporter(settings).export_traces(
                spans, Event(), deadline_seconds=10, max_retries=0
            )

        assert not send("http")  # The synthetic collector refuses TCP.
        assert not send("https")
        assert constructors == ["HTTPConnection", "HTTPSConnection"]
        assert connections == [("localhost", 80), ("localhost", 443)]

        capabilities.remove("outbound_network")
        connections.clear()
        assert not send("http")
        assert not send("https")
        assert connections == []
    finally:
        for module in tuple(sys.modules):
            if module.startswith(f"{name}."):
                sys.modules.pop(module)
