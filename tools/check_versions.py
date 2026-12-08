"""Verify version strings stay synchronised across project and plugin manifests."""

from __future__ import annotations

import json
import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SEMVER_RE = re.compile(r"^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$")
INIT_VERSION_RE = re.compile(r'^__version__\s*=\s*"([^"]+)"', re.MULTILINE)
SCHEMA_URL_RE = re.compile(
    r"^schema_url:[ \t]*https://[^\s#]+/([^/\s#]+)[ \t]+"
    r"# x-release-please-version[ \t]*$",
    re.MULTILINE,
)


def read_versions(root: Path = ROOT) -> dict[str, str]:
    """Read all tracked version declarations from the repository."""
    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    plugin_json = json.loads(
        (root / "dispatcharr2otel" / "plugin.json").read_text(encoding="utf-8")
    )
    rp_manifest = json.loads((root / ".release-please-manifest.json").read_text(encoding="utf-8"))
    init_text = (root / "dispatcharr2otel" / "__init__.py").read_text(encoding="utf-8")
    init_match = INIT_VERSION_RE.search(init_text)
    if init_match is None:
        raise ValueError("Could not locate __version__ in dispatcharr2otel/__init__.py")

    manifest_path = "registry/manifest.yaml"
    manifest = (root / manifest_path).read_text(encoding="utf-8")
    schema_versions = SCHEMA_URL_RE.findall(manifest)
    if len(schema_versions) != 1:
        raise ValueError(
            f"Expected one top-level schema_url with a release marker in {manifest_path}"
        )

    return {
        manifest_path: schema_versions[0],
        "pyproject.toml": str(pyproject["project"]["version"]),
        "dispatcharr2otel/plugin.json": str(plugin_json["version"]),
        "dispatcharr2otel/__init__.py": init_match.group(1),
        ".release-please-manifest.json": str(rp_manifest["."]),
    }


def main() -> int:
    try:
        versions = read_versions()
    except (OSError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1
    unique = set(versions.values())
    if len(unique) != 1:
        print("Version mismatch across tracked manifests:", file=sys.stderr)
        for path, version in versions.items():
            print(f"  {path}: {version}", file=sys.stderr)
        return 1

    version = next(iter(unique))
    if not SEMVER_RE.match(version):
        print(f"Invalid semantic version: {version}", file=sys.stderr)
        return 1

    print(f"Versions in sync: {version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
