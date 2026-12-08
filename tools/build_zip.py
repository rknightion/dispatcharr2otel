"""Build and validate the distributable Dispatcharr plugin ZIP archive."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tempfile
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PLUGIN_DIR = ROOT / "dispatcharr2otel"
SLUG = "dispatcharr2otel"
EXCLUDED_PARTS = {"__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache"}
EXCLUDED_SUFFIXES = {".pyc", ".pyo"}
EXCLUDED_NAMES = {".DS_Store"}


def _iter_plugin_files(source_dir: Path) -> list[Path]:
    files: list[Path] = []
    for path in sorted(source_dir.rglob("*")):
        if not path.is_file():
            continue
        rel_parts = path.relative_to(source_dir).parts
        if any(part in EXCLUDED_PARTS for part in rel_parts):
            continue
        if path.name in EXCLUDED_NAMES or path.suffix in EXCLUDED_SUFFIXES:
            continue
        files.append(path)
    return files


def build_plugin_zip(
    source_dir: Path = PLUGIN_DIR,
    output_dir: Path | None = None,
) -> tuple[Path, str]:
    """Package source_dir into <output_dir>/dispatcharr2otel-<version>.zip."""
    manifest = json.loads((source_dir / "plugin.json").read_text(encoding="utf-8"))
    version = str(manifest["version"])
    dest_dir = output_dir if output_dir is not None else ROOT / "dist"
    dest_dir.mkdir(parents=True, exist_ok=True)
    archive_path = dest_dir / f"{SLUG}-{version}.zip"

    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in _iter_plugin_files(source_dir):
            rel = file_path.relative_to(source_dir).as_posix()
            arcname = f"{SLUG}/{rel}"
            zf.write(file_path, arcname=arcname)

    return archive_path, version


def validate_plugin_zip(archive_path: Path, expected_version: str) -> None:
    """Validate an archive against Dispatcharr/Plugins packaging rules."""
    with zipfile.ZipFile(archive_path, "r") as zf:
        names = zf.namelist()
        if not names:
            raise ValueError("Plugin ZIP is empty")

        manifests: list[str] = []
        for name in names:
            if "\\" in name:
                raise ValueError(f"Backslash path separator in archive entry: {name}")
            if name.startswith("/") or ".." in Path(name).parts:
                raise ValueError(f"Unsafe path in archive entry: {name}")
            if "__pycache__" in Path(name).parts or name.endswith((".pyc", ".pyo")):
                raise ValueError(f"Compiled bytecode present in archive: {name}")
            if not name.startswith(f"{SLUG}/"):
                raise ValueError(f"Entry outside single enclosing directory '{SLUG}/': {name}")
            if Path(name).name == "plugin.json":
                manifests.append(name)

        if manifests != [f"{SLUG}/plugin.json"]:
            raise ValueError(f"Expected exactly ['{SLUG}/plugin.json'], found {manifests}")

        if f"{SLUG}/plugin.py" not in names and f"{SLUG}/__init__.py" not in names:
            raise ValueError(f"Missing entrypoint ({SLUG}/plugin.py or {SLUG}/__init__.py)")

        manifest = json.loads(zf.read(f"{SLUG}/plugin.json").decode("utf-8"))
        if manifest.get("version") != expected_version:
            raise ValueError(
                f"Manifest version {manifest.get('version')!r} != expected {expected_version!r}"
            )
        if manifest.get("manifest_version") != 2:
            raise ValueError(
                f"Expected manifest_version 2, found {manifest.get('manifest_version')!r}"
            )


def write_sha256(archive_path: Path) -> Path:
    """Write a standard sha256sum file beside archive_path."""
    digest = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    checksum_path = archive_path.with_suffix(archive_path.suffix + ".sha256")
    checksum_path.write_text(f"{digest}  {archive_path.name}\n", encoding="utf-8")
    return checksum_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="Build into a temporary directory and validate without modifying dist/.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Destination directory when building a release archive (default: dist/).",
    )
    args = parser.parse_args(argv)

    if args.check:
        with tempfile.TemporaryDirectory() as tmp:
            archive, version = build_plugin_zip(output_dir=Path(tmp))
            validate_plugin_zip(archive, expected_version=version)
            print(f"Validated plugin ZIP structure for {archive.name}")
        return 0

    archive, version = build_plugin_zip(output_dir=args.output_dir)
    validate_plugin_zip(archive, expected_version=version)
    checksum = write_sha256(archive)
    print(f"Built {archive} and {checksum}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
