"""Install and verify the pinned Weaver CLI for local development or CI."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import sys
import tarfile
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
RELEASES = "https://github.com/open-telemetry/weaver/releases/download"
ARCHITECTURES = {"aarch64": "aarch64", "arm64": "aarch64", "x86_64": "x86_64"}
SYSTEMS = {"Darwin": "apple-darwin", "Linux": "unknown-linux-gnu"}


def sha256(path: Path) -> str:
    """Return the SHA-256 digest of a file without holding it in memory."""
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def install() -> None:
    """Verify any cached binary, or install atomically from a verified archive."""
    system, machine = platform.system(), platform.machine().lower()
    architecture, target_os = ARCHITECTURES.get(machine), SYSTEMS.get(system)
    if architecture is None or target_os is None:
        raise ValueError(f"Weaver binaries are not pinned for {system} {machine}")

    target = f"{architecture}-{target_os}"
    checksums = json.loads((ROOT / "tools" / "weaver_checksums.json").read_text(encoding="utf-8"))
    version = checksums["version"]
    pins = checksums["archives"][target]
    bin_dir = ROOT / ".tools"
    destination = bin_dir / "weaver"
    if (
        not destination.is_symlink()
        and destination.is_file()
        and sha256(destination) == pins["binary_sha256"]
    ):
        destination.chmod(0o755)
        print(f"Weaver {version} already verified at .tools/weaver")
        return

    bin_dir.mkdir(exist_ok=True)
    stem = f"weaver-{target}"
    filename = f"{stem}.tar.xz"
    with TemporaryDirectory(dir=bin_dir, prefix="weaver-") as temporary:
        archive_path = Path(temporary) / filename
        binary_path = Path(temporary) / "weaver"
        url = f"{RELEASES}/{version}/{filename}"
        with urlopen(url, timeout=30) as response, archive_path.open("wb") as output:
            shutil.copyfileobj(response, output)
        if sha256(archive_path) != pins["archive_sha256"]:
            raise ValueError(f"SHA-256 mismatch for {filename}")

        member_name = f"{stem}/weaver"
        with tarfile.open(archive_path, "r:xz") as archive:
            member = archive.getmember(member_name)
            if not member.isfile():
                raise ValueError(f"{member_name} is not a regular file")
            binary = archive.extractfile(member)
            if binary is None:
                raise ValueError(f"Could not read {member_name}")
            with binary, binary_path.open("wb") as output:
                shutil.copyfileobj(binary, output)
        if sha256(binary_path) != pins["binary_sha256"]:
            raise ValueError(f"SHA-256 mismatch for {member_name}")
        binary_path.chmod(0o755)
        os.replace(binary_path, destination)
    print(f"Installed Weaver {version} at .tools/weaver")


def main() -> int:
    """Install Weaver and provide an actionable diagnostic on failure."""
    try:
        install()
    except (OSError, tarfile.TarError, ValueError, KeyError) as exc:
        print(f"Weaver setup failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
