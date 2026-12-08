"""Install the current plugin build on a disposable Dispatcharr dev host."""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import zipfile
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from io import BytesIO
from pathlib import Path
from urllib.parse import urlsplit

SLUG = "dispatcharr2otel"
RELOAD = "/api/plugins/plugins/reload/"
MAX_ZIP = 10 * 1024 * 1024


def _destination(value: str) -> Path:
    if not re.fullmatch(r"(?:/[a-zA-Z0-9_.-]+)+/dispatcharr2otel", value) or any(
        part in {".", ".."} for part in value.split("/")
    ):
        raise ValueError("remote_dir must be an absolute path ending in /dispatcharr2otel")
    return Path(value)


def _api_origin(value: str) -> tuple[str, str, int | None]:
    invalid = "api_url must be a plain HTTP(S) origin, with HTTP allowed only on numeric loopback"
    if not re.fullmatch(r"https?://(?:[a-zA-Z0-9.-]+|\[[a-fA-F0-9:]+\])(?::[0-9]{1,5})?/?", value):
        raise ValueError(invalid)
    try:
        origin = urlsplit(value)
        host, port = origin.hostname, origin.port
    except ValueError:
        raise ValueError(invalid) from None
    if (
        origin.scheme not in {"http", "https"}
        or not host
        or not re.fullmatch(r"[a-zA-Z0-9.:-]+", host)
        or origin.path not in {"", "/"}
        or origin.username is not None
        or port == 0
        or (origin.scheme == "http" and host not in {"127.0.0.1", "::1"})
    ):
        raise ValueError(invalid)
    return origin.scheme, host, port


def _validate_token(token: str) -> str:
    if not re.fullmatch(r"[a-zA-Z0-9._~-]{1,4096}", token):
        raise ValueError("Set DISPATCHARR_TOKEN to a Dispatcharr admin JWT access token")
    return token


def _install(destination: Path) -> None:
    if not destination.parent.is_dir() or destination.resolve() != destination:
        raise ValueError("The plugin parent must exist and the path must not traverse symlinks")
    if destination.exists() and not (destination / "plugin.json").is_file():
        raise ValueError("Refusing to replace an existing directory without a plugin manifest")
    payload = sys.stdin.buffer.read(MAX_ZIP + 1)
    if len(payload) > MAX_ZIP:
        raise ValueError("Plugin archive is too large")
    staging = Path(tempfile.mkdtemp(prefix=f".{SLUG}-", dir=destination.parent))
    previous = staging / "previous"
    try:
        with zipfile.ZipFile(BytesIO(payload)) as archive:
            names = archive.namelist()
            if len(names) != len(set(names)) or f"{SLUG}/plugin.json" not in names:
                raise ValueError("Invalid plugin archive")
            if sum(entry.file_size for entry in archive.infolist()) > MAX_ZIP or any(
                not re.fullmatch(r"dispatcharr2otel/(?:[a-zA-Z0-9_-]+/)*[a-zA-Z0-9_.-]+", name)
                or any(part in {".", ".."} for part in name.split("/"))
                for name in names
            ):
                raise ValueError("Invalid plugin archive entries")
            # The bounded archive has only validated paths in this private directory.
            archive.extractall(staging)
        incoming = staging / SLUG
        for path in (*incoming.rglob("*"), incoming):
            os.chown(path, 1000, 1000, follow_symlinks=False)
        if destination.exists():
            destination.rename(previous)
        try:
            incoming.rename(destination)
        except OSError:
            if previous.exists():
                previous.rename(destination)
            raise
    finally:
        if previous.exists():
            print(f"Previous plugin files saved at {previous}")
        else:
            shutil.rmtree(staging)


def _reload(api_url: str) -> None:
    scheme, host, port = _api_origin(api_url)
    token = _validate_token(sys.stdin.read(4097))
    connect = HTTPSConnection if scheme == "https" else HTTPConnection
    connection = connect(host, port, timeout=10)
    try:
        connection.request("POST", RELOAD, headers={"Authorization": f"Bearer {token}"}, body=b"")
        with connection.getresponse() as response:
            if response.status != 200:
                raise ValueError(f"Dispatcharr reload returned HTTP {response.status}")
            body = response.read(65_537)
    finally:
        connection.close()
    try:
        result = json.loads(body) if len(body) <= 65_536 else None
    except ValueError:
        result = None
    if not isinstance(result, dict) or result.get("success") is not True:
        raise ValueError("Dispatcharr did not confirm reload success")
    print("Dispatcharr reloaded plugins. Verify the target plugin in the UI.")


def _ssh(host: str, command: list[str], payload: bytes) -> None:
    # OpenSSH runs a remote shell; quote each argument, not the command as a whole.
    subprocess.run(
        [
            "ssh",
            "-T",
            "-a",
            "-x",
            "-oBatchMode=yes",
            "-oStrictHostKeyChecking=yes",
            "-oClearAllForwardings=yes",
            "-oConnectTimeout=10",
            "--",
            host,
            shlex.join(command),
        ],
        input=payload,
        check=True,
        timeout=40,
    )


def main() -> int:
    """Build a fresh ZIP and send it, then authenticate the separate reload request."""
    from tools.build_zip import build_plugin_zip, validate_plugin_zip

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("remote_dir")
    parser.add_argument("api_url")
    args = parser.parse_args()
    try:
        if not re.fullmatch(
            r"(?:[a-zA-Z0-9_][a-zA-Z0-9_.-]*@)?[a-zA-Z0-9][a-zA-Z0-9.-]*", args.host
        ):
            raise ValueError(
                "host must be an SSH hostname or alias, optionally prefixed with user@"
            )
        destination = _destination(args.remote_dir)
        _api_origin(args.api_url)
        token = _validate_token(os.environ.pop("DISPATCHARR_TOKEN", ""))
        # The remote interpreter receives this same stdlib-only source, never the token as code.
        command = ["python3", "-I", "-c", Path(__file__).read_text(encoding="utf-8")]
        with tempfile.TemporaryDirectory(prefix="dispatcharr-dev-") as temp:
            archive, version = build_plugin_zip(output_dir=Path(temp))
            validate_plugin_zip(archive, expected_version=version)
            _ssh(
                args.host,
                ["sudo", "-n", *command, "install", str(destination)],
                archive.read_bytes(),
            )
        _ssh(args.host, [*command, "reload", args.api_url], token.encode("ascii"))
    except (OSError, ValueError, zipfile.BadZipFile) as error:
        print(f"Dev deploy failed: {error}", file=sys.stderr)
        return 1
    except subprocess.SubprocessError:
        print(
            "Dev deploy SSH failed or timed out; check the remote files before retrying.",
            file=sys.stderr,
        )
        return 1
    return 0


def _remote() -> int:
    try:
        action, argument = sys.argv[1:]
        if action == "install":
            _install(_destination(argument))
        elif action == "reload":
            _reload(argument)
        else:
            raise ValueError("Invalid remote deploy command")
    except (OSError, ValueError, HTTPException, zipfile.BadZipFile):
        print(
            "Remote plugin install or reload did not complete. Check the target before retrying.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(_remote() if sys.argv[0] == "-c" else main())
