"""Shared manifest metadata for package and Dispatcharr namespace imports."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def _load_manifest() -> dict[str, Any]:
    with open(Path(__file__).with_name("plugin.json"), encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise TypeError("plugin.json must contain a JSON object")
    return data


MANIFEST = _load_manifest()
VERSION = str(MANIFEST["version"])
