"""Atomic durable identity and log cursors for the elected leader."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import asdict, dataclass, field
from uuid import UUID, uuid4

_SCHEMA_VERSION = 1


@dataclass(frozen=True)
class StateData:
    """Durable state; None distinguishes an uninitialised cursor from zero."""

    schema_version: int = _SCHEMA_VERSION
    instance_id: str = field(default_factory=lambda: str(uuid4()))
    log_inode: int | None = None
    log_offset: int = 0
    last_system_event_id: int | None = None


def _cursor(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


class StateStore:
    """One store per leader generation. Call load() before advancing cursors."""

    def __init__(self, context: Mapping[str, object]) -> None:
        data_dir = context.get("data_dir")
        self._path: str | None = None
        if isinstance(data_dir, (str, os.PathLike)) and data_dir:
            with suppress(TypeError, ValueError, OSError):
                self._path = os.path.join(os.path.abspath(os.fsdecode(data_dir)), "state.json")
        self._state: StateData | None = None
        self._read_only = False

    def load(self) -> StateData:
        """Return the current snapshot, initialising a durable UUID if possible."""
        if self._state is not None:
            return self._state
        state = StateData()
        if self._path is not None:
            try:
                with open(self._path, encoding="utf-8") as handle:
                    raw = json.load(handle)
                if not isinstance(raw, dict):
                    raise TypeError
                version = raw.get("schema_version")
                if type(version) is int and version > _SCHEMA_VERSION:
                    self._read_only = True  # Do not overwrite state from a newer plugin.
                elif type(version) is int and version == _SCHEMA_VERSION:
                    instance_id = raw.get("instance_id")
                    if not isinstance(instance_id, str) or UUID(instance_id).version != 4:
                        raise ValueError
                    inode = _cursor(raw.get("log_inode"))
                    state = StateData(
                        instance_id=instance_id,
                        log_inode=inode,
                        log_offset=(_cursor(raw.get("log_offset")) or 0)
                        if inode is not None
                        else 0,
                        last_system_event_id=_cursor(raw.get("last_system_event_id")),
                    )
                    self._state = state
                    return state
            except (ValueError, TypeError, FileNotFoundError, RecursionError):
                pass  # Missing or corrupt state is replaced with fresh state.
            except OSError:
                # An inaccessible file might still hold valid data. Do not replace it.
                self._read_only = True
        self._state = state
        self.save(state)
        return state

    def save(self, state: StateData) -> bool:
        """Make a whole snapshot durable. False means no durable acknowledgement."""
        if self._read_only or state.schema_version != _SCHEMA_VERSION:
            return False
        if self._path is None:
            self._state = state
            return False

        temporary = f"{self._path}.{os.getpid()}.{uuid4().hex}.tmp"
        created = False
        try:
            os.makedirs(os.path.dirname(self._path), exist_ok=True)
            with open(temporary, "x", encoding="utf-8") as handle:
                created = True
                json.dump(asdict(state), handle, separators=(",", ":"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self._path)
        except (OSError, ValueError):
            return False
        finally:
            if created:
                with suppress(OSError):
                    os.unlink(temporary)
        self._state = state
        return True
