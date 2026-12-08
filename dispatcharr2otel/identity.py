"""Bounded labels for active client metrics and optional UDP PTR lookups."""

from __future__ import annotations

import re
import secrets
import socket
import struct
import time
from collections import OrderedDict
from ipaddress import IPv4Address, IPv6Address, ip_address

from . import _dispatcharr
from . import _semconv as sem
from .config import RuntimeConfig
from .otlp import Attributes, StopEvent

_IPAddress = IPv4Address | IPv6Address
_DNS_HEADER = struct.Struct("!6H")
_PTR_IN = struct.pack("!HH", 12, 1)
_HOST_LABEL = re.compile(rb"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", re.IGNORECASE)
_QUERY_TIMEOUT = 0.25
_MAX_MISSES = 8
_CACHE_SIZE = 256


def classify_user_agent(ua: str) -> str:
    """Return an application name, never the raw agent or its version."""
    folded = ua.casefold()
    for name in ("Plex", "Jellyfin", "Emby", "TiviMate", "Kodi", "VLC", "Dispatcharr", "FFmpeg"):
        if name.casefold() in folded:
            return name
    return (
        "Browser"
        if any(x in folded for x in ("mozilla", "chrome", "safari", "firefox"))
        else "Other"
    )


def _name(packet: bytes, offset: int) -> tuple[tuple[bytes, ...], int]:
    """Decode a bounded DNS name, accepting only backwards compression pointers."""
    labels: list[bytes] = []
    end = None
    size = 1
    limit = len(packet)
    while offset < limit:
        length = packet[offset]
        if length == 0:
            return tuple(labels), end if end is not None else offset + 1
        if length & 0xC0 == 0xC0 and offset + 1 < limit:
            target = (length & 0x3F) << 8 | packet[offset + 1]
            if not _DNS_HEADER.size <= target < offset:
                break
            if end is None:
                end = offset + 2
            limit = offset
            offset = target
            continue
        size += length + 1
        if length > 63 or size > 255 or offset + 1 + length > limit:
            break
        labels.append(packet[offset + 1 : offset + 1 + length].lower())
        offset += 1 + length
    msg = "Invalid DNS name"
    raise ValueError(msg)


def _parse_reply(packet: bytes, transaction: int, labels: tuple[bytes, ...]) -> str | None:
    response_id, flags, questions, answers, _, _ = _DNS_HEADER.unpack_from(packet)
    # QR must be set; reject non-standard opcodes, truncated replies and nonzero RCODE.
    if response_id != transaction or flags & 0xFA0F != 0x8000 or questions != 1:
        return None
    question, offset = _name(packet, _DNS_HEADER.size)
    if question != labels or packet[offset : offset + 4] != _PTR_IN:
        return None
    offset += 4
    for _ in range(answers):
        owner, offset = _name(packet, offset)
        record_type, record_class, _, size = struct.unpack_from("!HHIH", packet, offset)
        offset += 10
        end = offset + size
        if end > len(packet):
            return None
        if owner == labels and record_type == 12 and record_class == 1:
            target, consumed = _name(packet, offset)
            if consumed == end and target and all(_HOST_LABEL.fullmatch(label) for label in target):
                return b".".join(target).decode("ascii")
        offset = end
    return None


def _nameserver() -> _IPAddress | None:
    try:
        with open("/etc/resolv.conf", encoding="ascii", errors="replace") as handle:
            for line in handle.read(16_384).splitlines():
                fields = line.partition("#")[0].split()
                if len(fields) < 2 or fields[0] != "nameserver" or "%" in fields[1]:
                    continue
                try:
                    return ip_address(fields[1])
                except ValueError:
                    continue
    except OSError:
        return None
    return None


def _query(address: _IPAddress, server: _IPAddress, stop_event: StopEvent) -> str | None:
    if stop_event.is_set():
        return None
    labels = tuple(label.encode("ascii") for label in address.reverse_pointer.split("."))
    transaction = secrets.randbits(16)
    packet = (
        _DNS_HEADER.pack(transaction, 0x0100, 1, 0, 0, 0)
        + b"".join(bytes((len(label),)) + label for label in labels)
        + b"\x00"
        + _PTR_IN
    )
    family = socket.AF_INET if server.version == 4 else socket.AF_INET6
    deadline = time.monotonic() + _QUERY_TIMEOUT
    try:
        _dispatcharr.require_outbound_network()
        with socket.socket(family, socket.SOCK_DGRAM) as sock:
            # A connected UDP socket accepts replies only from the numeric nameserver.
            sock.settimeout(_QUERY_TIMEOUT)
            sock.connect((str(server), 53))
            remaining = deadline - time.monotonic()
            if remaining <= 0 or stop_event.is_set():
                return None
            sock.settimeout(remaining)
            sock.send(packet)
            remaining = deadline - time.monotonic()
            if remaining <= 0 or stop_event.is_set():
                return None
            sock.settimeout(remaining)
            return _parse_reply(sock.recv(512), transaction, labels)
    except (OSError, ValueError, struct.error):
        return None


class ClientIdentityResolver:
    """Keep one resolver per leader generation; reset only the miss budget each tick."""

    def __init__(self) -> None:
        self._cache: OrderedDict[str, tuple[float, str | None]] = OrderedDict()
        self._misses = 0
        self._server: _IPAddress | None = None
        self._refresh_at = float("-inf")

    def begin_tick(self) -> None:
        """Start a new lookup budget, keeping cached names and misses."""
        self._misses = 0

    def _hostname(self, address: _IPAddress, stop_event: StopEvent) -> str | None:
        now = time.monotonic()
        key = str(address)
        if cached := self._cache.get(key):
            until, name = cached
            if now < until:
                self._cache.move_to_end(key)
                return name
            del self._cache[key]
        if self._misses >= _MAX_MISSES or stop_event.is_set():
            return None
        if now >= self._refresh_at:
            self._server = _nameserver()
            self._refresh_at = now + 300
        if self._server is None or stop_event.is_set():
            return None
        self._misses += 1
        name = _query(address, self._server, stop_event)
        if not stop_event.is_set():
            self._cache[key] = (time.monotonic() + (900 if name else 120), name)
            if len(self._cache) > _CACHE_SIZE:
                self._cache.popitem(last=False)
        return name

    def attributes(
        self,
        config: RuntimeConfig,
        stop_event: StopEvent,
        *,
        stream_type: str,
        channel_number: float | None,
        ip: str,
        user_agent: str,
        client_id: str,
    ) -> tuple[Attributes, Attributes]:
        """Return base and numeric attributes; numeric dimensions are registry opt-ins."""
        base: Attributes = ((sem.ATTR_DISPATCHARR_STREAM_TYPE, stream_type),)
        if channel_number is not None:
            base += ((sem.ATTR_DISPATCHARR_CHANNEL_NUMBER, channel_number),)
        if config.client_identity_mode == "channel_aggregate":
            return base, base

        address = None
        if ip and "%" not in ip:
            try:
                address = ip_address(ip)
            except ValueError:
                address = None
        canonical = str(address) if address is not None else ""
        device = config.client_device_map.get(canonical, "")
        if not device.isprintable() or "://" in device:
            device = ""
        if not device and address is not None and config.resolve_client_hostnames:
            device = self._hostname(address, stop_event) or ""
        base += (
            (
                sem.ATTR_DISPATCHARR_CLIENT_DEVICE,
                device[:256] or (canonical if config.include_client_ip else "") or "unmapped",
            ),
            (sem.ATTR_USER_AGENT_NAME, classify_user_agent(user_agent)),
        )
        numeric = base
        if config.include_client_ip and canonical:
            numeric += ((sem.ATTR_CLIENT_ADDRESS, canonical),)
        if config.client_identity_mode == "full_client_id" and client_id:
            numeric += ((sem.ATTR_DISPATCHARR_CLIENT_ID, client_id),)
        return base, numeric
