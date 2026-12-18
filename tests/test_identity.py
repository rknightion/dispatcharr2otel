"""Identity policy and DNS wire behaviour without network or machine settings."""

from __future__ import annotations

import io
import socket
import struct
from dataclasses import replace
from threading import Event

import pytest

from dispatcharr2otel import identity
from dispatcharr2otel.config import RuntimeConfig, parse_settings
from dispatcharr2otel.identity import ClientIdentityResolver, classify_user_agent


def _attrs(resolver, config, stop, ip="192.0.2.8"):
    base, numeric = resolver.attributes(
        config,
        stop,
        stream_type="live",
        channel_number=12.5,
        ip=ip,
        user_agent="Mozilla/5.0 Jellyfin FFmpeg",
        client_id="session-example",
    )
    return dict(base), dict(numeric)


def test_identity_modes_and_static_mapping():
    config = parse_settings(
        {"settings": {"client_device_map": [{"ip": "2001:0db8::8", "device_name": "Example TV"}]}}
    )
    resolver, stop = ClientIdentityResolver(), Event()
    base, numeric = _attrs(resolver, config, stop, "2001:db8::8")
    assert base == {
        "dispatcharr.stream.type": "live",
        "dispatcharr.channel.number": 12.5,
        "dispatcharr.client.device": "red-proof-sentinel",
        "user_agent.name": "Jellyfin",
    }
    assert numeric == {**base, "client.address": "2001:db8::8"}

    aggregate = replace(
        config, client_identity_mode="channel_aggregate", resolve_client_hostnames=True
    )
    base, numeric = _attrs(resolver, aggregate, stop)
    assert (
        base == numeric == {"dispatcharr.stream.type": "live", "dispatcharr.channel.number": 12.5}
    )

    full = replace(config, client_identity_mode="full_client_id", include_client_ip=False)
    base, numeric = _attrs(resolver, full, stop)
    assert base["dispatcharr.client.device"] == "unmapped"
    assert numeric == {**base, "dispatcharr.client.id": "session-example"}
    base, numeric = _attrs(resolver, config, stop)
    assert base["dispatcharr.client.device"] == numeric["client.address"] == "192.0.2.8"
    base, numeric = _attrs(resolver, config, stop, "not-an-address")
    assert base["dispatcharr.client.device"] == "unmapped"
    assert "client.address" not in numeric


@pytest.mark.parametrize(
    ("ua", "expected"),
    [
        ("jellyfin PLEX", "Plex"),
        ("eMbY VLC", "Emby"),
        ("Mozilla tivimate", "TiviMate"),
        ("Kodi VLC", "Kodi"),
        ("vlc", "VLC"),
        ("Dispatcharr ffmpeg", "Dispatcharr"),
        ("ffmpeg", "FFmpeg"),
        ("FIREFOX", "Browser"),
        ("unclassified/8.1", "Other"),
    ],
)
def test_user_agent_bounded_precedence(ua, expected):
    assert classify_user_agent(ua) == expected


class _Datagram:
    def __init__(self, dns, family, kind):
        self.server = dns
        self.family = family
        self.kind = kind
        self.timeout = None
        self.peer = None
        self.packet = b""

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def connect(self, peer):
        self.peer = peer

    def settimeout(self, timeout):
        assert 0 < timeout <= 0.25
        self.timeout = timeout

    def send(self, packet):
        self.packet = packet
        self.server.attempts.append(self)
        return len(packet)

    def recv(self, size):
        assert size == 512 and self.timeout is not None
        if self.server.reply == "timeout":
            raise TimeoutError
        transaction, flags, questions, answers, authorities, additional = struct.unpack_from(
            "!6H", self.packet
        )
        assert (flags, questions, answers, authorities, additional) == (0x0100, 1, 0, 0, 0)
        result = b"\x07example\x04test\0"
        if self.server.reply == "pointer-loop":
            offset = len(self.packet) + 12
            result = struct.pack("!H", 0xC000 | offset)
        if self.server.reply == "wrong-id":
            transaction ^= 1
        if self.server.reply == "nxdomain":
            return struct.pack("!6H", transaction, 0x8183, 1, 0, 0, 0) + self.packet[12:]
        return (
            struct.pack("!6H", transaction, 0x8180, 1, 1, 0, 0)
            + self.packet[12:]
            + b"\xc0\x0c"
            + struct.pack("!HHIH", 12, 1, 42, len(result))
            + result
        )


class _Dns:
    def __init__(self, monkeypatch):
        self.now = 1000.0
        self.reply = "ok"
        self.attempts = []
        self.reads = 0
        monkeypatch.setattr(identity, "open", self.open, raising=False)
        monkeypatch.setattr(identity._dispatcharr, "require_outbound_network", lambda: None)
        monkeypatch.setattr(identity.time, "monotonic", lambda: self.now)
        monkeypatch.setattr(identity.socket, "socket", self.socket)

    def socket(self, family, kind):
        return _Datagram(self, family, kind)

    def open(self, path, **_):
        assert path == "/etc/resolv.conf"
        self.reads += 1
        return io.StringIO("# resolver fixture\nnameserver invalid.test\nnameserver 2001:db8::53\n")


def test_ptr_wire_positive_ttl_and_resolver_refresh(monkeypatch):
    dns = _Dns(monkeypatch)
    resolver, stop = ClientIdentityResolver(), Event()
    config = RuntimeConfig(resolve_client_hostnames=True, include_client_ip=False)
    assert _attrs(resolver, config, stop)[0]["dispatcharr.client.device"] == "example.test"
    (attempt,) = dns.attempts
    assert (attempt.family, attempt.kind, attempt.peer, attempt.timeout) == (
        socket.AF_INET6,
        socket.SOCK_DGRAM,
        ("2001:db8::53", 53),
        0.25,
    )
    assert attempt.packet[12:] == b"\x018\x012\x010\x03192\x07in-addr\x04arpa\0\0\x0c\0\x01"
    dns.now += 899
    resolver.begin_tick()
    assert _attrs(resolver, config, stop)[0]["dispatcharr.client.device"] == "example.test"
    assert dns.reads == len(dns.attempts) == 1
    dns.now += 1
    assert _attrs(resolver, config, stop)[0]["dispatcharr.client.device"] == "example.test"
    assert dns.reads == len(dns.attempts) == 2


@pytest.mark.parametrize("reply", ["timeout", "nxdomain", "pointer-loop", "wrong-id"])
def test_ptr_negative_cache_rejects_invalid_replies(monkeypatch, reply):
    dns = _Dns(monkeypatch)
    dns.reply = reply
    resolver, stop = ClientIdentityResolver(), Event()
    config = RuntimeConfig(resolve_client_hostnames=True, include_client_ip=False)
    assert _attrs(resolver, config, stop)[0]["dispatcharr.client.device"] == "unmapped"
    dns.reply = "ok"
    dns.now += 119
    assert _attrs(resolver, config, stop)[0]["dispatcharr.client.device"] == "unmapped"
    assert len(dns.attempts) == 1
    dns.now += 1
    assert _attrs(resolver, config, stop)[0]["dispatcharr.client.device"] == "example.test"
    assert len(dns.attempts) == 2


def test_ptr_budget_stop_lru_and_static_precedence(monkeypatch):
    dns = _Dns(monkeypatch)
    resolver, stop = ClientIdentityResolver(), Event()
    config = RuntimeConfig(
        resolve_client_hostnames=True, client_device_map={"2001:db8::ffff": "Example device"}
    )
    assert (
        _attrs(resolver, config, stop, "2001:db8::ffff")[0]["dispatcharr.client.device"]
        == "Example device"
    )
    assert not dns.attempts and dns.reads == 0
    for i in range(1, 9):
        assert (
            _attrs(resolver, config, stop, f"2001:db8::{i:x}")[0]["dispatcharr.client.device"]
            == "example.test"
        )
    assert (
        _attrs(resolver, config, stop, "2001:db8::9")[0]["dispatcharr.client.device"]
        == "2001:db8::9"
    )
    assert len(dns.attempts) == 8
    resolver.begin_tick()
    stop.set()
    assert (
        _attrs(resolver, config, stop, "2001:db8::9")[0]["dispatcharr.client.device"]
        == "2001:db8::9"
    )
    assert len(dns.attempts) == 8
    stop.clear()
    for i in range(9, 257):
        if (i - 1) % 8 == 0:
            resolver.begin_tick()
        _attrs(resolver, config, stop, f"2001:db8::{i:x}")
    resolver.begin_tick()
    _attrs(resolver, config, stop, "2001:db8::1")  # Mark the oldest entry as recently used.
    _attrs(resolver, config, stop, "2001:db8::101")
    _attrs(resolver, config, stop, "2001:db8::1")
    assert len(dns.attempts) == 257
    _attrs(resolver, config, stop, "2001:db8::2")
    assert len(dns.attempts) == 258
