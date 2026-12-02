"""Minimal SNTP client: query a sample source over UDP and measure the offset.

The probe sends a 48-byte SNTP/NTP v3 client packet (LI=0, VN=3, mode=3) and
times the reply.  The server receive/transmit timestamps are decoded to Unix
epoch seconds and the standard NTP offset formula is applied:

    offset = ((t2 - t1) + (t3 - t4)) / 2

where ``t1`` is the request departure, ``t2`` / ``t3`` are the server receive /
transmit stamps, and ``t4`` is the reply arrival.  A positive offset means the
server clock is ahead of the local clock.  Probe timestamps use ``time.time()``
so t1..t4 share one epoch; separately the arrival instant is captured on
``time.monotonic()`` for the gateway's own steady timeline.

A reply that does not arrive within ``timeout`` is discarded: the socket is
closed at the deadline, so any late datagram has nowhere to go and cannot be
mistaken for a fresh answer in a later round.
"""

from __future__ import annotations

import socket
import struct
import time
from dataclasses import dataclass

# Seconds between 1900-01-01 (NTP) and 1970-01-01 (Unix).
NTP_UNIX_DELTA = 2_208_988_800.0

LI_VN_MODE = (0 << 6) | (3 << 3) | 3  # LI=0, version=3, mode=3 (client)
NTP_PACKET = bytes([LI_VN_MODE]) + b"\x00" * 47


@dataclass(frozen=True)
class ProbeResult:
    """Outcome of one probe against one sample source."""

    ok: bool
    # offset in seconds: server_clock - local_clock (``None`` on failure)
    offset: float | None = None
    rtt: float | None = None
    # arrival on the local monotonic clock (used to anchor the gateway clock)
    arrived_mono: float | None = None
    # estimated server Unix time at arrival (``None`` on failure)
    server_epoch_at_arrival: float | None = None


def decode_ntp_timestamp(blob: bytes) -> float:
    """Decode 8 NTP timestamp bytes into Unix epoch seconds."""

    seconds, fraction = struct.unpack("!II", blob)
    if seconds < NTP_UNIX_DELTA:  # pre-1970 / unset timestamp
        return 0.0
    return seconds + fraction / 2**32 - NTP_UNIX_DELTA


def encode_ntp_timestamp(unix_time: float) -> bytes:
    """Encode Unix epoch seconds as 8 NTP timestamp bytes."""

    ntp_time = unix_time + NTP_UNIX_DELTA
    seconds = int(ntp_time)
    fraction = int((ntp_time - seconds) * 2**32)
    return struct.pack("!II", seconds & 0xFFFFFFFF, fraction & 0xFFFFFFFF)


def probe(
    host: str,
    port: int,
    timeout: float,
    *,
    clock=time.time,
    mono_clock=time.monotonic,
) -> ProbeResult:
    """Send one NTP request and wait at most ``timeout`` seconds for a reply."""

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    try:
        t1 = clock()
        sock.sendto(NTP_PACKET, (host, port))
        data, _ = sock.recvfrom(512)
        t4 = clock()
        arrived_mono = mono_clock()
    except (socket.timeout, OSError, ValueError):
        # No timely answer: the late one (if any) is dropped with the socket.
        return ProbeResult(ok=False)
    finally:
        sock.close()

    if len(data) < 48:
        return ProbeResult(ok=False)

    t2 = decode_ntp_timestamp(data[32:40])
    t3 = decode_ntp_timestamp(data[40:48])
    if t2 == 0.0 or t3 == 0.0:
        return ProbeResult(ok=False)

    offset = ((t2 - t1) + (t3 - t4)) / 2.0
    return ProbeResult(
        ok=True,
        offset=offset,
        rtt=t4 - t1,
        arrived_mono=arrived_mono,
        server_epoch_at_arrival=t4 + offset,
    )
