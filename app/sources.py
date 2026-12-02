"""Local sample NTP sources used by the demo and by the self-test.

Each source is a UDP server that answers SNTP requests with timestamps offset
from the real clock by a configurable amount (``skew_seconds``).  A source can
be told to delay its reply or to stop answering at all; those knobs are what
the web page exposes so the gateway's primary/secondary failover can be
observed live.

Delayed replies are sent from a background thread after the delay.  If the
delay exceeds the gateway's probe timeout, the gateway has already closed its
socket, so the datagram is dropped by the OS: a late answer never counts.
"""

from __future__ import annotations

import socket
import threading
import time
from dataclasses import dataclass, replace

from .ntp import decode_ntp_timestamp, encode_ntp_timestamp


@dataclass
class SourceState:
    skew_seconds: float = 0.0
    delay_seconds: float = 0.0
    stopped: bool = False
    probes_seen: int = 0
    replies: int = 0
    delayed_replies: int = 0
    suppressed_delayed: int = 0

    def snapshot(self) -> dict:
        return {
            "skew_seconds": self.skew_seconds,
            "delay_seconds": self.delay_seconds,
            "stopped": self.stopped,
            "probes_seen": self.probes_seen,
            "replies": self.replies,
            "delayed_replies": self.delayed_replies,
            "suppressed_delayed": self.suppressed_delayed,
        }


class SampleSource:
    """A local SNTP source with adjustable skew, delay, and availability."""

    def __init__(self, host: str, port: int, skew_seconds: float = 0.0) -> None:
        self.host = host
        self.port = port
        self._state = SourceState(skew_seconds=skew_seconds)
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None

    # ----- lifecycle ---------------------------------------------------
    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return  # idempotent: already serving
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        # A bind to port 0 yields an ephemeral port; publish the real one so
        # the gateway endpoint uses the socket that is actually listening.
        self.port = sock.getsockname()[1]
        sock.settimeout(0.2)
        self._sock = sock
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._serve, name=f"ntp-source-{self.port}", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
            self._thread = None
        sock, self._sock = self._sock, None
        if sock is not None:
            sock.close()

    def __enter__(self) -> "SampleSource":
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    # ----- knobs -------------------------------------------------------
    def configure(
        self,
        *,
        skew_seconds: float | None = None,
        delay_seconds: float | None = None,
        stopped: bool | None = None,
    ) -> None:
        with self._lock:
            if skew_seconds is not None:
                self._state.skew_seconds = float(skew_seconds)
            if delay_seconds is not None:
                self._state.delay_seconds = max(0.0, float(delay_seconds))
            if stopped is not None:
                self._state.stopped = bool(stopped)

    @property
    def state(self) -> SourceState:
        with self._lock:
            return replace(self._state)

    def state_snapshot(self) -> dict:
        # Include the live port: with port 0 the real port is known only
        # after start(), and the UI may need to show it.
        snapshot = self.state.snapshot()
        snapshot["port"] = self.port
        return snapshot

    # ----- server loop -------------------------------------------------
    def _serve(self) -> None:
        while not self._stop_event.is_set():
            sock = self._sock
            if sock is None:
                return
            try:
                data, addr = sock.recvfrom(512)
            except socket.timeout:
                continue
            except OSError:
                return
            if len(data) < 48:
                continue
            with self._lock:
                self._state.probes_seen += 1
                stopped = self._state.stopped
                delay = self._state.delay_seconds
            if stopped:
                continue
            if delay > 0:
                with self._lock:
                    self._state.delayed_replies += 1
                threading.Thread(
                    target=self._answer_later,
                    args=(sock, addr, delay, self._stop_event),
                    daemon=True,
                ).start()
            else:
                self._answer(sock, addr)

    def _answer_later(
        self,
        sock: socket.socket,
        addr: tuple[str, int],
        delay: float,
        stop_event: threading.Event,
    ) -> None:
        if stop_event.wait(delay):
            return
        self._answer(sock, addr)

    def _answer(self, sock: socket.socket, addr: tuple[str, int]) -> None:
        with self._lock:
            skew = self._state.skew_seconds
            stopped = self._state.stopped
        if stopped:
            with self._lock:
                self._state.suppressed_delayed += 1
            return
        server_epoch = time.time() + skew
        packet = bytearray(48)
        packet[0] = (0 << 6) | (4 << 3) | 4  # LI=0, VN=4, mode=4 (server)
        packet[1] = 2  # stratum
        packet[3] = 1  # precision (log2 seconds)
        # Reference id: a stable stand-in for the source's clock id.
        packet[12:16] = b"LOCL"
        packet[16:24] = encode_ntp_timestamp(server_epoch - 1)
        # Originate timestamp: the client does not validate it, so a plausible
        # value is enough for the demo.
        packet[24:32] = encode_ntp_timestamp(server_epoch - 0.004)
        packet[32:40] = encode_ntp_timestamp(server_epoch)  # receive (t2)
        packet[40:48] = encode_ntp_timestamp(server_epoch)  # transmit (t3)
        try:
            sock.sendto(bytes(packet), addr)
        except OSError:
            return
        with self._lock:
            self._state.replies += 1


def build_default_sources(
    primary_host: str,
    primary_port: int,
    secondary_host: str,
    secondary_port: int,
    secondary_skew: float = -2.0,
) -> tuple[SampleSource, SampleSource]:
    """Primary is on real time; the secondary starts ``secondary_skew`` behind."""
    return (
        SampleSource(primary_host, primary_port, skew_seconds=0.0),
        SampleSource(secondary_host, secondary_port, skew_seconds=secondary_skew),
    )
