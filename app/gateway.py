"""Gateway core: per-round probing, primary/secondary selection, issuance.

Each round probes both local sample sources concurrently, each with a bounded
timeout.  Selection rules:

* The primary is preferred whenever it answers within the round's deadline.
* Only if the primary times out is the secondary used, and then only if the
  secondary answered within the *same* round deadline.  A reply arriving after
  its deadline is discarded and never carried into a later round.
* If neither answers, no calibration happens; the gateway keeps issuing from
  the last calibration and marks itself as not synchronized.
* Before the first successful calibration, issuance is unavailable.

Accepted calibrations feed :class:`~app.clock.IssuingClock`, which guarantees
timestamps never go backwards regardless of the correction sign.  The gateway
lock serializes calibration and issuance (in dispatch order) but is *not* held
while waiting on the network, so timestamps keep being served during probing
and source switching.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable, Protocol

from .clock import IssuingClock
from .ntp import ProbeResult, probe

PRIMARY = "primary"
SECONDARY = "secondary"
NOT_SYNCED = "unsynced"

# Tolerance for classifying a reply as "within the round deadline".  Real probes
# already return failure on socket timeout; this guards injected/late results
# and allows for thread-start latency between ``started`` and each probe.
DEADLINE_SLACK = 0.05


class ProbeFn(Protocol):
    def __call__(
        self, host: str, port: int, timeout: float, **kwargs: object
    ) -> ProbeResult: ...


class NotCalibrated(RuntimeError):
    """Raised when a timestamp is requested before any successful calibration."""


@dataclass(frozen=True)
class Endpoint:
    name: str
    host: str
    port: int


@dataclass
class RoundRecord:
    """What one probe round observed and used."""

    started_mono: float
    primary: ProbeResult
    secondary: ProbeResult
    chosen: str | None
    calibration: float | None  # correction applied to the gateway timeline
    reason: str


@dataclass
class IssuedStamp:
    timestamp: float
    source: str  # "primary" | "secondary" | "unsynced"
    synchronized: bool
    slew: bool
    residual: float

    def as_dict(self) -> dict:
        return {
            "timestamp": self.timestamp,
            "source": self.source,
            "synchronized": self.synchronized,
            "slew": self.slew,
            "residual": self.residual,
        }


class GatewayClock:
    """Runs periodic probe rounds and issues monotonic timestamps."""

    def __init__(
        self,
        primary: Endpoint,
        secondary: Endpoint,
        *,
        probe_timeout: float = 1.0,
        probe_interval: float = 1.0,
        probe_fn: ProbeFn = probe,
        clock: Callable[[], float] = time.monotonic,
        time_fn: Callable[[], float] = time.time,
        history_limit: int = 500,
        issued_log_limit: int = 500,
    ) -> None:
        self.primary = primary
        self.secondary = secondary
        self.probe_timeout = float(probe_timeout)
        self.probe_interval = float(probe_interval)
        self._probe = probe_fn
        self._clock = clock
        self._time = time_fn

        self._issuer = IssuingClock()
        self._lock = threading.RLock()

        self.active_source = NOT_SYNCED
        self.last_round: RoundRecord | None = None
        self.history: list[dict] = []
        self._history_limit = int(history_limit)
        self._issued_log: list[dict] = []
        self._issued_log_limit = int(issued_log_limit)

        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_error: str | None = None
        self._startup_error: str | None = None

    # ----- background probing -----------------------------------------
    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="gateway-clock-probe", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=2)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.run_round()
            except Exception as exc:  # pragma: no cover - defensive
                with self._lock:
                    self._last_error = f"{type(exc).__name__}: {exc}"
            self._stop.wait(self.probe_interval)

    # ----- probe round -------------------------------------------------
    def _probe_one(self, endpoint: Endpoint) -> ProbeResult:
        try:
            return self._probe(endpoint.host, endpoint.port, self.probe_timeout)
        except Exception as exc:  # pragma: no cover - defensive
            with self._lock:
                self._last_error = f"{endpoint.name}: {type(exc).__name__}: {exc}"
            return ProbeResult(ok=False)

    def _probe_pair(self, started: float) -> tuple[ProbeResult, ProbeResult]:
        """Probe both endpoints concurrently and reject late replies."""

        results: dict[str, ProbeResult] = {}

        def run(endpoint: Endpoint) -> None:
            results[endpoint.name] = self._probe_one(endpoint)

        threads = [
            threading.Thread(target=run, args=(self.primary,), daemon=True),
            threading.Thread(target=run, args=(self.secondary,), daemon=True),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=self.probe_timeout + 1.0)

        raw_primary = results.get(PRIMARY, ProbeResult(ok=False))
        raw_secondary = results.get(SECONDARY, ProbeResult(ok=False))
        deadline = started + self.probe_timeout + DEADLINE_SLACK
        return self._reject_late(raw_primary, deadline), self._reject_late(
            raw_secondary, deadline
        )

    @staticmethod
    def _reject_late(result: ProbeResult, deadline: float) -> ProbeResult:
        if (
            result.ok
            and result.arrived_mono is not None
            and result.arrived_mono > deadline
        ):
            return ProbeResult(ok=False)
        return result

    def run_round(self) -> RoundRecord:
        """Execute one probe round, calibrate, and record what happened."""

        started = self._clock()
        primary, secondary = self._probe_pair(started)

        if primary.ok:
            chosen, result, reason = PRIMARY, primary, "primary answered within deadline"
        elif secondary.ok:
            chosen, result, reason = (
                SECONDARY,
                secondary,
                "primary timed out; secondary answered in this round",
            )
        else:
            chosen, result, reason = None, None, "both sources timed out"

        # Calibration happens under the lock so issued order stays linear;
        # probing above deliberately ran without it.
        with self._lock:
            calibration: float | None = None
            if chosen is not None and result is not None:
                server_epoch = (
                    result.server_epoch_at_arrival
                    if result.server_epoch_at_arrival is not None
                    else self._time() + (result.offset or 0.0)
                )
                # Anchor at the source's own arrival instant when available, so
                # a (within-deadline) delayed reply lands on the right line.
                anchor = (
                    result.arrived_mono
                    if result.arrived_mono is not None
                    else self._clock()
                )
                calibration = self._issuer.calibrate(server_epoch, anchor)
                self.active_source = chosen
                self._last_error = None
            else:
                # Keep issuing from the last calibration; mark unsynchronized.
                self.active_source = NOT_SYNCED

            record = RoundRecord(
                started_mono=started,
                primary=primary,
                secondary=secondary,
                chosen=chosen,
                calibration=calibration,
                reason=reason,
            )
            self.last_round = record
            self._append_history(record)
            return record

    def _append_history(self, record: RoundRecord) -> None:
        entry = {
            "at": record.started_mono,
            "chosen": record.chosen,
            "reason": record.reason,
            "calibration": record.calibration,
            "primary": self._probe_summary(record.primary),
            "secondary": self._probe_summary(record.secondary),
            "active_source": self.active_source,
        }
        self.history.append(entry)
        if len(self.history) > self._history_limit:
            del self.history[: len(self.history) - self._history_limit]

    @staticmethod
    def _probe_summary(result: ProbeResult) -> dict:
        return {
            "ok": result.ok,
            "offset": result.offset,
            "rtt": result.rtt,
        }

    # ----- issuance ---------------------------------------------------
    def issue(self) -> IssuedStamp:
        """Hand out the next timestamp, in dispatch order.

        Raises :class:`NotCalibrated` before the first successful calibration.
        """

        with self._lock:
            mono = self._clock()
            if not self._issuer.calibrated:
                raise NotCalibrated("gateway clock is not calibrated yet")
            value = self._issuer.issue(mono)
            stamp = IssuedStamp(
                timestamp=value,
                source=self.active_source,
                synchronized=self.active_source != NOT_SYNCED,
                slew=self._issuer.is_slewing(mono),
                residual=self._issuer.residual(mono),
            )
            self._issued_log.append(stamp.as_dict())
            if len(self._issued_log) > self._issued_log_limit:
                del self._issued_log[: len(self._issued_log) - self._issued_log_limit]
            return stamp

    # ----- status -----------------------------------------------------
    def status(self) -> dict:
        with self._lock:
            mono = self._clock()
            calibrated = self._issuer.calibrated
            status: dict = {
                "calibrated": calibrated,
                "synchronized": calibrated and self.active_source != NOT_SYNCED,
                "active_source": self.active_source,
                "probe_timeout": self.probe_timeout,
                "probe_interval": self.probe_interval,
                "calibrations": self._issuer.calibrations,
                "rounds_completed": len(self.history),
                "last_error": self._last_error,
                "last_issued": (
                    self._issued_log[-1]["timestamp"] if self._issued_log else None
                ),
            }
            if calibrated:
                status.update(
                    {
                        "current_time": self._issuer.project(mono),
                        "slewing": self._issuer.is_slewing(mono),
                        "residual": self._issuer.residual(mono),
                        "catch_up_remaining": self._issuer.catch_up_seconds_remaining(
                            mono
                        ),
                    }
                )
            if self.last_round is not None:
                record = self.last_round
                status["last_round"] = {
                    "at": record.started_mono,
                    "chosen": record.chosen,
                    "reason": record.reason,
                    "calibration": record.calibration,
                    "primary": self._probe_summary(record.primary),
                    "secondary": self._probe_summary(record.secondary),
                }
            return status

    def rounds(self, limit: int = 100) -> list[dict]:
        with self._lock:
            return self.history[-limit:]

    def issued(self, limit: int = 100) -> list[dict]:
        with self._lock:
            return self._issued_log[-limit:]
