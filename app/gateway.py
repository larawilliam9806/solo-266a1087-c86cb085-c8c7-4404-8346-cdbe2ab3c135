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
from .forensics import (
    ForensicArchive,
    ForensicRangeUnavailable,
    available_range_from_log,
    round_to_dict,
)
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
    # Continuous round number assigned in accepted (lock-serialized) order.
    seq: int = 0
    # Server wall-clock (``time.time``) when the round started; gives the
    # operator a real-time anchor for an alarm investigation.
    started_wall: float | None = None


@dataclass
class IssuedStamp:
    timestamp: float
    source: str  # "primary" | "secondary" | "unsynced"
    synchronized: bool
    slew: bool
    residual: float
    # Continuous, gapless issuance number (one per dispatch in process order).
    seq: int
    # Server wall-clock instant at which the issuance was accepted.
    accepted_at: float

    def as_dict(self) -> dict:
        return {
            "seq": self.seq,
            "accepted_at": self.accepted_at,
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
        # The most recent round that actually calibrated the clock (a source
        # answered within the deadline and a correction was applied).  During
        # a dual-source timeout this stays pointing at the last good round.
        self._last_calibration_round: RoundRecord | None = None
        self.history: list[dict] = []
        self._history_limit = int(history_limit)
        self._issued_log: list[dict] = []
        self._issued_log_limit = int(issued_log_limit)

        # Continuous numbering for the two record streams.  Round numbers and
        # issuance numbers are independent sequences, both gapless for the
        # lifetime of the process.
        self._next_round_seq = 1
        self._next_issue_seq = 1

        # Reference-driven forensic retention (full round details + links).
        self._archive = ForensicArchive()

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
        started_wall = self._time()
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
                started_wall=started_wall,
                primary=primary,
                secondary=secondary,
                chosen=chosen,
                calibration=calibration,
                reason=reason,
            )
            # Sequence numbers are assigned in the lock-serialized acceptance
            # order so concurrent forced/background rounds never duplicate one.
            record.seq = self._next_round_seq
            self._next_round_seq += 1

            self.last_round = record
            self._archive.remember_round(record)
            if chosen is not None:
                self._last_calibration_round = record
            self._append_history(record)
            self._gc_round_archive_locked()
            return record

    def _gc_round_archive_locked(self) -> None:
        """Reclaim archived probe details no longer referenced.

        Must be called with ``self._lock`` held (all callers are).
        """

        history_seqs = {int(entry["seq"]) for entry in self.history}
        current_seq = self.last_round.seq if self.last_round is not None else None
        self._archive.gc_rounds(history_seqs, current_seq)

    def _append_history(self, record: RoundRecord) -> None:
        entry = {
            "seq": record.seq,
            "at": record.started_mono,
            "started_at": record.started_wall,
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
            accepted_at = self._time()
            if not self._issuer.calibrated:
                raise NotCalibrated("gateway clock is not calibrated yet")
            seq = self._next_issue_seq
            self._next_issue_seq += 1
            value = self._issuer.issue(mono)
            stamp = IssuedStamp(
                timestamp=value,
                source=self.active_source,
                synchronized=self.active_source != NOT_SYNCED,
                slew=self._issuer.is_slewing(mono),
                residual=self._issuer.residual(mono),
                seq=seq,
                accepted_at=accepted_at,
            )
            self._issued_log.append(stamp.as_dict())
            if len(self._issued_log) > self._issued_log_limit:
                del self._issued_log[: len(self._issued_log) - self._issued_log_limit]

            # Link this issuance to the round currently in effect (the latest
            # completed round, whose outcome set active_source) and to the
            # round of the last successful calibration.  Both full records are
            # retained by the archive even after the rolling probe list drops
            # them.
            effective_seq = self.last_round.seq if self.last_round is not None else None
            calibration_seq = (
                self._last_calibration_round.seq
                if self._last_calibration_round is not None
                else None
            )
            self._archive.add_issue_link(seq, effective_seq, calibration_seq)
            retained_seqs = {int(entry["seq"]) for entry in self._issued_log}
            self._archive.prune_issue_links(retained_seqs)
            self._gc_round_archive_locked()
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
                    "seq": record.seq,
                    "at": record.started_mono,
                    "started_at": record.started_wall,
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

    # ----- forensic evidence ------------------------------------------
    def issued_range(self) -> dict:
        """Current continuous-number horizon of the rolling issuance table."""

        with self._lock:
            return available_range_from_log(
                self._issued_log, self._issued_log_limit
            )

    def rounds_range(self) -> dict:
        """Current continuous-number horizon of the rolling probe list."""

        with self._lock:
            if not self.history:
                return {
                    "first_seq": None,
                    "last_seq": None,
                    "retained": 0,
                    "capacity": self._history_limit,
                }
            return {
                "first_seq": int(self.history[0]["seq"]),
                "last_seq": int(self.history[-1]["seq"]),
                "retained": len(self.history),
                "capacity": self._history_limit,
            }

    def forensics_package(self, from_seq: int, to_seq: int) -> dict:
        """Build the JSON forensic package for an inclusive issuance range.

        The whole range must still be present in the rolling issuance log;
        otherwise :class:`ForensicRangeUnavailable` carries the currently
        available horizon.  The snapshot (including all round details) is
        assembled under the gateway lock at acceptance time and contains only
        plain JSON types, so later rolling cannot alter the returned file.
        """

        from_seq = int(from_seq)
        to_seq = int(to_seq)
        with self._lock:
            available = available_range_from_log(
                self._issued_log, self._issued_log_limit
            )
            first = available["first_seq"]
            last = available["last_seq"]

            if from_seq < 1 or to_seq < 1:
                raise ForensicRangeUnavailable(
                    "起止编号必须是正整数。",
                    requested_from=from_seq,
                    requested_to=to_seq,
                    available_range=available,
                    kind="invalid_seq",
                )
            if from_seq > to_seq:
                raise ForensicRangeUnavailable(
                    f"起始编号 {from_seq} 大于结束编号 {to_seq}，请按从小到大填写。",
                    requested_from=from_seq,
                    requested_to=to_seq,
                    available_range=available,
                    kind="invalid_order",
                )
            if first is None:
                raise ForensicRangeUnavailable(
                    "当前还没有任何发放记录，暂无可下载的取证区间；请先产生发放记录。",
                    requested_from=from_seq,
                    requested_to=to_seq,
                    available_range=available,
                )
            if from_seq < first or to_seq > last:
                missing = []
                if from_seq < first:
                    missing.append(f"{from_seq}–{min(to_seq, first - 1)}"
                                    if to_seq >= first else f"{from_seq}–{to_seq}")
                if to_seq > last:
                    lo = max(from_seq, last + 1)
                    missing.append(f"{lo}–{to_seq}")
                missing_text = "、".join(missing)
                raise ForensicRangeUnavailable(
                    f"所选区间 {from_seq}–{to_seq} 缺记录（缺少编号 {missing_text}），"
                    f"已拒绝下载。当前服务端按原容量滚动留存的连续发放编号范围为 "
                    f"{first}–{last}（共 {available['retained']} 笔，容量 "
                    f"{self._issued_log_limit}），请改用该范围内的起止编号。",
                    requested_from=from_seq,
                    requested_to=to_seq,
                    available_range=available,
                )

            log_by_seq = {int(entry["seq"]): entry for entry in self._issued_log}
            accepted_at = self._time()
            issuances: list[dict] = []
            for seq in range(from_seq, to_seq + 1):
                stamp = log_by_seq[seq]
                link = self._archive.links.get(seq)
                if link is None:  # pragma: no cover - invariant guard
                    raise RuntimeError(f"missing forensic link for issuance {seq}")
                effective = self._archive.rounds.get(
                    link.effective_round_seq
                    if link.effective_round_seq is not None
                    else -1
                )
                calibration = self._archive.rounds.get(
                    link.calibration_round_seq
                    if link.calibration_round_seq is not None
                    else -1
                )
                if effective is None or calibration is None:  # pragma: no cover
                    raise RuntimeError(
                        f"missing retained round detail for issuance {seq}"
                    )
                issuances.append(
                    {
                        "seq": seq,
                        "accepted_at": stamp.get("accepted_at"),
                        "issued_timestamp": stamp["timestamp"],
                        "stamp": dict(stamp),
                        "effective_round": round_to_dict(effective),
                        "last_calibration_round": round_to_dict(calibration),
                    }
                )

            return {
                "format": "time-gateway-forensic-package",
                "format_version": 1,
                "server_accepted_at": accepted_at,
                "range": {
                    "from_seq": from_seq,
                    "to_seq": to_seq,
                    "inclusive": True,
                    "count": len(issuances),
                },
                "available_range_at_acceptance": available,
                "issuances": issuances,
            }
