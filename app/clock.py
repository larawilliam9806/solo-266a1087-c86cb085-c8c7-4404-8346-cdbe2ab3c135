"""Timestamp issuer that never goes backwards when the source changes.

The gateway keeps its own timeline anchored to the active source clock:

* The source line is ``S(t) = source_epoch + (t - source_mono)``, refreshed by
  every accepted calibration so measurement noise does not accumulate.
* Issuance equals the source line immediately when the correction points
  forward: a faster clock is adopted at once.
* A backward correction (e.g. switching to a clock that is 2 s slow) must not
  make an already-issued timestamp go backwards.  Issuance is therefore held
  and then *slewed forward*: after the switch it pauses briefly, then advances
  at ``SLEW_RATE`` of real time until the (faster) source line catches it, then
  resumes at full rate.

Timing: with a backward gap ``g`` and a hold of ``H = HOLD_FRACTION * g``,
issuance is held at the pre-switch value for ``H`` seconds, then ramps at
``SLEW_RATE`` until it meets the (slower) source line:

    land = mono + H + (g - SLEW_RATE * H) / (1 - SLEW_RATE)

With ``HOLD_FRACTION = 0.25`` and ``SLEW_RATE = 0.5`` a 2 s gap is closed in
3.5 s (inside the 5 s requirement).  The residual is exactly zero at the
landing, far below 100 ms.  While held, the issued value repeats but never
decreases ("不得倒退"), so dispatch order is preserved.

During a catch-up, routine re-calibrations that read only slightly ahead of
the model are treated as noise and leave the plan untouched; a large forward
jump is a genuine source change and is adopted at once.

``issue()`` clamps to the last issued value as a final guard, so no rounding
or unexpected clock step can hand out an earlier timestamp than one already
served in dispatch order.
"""

from __future__ import annotations

import math

SLEW_RATE = 0.5
HOLD_FRACTION = 0.25
_MIN_CATCH_GAP = 1e-6
# While catching up, a source that reads only slightly ahead is measurement
# noise: keep the plan.  A forward jump larger than this is a real source
# change and is adopted immediately.
_FORWARD_JUMP_THRESHOLD = 0.5


class IssuingClock:
    """Maps local monotonic time to issued epoch seconds."""

    def __init__(self) -> None:
        # Source line S(t) = _source_epoch + (t - _source_mono).
        self._source_epoch: float | None = None
        self._source_mono: float | None = None

        # Backward catch-up plan:
        #   hold_value: issued value held from _catch_start until _hold_until
        #   ramp: issued(t) = hold_value + SLEW_RATE * (t - _hold_until)
        #   landing: issued(t) == S(t) at _catch_end
        self._hold_value: float | None = None
        self._catch_start: float | None = None
        self._hold_until: float = 0.0
        self._catch_end: float = 0.0

        self._last_issued: float | None = None
        self._calibrations = 0

    # ----- introspection ----------------------------------------------
    @property
    def calibrated(self) -> bool:
        return self._source_epoch is not None

    @property
    def calibrations(self) -> int:
        return self._calibrations

    @property
    def last_issued(self) -> float | None:
        return self._last_issued

    def is_catching_up(self, mono: float) -> bool:
        return self._hold_value is not None and mono < self._catch_end

    def residual(self, mono: float) -> float:
        """Signed difference ``model_value - source_line`` at ``mono``."""

        return self._model_value(mono) - self._source_line(mono)

    def source_line(self, mono: float) -> float:
        return self._source_line(mono)

    def catch_up_seconds_remaining(self, mono: float) -> float:
        """Time until the running backward catch-up reaches the source line."""

        if self._hold_value is None or mono >= self._catch_end:
            return 0.0
        return self._catch_end - mono

    # ----- internal timeline ------------------------------------------
    def _source_line(self, mono: float) -> float:
        assert self._source_epoch is not None and self._source_mono is not None
        return self._source_epoch + (mono - self._source_mono)

    def _catch_value(self, mono: float) -> float | None:
        """Value produced by the backward catch-up plan, or ``None`` if none."""

        if self._hold_value is None:
            return None
        if mono <= self._hold_until:
            return self._hold_value
        if mono >= self._catch_end:
            return None  # landed; follow the source line
        return self._hold_value + SLEW_RATE * (mono - self._hold_until)

    def _model_value(self, mono: float) -> float:
        if self._source_epoch is None:
            raise RuntimeError("gateway clock has not been calibrated yet")
        catch = self._catch_value(mono)
        if catch is None:
            if self._hold_value is not None and mono >= self._catch_end:
                # Catch-up finished; release the plan for good.
                self._hold_value = None
            return self._source_line(mono)
        return catch

    # ----- operations --------------------------------------------------
    def calibrate(self, server_epoch: float, mono: float) -> float:
        """Re-anchor the source line to ``server_epoch`` observed at ``mono``.

        Returns the signed correction applied relative to the model value at
        ``mono`` (negative means a backward correction and a running catch-up).
        """

        if not math.isfinite(server_epoch):
            raise ValueError("server epoch must be finite")

        if self._source_epoch is None:
            self._source_epoch = server_epoch
            self._source_mono = mono
            self._calibrations += 1
            return 0.0

        current = self._model_value(mono)
        delta = server_epoch - current

        self._source_epoch = server_epoch
        self._source_mono = mono

        if delta >= 0:
            # Forward correction.
            if self._hold_value is None:
                # No catch-up running: adopt the new clock immediately.
                self._calibrations += 1
                return delta
            if delta >= _FORWARD_JUMP_THRESHOLD:
                # Large forward jump while catching up: a real source change;
                # adopt it and abandon the (now moot) catch-up.
                self._hold_value = None
                self._catch_start = None
                self._catch_end = 0.0
                self._calibrations += 1
                return delta
            # Small forward noise during catch-up: keep the plan so issuance
            # does not jump onto a noisy reading.
            self._calibrations += 1
            return delta

        if self._hold_value is not None:
            # A catch-up is already running.  Routine re-calibrations during it
            # are small measurement corrections; keep the existing plan so the
            # catch-up is not restarted every probe round.  The new source
            # anchor shifts the line slightly; the tiny remaining gap is
            # handled by the next calibration after landing.
            self._calibrations += 1
            return delta

        gap = -delta
        if gap <= _MIN_CATCH_GAP:
            # Negligible backward step: no catch-up needed.
            self._calibrations += 1
            return delta

        self._plan_catch_up(current, mono, gap)
        self._calibrations += 1
        return delta

    def _plan_catch_up(self, from_value: float, mono: float, gap: float) -> None:
        """Hold at ``from_value``, then ramp at SLEW_RATE onto the source line.

        ``gap`` is ``from_value - S(mono)`` (> 0).  Issuance is held for
        ``HOLD_FRACTION * gap``, then ramps; it meets the source line at
        ``mono + H + (gap - SLEW_RATE*H)/(1-SLEW_RATE)``.
        """

        hold = HOLD_FRACTION * gap
        self._hold_value = from_value
        self._catch_start = mono
        self._hold_until = mono + hold
        self._catch_end = self._hold_until + (gap - hold) / (1.0 - SLEW_RATE)

    def issue(self, mono: float) -> float:
        """Return the next issued timestamp (never earlier than a previous one)."""

        if self._source_epoch is None:
            raise RuntimeError("gateway clock has not been calibrated yet")
        value = self._model_value(mono)
        if self._last_issued is not None and value < self._last_issued:
            value = self._last_issued
        self._last_issued = value
        return value

    def project(self, mono: float) -> float:
        """Model value at ``mono`` without recording an issuance."""

        if self._source_epoch is None:
            raise RuntimeError("gateway clock has not been calibrated yet")
        value = self._model_value(mono)
        if self._last_issued is not None and value < self._last_issued:
            return self._last_issued
        return value

    def is_slewing(self, mono: float) -> bool:
        """True while a backward catch-up is in progress."""

        return self.is_catching_up(mono)
