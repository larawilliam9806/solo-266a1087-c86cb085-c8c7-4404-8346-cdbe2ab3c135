"""Unit tests for the source-switching timestamp issuer."""

import pytest

from app.clock import IssuingClock


def test_uncalibrated_issuer_refuses_to_issue():
    clock = IssuingClock()
    assert not clock.calibrated
    with pytest.raises(RuntimeError):
        clock.issue(0.0)


def test_initial_calibration_then_forward_progress():
    clock = IssuingClock()
    clock.calibrate(100.0, 0.0)
    assert clock.issue(0.0) == pytest.approx(100.0)
    assert clock.issue(1.0) == pytest.approx(101.0)
    assert clock.issue(2.5) == pytest.approx(102.5)


def test_forward_correction_applied_immediately():
    clock = IssuingClock()
    clock.calibrate(100.0, 0.0)
    clock.issue(0.0)
    delta = clock.calibrate(103.0, 0.5)  # source jumped +2.5 s ahead
    assert delta == pytest.approx(2.5)
    assert clock.issue(0.5) == pytest.approx(103.0)


def test_backward_correction_never_regresses_issued_values():
    clock = IssuingClock()
    clock.calibrate(100.0, 0.0)
    issued = []
    for i in range(10):
        issued.append(clock.issue(i * 0.5))  # through t=4.5 => 104.5
    # Switch to a source 2 s slow at t=5.0: source line says 103.0.
    clock.calibrate(103.0, 5.0)
    for step in range(1, 61):  # sample every 100 ms for 6 s
        value = clock.issue(5.0 + step * 0.1)
        assert value >= issued[-1]
        assert value >= issued[-1]
        issued.append(value)
    # Monotonic non-decreasing throughout...
    assert all(b >= a for a, b in zip(issued, issued[1:]))
    # ...and after catch-up the timeline matches the slow source.
    assert clock.residual(11.0) == pytest.approx(0.0, abs=1e-3)


def test_backward_catch_up_within_five_seconds_for_two_second_gap():
    clock = IssuingClock()
    clock.calibrate(100.0, 0.0)
    clock.issue(0.0)
    clock.issue(5.0)  # 105.0 issued
    clock.calibrate(103.0, 5.0)  # new source is 2 s behind
    # Residual must be under 100 ms by 5 s after the switch.
    residual_5s = clock.residual(10.0)
    assert abs(residual_5s) <= 0.100
    # In fact it must land exactly.
    assert clock.residual(12.0) == pytest.approx(0.0, abs=1e-6)


def test_catch_up_direction_is_forward_never_backwards():
    clock = IssuingClock()
    clock.calibrate(100.0, 0.0)
    clock.issue(0.0)
    clock.issue(4.0)  # 104
    clock.calibrate(102.0, 4.0)
    previous = clock.last_issued
    for k in range(1, 200):
        value = clock.issue(4.0 + k * 0.05)
        assert value >= previous, "timestamp went backwards"
        previous = value


def test_recalibration_during_catch_up_does_not_restart_or_regress():
    clock = IssuingClock()
    clock.calibrate(100.0, 0.0)
    clock.issue(3.0)  # 103
    clock.calibrate(101.0, 3.0)  # 2 s behind
    end_before = clock._catch_end
    # Routine probe 1 s later reports approximately the same slow source.
    clock.calibrate(102.0, 4.0)
    assert clock._catch_end == pytest.approx(end_before)
    previous = clock.last_issued
    for k in range(1, 40):
        value = clock.issue(4.0 + k * 0.1)
        assert value >= previous
        previous = value


def test_small_forward_noise_during_catch_up_does_not_jump_to_noisy_source():
    clock = IssuingClock()
    clock.calibrate(100.0, 0.0)
    clock.issue(0.0)
    clock.issue(4.0)  # 104
    clock.calibrate(102.0, 4.0)  # 2 s behind, catch-up starts
    held_end = clock._catch_end
    # A noisy probe reads 0.3 s ahead of the model while catching up.
    clock.calibrate(clock.project(4.6) + 0.3, 4.6)
    assert clock._catch_end == pytest.approx(held_end), "noise restarted the catch-up"
    # Issuance must not jump onto the noisy reading.
    assert clock.issue(4.6) == pytest.approx(
        clock.project(4.6), abs=1e-9
    )


def test_large_forward_jump_during_catch_up_is_adopted():
    clock = IssuingClock()
    clock.calibrate(100.0, 0.0)
    clock.issue(0.0)
    clock.issue(4.0)  # 104
    clock.calibrate(102.0, 4.0)  # catch-up toward 102
    clock.calibrate(106.0, 4.5)  # real forward change: +2.3 above model
    assert clock.issue(4.5) == pytest.approx(106.0)


def test_catch_up_lands_exactly_on_source_line():
    clock = IssuingClock()
    clock.calibrate(100.0, 0.0)
    clock.issue(4.0)  # 104
    clock.calibrate(102.0, 4.0)  # gap 2 s
    # Landing is at hold + (gap - SLEW*hold)/(1-SLEW); residual is zero there.
    landing = clock._catch_end
    assert landing == pytest.approx(4.0 + 0.25 * 2 + (2 - 0.25 * 2) / 0.5)
    assert clock.residual(landing + 0.01) == pytest.approx(0.0, abs=1e-6)
