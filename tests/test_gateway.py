"""End-to-end tests: real UDP sample sources and the gateway's round logic."""

import time

import pytest

from app.gateway import Endpoint, GatewayClock, NotCalibrated
from app.ntp import decode_ntp_timestamp, encode_ntp_timestamp
from app.sources import SampleSource


def _endpoint(name: str, source: SampleSource) -> Endpoint:
    source.start()  # idempotent; ensures the real port is known
    return Endpoint(name, source.host, source.port)


@pytest.fixture
def sources():
    primary = SampleSource("127.0.0.1", 0, skew_seconds=0.0)
    secondary = SampleSource("127.0.0.1", 0, skew_seconds=-2.0)
    primary.start()
    secondary.start()
    try:
        yield primary, secondary
    finally:
        primary.stop()
        secondary.stop()


def test_ntp_timestamp_roundtrip():
    for value in (0.0, 1234.5678, 1_700_000_000.123456):
        blob = encode_ntp_timestamp(value)
        assert decode_ntp_timestamp(blob) == pytest.approx(value, abs=1e-5)


def test_gateway_uses_primary_when_available(sources):
    primary, secondary = sources
    gw = GatewayClock(
        _endpoint("primary", primary),
        _endpoint("secondary", secondary),
        probe_timeout=0.5,
    )
    with pytest.raises(NotCalibrated):
        gw.issue()
    record = gw.run_round()
    assert record.chosen == "primary"
    stamp = gw.issue()
    assert stamp.synchronized
    assert stamp.source == "primary"


def test_primary_timeout_falls_back_to_secondary(sources):
    primary, secondary = sources
    primary.configure(stopped=True)
    gw = GatewayClock(
        _endpoint("primary", primary),
        _endpoint("secondary", secondary),
        probe_timeout=0.5,
    )
    record = gw.run_round()
    assert record.chosen == "secondary"
    assert not record.primary.ok
    assert record.secondary.ok
    assert gw.issue().source == "secondary"


def test_both_down_marks_unsynced_but_keeps_issuing(sources):
    primary, secondary = sources
    gw = GatewayClock(
        _endpoint("primary", primary),
        _endpoint("secondary", secondary),
        probe_timeout=0.3,
    )
    gw.run_round()
    first = gw.issue()
    assert first.synchronized
    primary.configure(stopped=True)
    secondary.configure(stopped=True)
    record = gw.run_round()
    assert record.chosen is None
    later = gw.issue()
    assert not later.synchronized
    assert later.source == "unsynced"
    assert later.timestamp >= first.timestamp


def test_before_first_calibration_issuance_unavailable(sources):
    primary, secondary = sources
    primary.configure(stopped=True)
    secondary.configure(stopped=True)
    gw = GatewayClock(
        _endpoint("primary", primary),
        _endpoint("secondary", secondary),
        probe_timeout=0.3,
    )
    with pytest.raises(NotCalibrated):
        gw.issue()
    gw.run_round()
    with pytest.raises(NotCalibrated):
        gw.issue()


def test_late_secondary_reply_in_same_round_is_discarded(sources):
    """A secondary answer arriving after the round deadline must not be used."""

    primary, secondary = sources
    primary.configure(stopped=True)
    # Secondary delay longer than probe timeout => late answer.
    secondary.configure(delay_seconds=0.6)
    gw = GatewayClock(
        _endpoint("primary", primary),
        _endpoint("secondary", secondary),
        probe_timeout=0.3,
    )
    record = gw.run_round()
    assert record.chosen is None
    assert not record.secondary.ok
    with pytest.raises(NotCalibrated):
        gw.issue()


def test_issued_timestamps_never_go_backwards_across_source_switch(sources):
    primary, secondary = sources
    gw = GatewayClock(
        _endpoint("primary", primary),
        _endpoint("secondary", secondary),
        probe_timeout=0.3,
    )
    gw.run_round()
    values = [gw.issue().timestamp for _ in range(3)]
    primary.configure(stopped=True)
    switch_record = gw.run_round()
    assert switch_record.chosen == "secondary"
    values.append(gw.issue().timestamp)
    for _ in range(20):
        time.sleep(0.1)
        values.append(gw.issue().timestamp)
    assert all(b >= a for a, b in zip(values, values[1:]))


def test_catch_up_to_two_second_slow_secondary_within_five_seconds(sources):
    primary, secondary = sources
    gw = GatewayClock(
        _endpoint("primary", primary),
        _endpoint("secondary", secondary),
        probe_timeout=0.3,
    )
    gw.run_round()
    gw.issue()
    primary.configure(stopped=True)
    switch_record = gw.run_round()
    assert switch_record.chosen == "secondary"
    switch_at = time.monotonic()
    while time.monotonic() - switch_at < 5.0:
        stamp = gw.issue()
        if abs(stamp.residual) <= 0.100 and not stamp.slew:
            break
        time.sleep(0.05)
    assert time.monotonic() - switch_at < 5.0
    assert abs(gw.status()["residual"]) <= 0.100
