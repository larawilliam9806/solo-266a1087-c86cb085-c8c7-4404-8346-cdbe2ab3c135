"""Tests for continuous issuance numbering and the JSON forensic package.

Covers the core acceptance requirements:

* every issuance gets a gapless server-side sequence number;
* a package range contains both endpoints and, per issuance, the round that
  was effective at issuance plus the last successful calibration round,
  each with full per-source probe details;
* after a dual-source timeout the timeout round and the last calibration
  round remain in the package even after both leave the rolling probe list;
* a range missing even one retained issuance is rejected with the current
  available range;
* exports stay consistent while the tables keep rolling concurrently;
* the HTTP contract (canonical + alias params, 409 body, attachment).
"""

from __future__ import annotations

import json
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app.forensics import ForensicRangeUnavailable
from app.gateway import Endpoint, GatewayClock
from app.main import create_app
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


def _make_gw(sources, *, history_limit=500, issued_log_limit=500, timeout=0.3):
    primary, secondary = sources
    return GatewayClock(
        _endpoint("primary", primary),
        _endpoint("secondary", secondary),
        probe_timeout=timeout,
        probe_interval=1.0,
        history_limit=history_limit,
        issued_log_limit=issued_log_limit,
    )


# ----- numbering ----------------------------------------------------------
def test_issuance_seq_is_continuous_and_state_range(sources):
    gw = _make_gw(sources)
    gw.run_round()
    seqs = [gw.issue().seq for _ in range(4)]
    assert seqs == [1, 2, 3, 4]
    rng = gw.issued_range()
    assert rng == {"first_seq": 1, "last_seq": 4, "retained": 4, "capacity": 500}
    # The public log entries carry the same sequence numbers.
    assert [e["seq"] for e in gw.issued(limit=10)] == [1, 2, 3, 4]
    assert all("accepted_at" in e for e in gw.issued(limit=10))
    # Round numbers are an independent continuous stream.
    assert [r["seq"] for r in gw.rounds(limit=10)] == [1]


def test_round_seq_advances_under_concurrent_rounds(sources):
    gw = _make_gw(sources, timeout=0.2)
    gw.run_round()
    records = [gw.run_round() for _ in range(5)]
    assert [r.seq for r in records] == [2, 3, 4, 5, 6]


# ----- package content ----------------------------------------------------
def test_package_contains_effective_round_and_last_calibration_details(sources):
    gw = _make_gw(sources)
    first_round = gw.run_round()
    assert first_round.chosen == "primary"
    stamp = gw.issue()
    assert stamp.seq == 1

    pkg = gw.forensics_package(1, 1)
    # The package itself is plain JSON-serializable at acceptance.
    json.dumps(pkg)
    assert pkg["format"] == "time-gateway-forensic-package"
    assert pkg["range"] == {"from_seq": 1, "to_seq": 1, "inclusive": True, "count": 1}
    assert pkg["server_accepted_at"] > 0

    item = pkg["issuances"][0]
    assert item["seq"] == 1
    assert item["stamp"]["seq"] == 1
    assert item["stamp"]["timestamp"] == stamp.timestamp
    assert item["accepted_at"] == stamp.accepted_at

    effective = item["effective_round"]
    calibration = item["last_calibration_round"]
    # Right after boot the effective round and the last calibration are the
    # same (first successful) round.
    assert effective["seq"] == first_round.seq == 1
    assert calibration["seq"] == first_round.seq == 1
    assert effective["chosen"] == "primary"
    assert effective["reason"]
    for round_doc in (effective, calibration):
        p = round_doc["primary"]
        s = round_doc["secondary"]
        assert p["name"] == "primary" and s["name"] == "secondary"
        assert p["ok"] is True
        # Full probe detail beyond the rolling table's ok/offset/rtt summary.
        for key in ("ok", "offset", "rtt", "arrived_mono", "server_epoch_at_arrival"):
            assert key in p and key in s
        assert p["rtt"] is not None and p["rtt"] > 0
        assert p["server_epoch_at_arrival"] is not None
        assert round_doc["started_at"] is not None


def test_range_package_includes_both_endpoints_in_order(sources):
    gw = _make_gw(sources)
    gw.run_round()
    for _ in range(6):
        gw.issue()
    pkg = gw.forensics_package(2, 5)
    assert [i["seq"] for i in pkg["issuances"]] == [2, 3, 4, 5]
    assert pkg["range"]["count"] == 4
    assert pkg["range"]["from_seq"] == 2 and pkg["range"]["to_seq"] == 5


# ----- dual-source timeout + eviction -------------------------------------
def test_dual_timeout_round_and_last_calibration_survive_eviction(sources):
    primary, secondary = sources
    gw = _make_gw(sources, history_limit=4, issued_log_limit=30, timeout=0.2)

    # Round 1: healthy primary calibration; issuances 1..2 reference it.
    cal_round = gw.run_round()
    assert cal_round.seq == 1 and cal_round.chosen == "primary"
    gw.issue()  # seq 1 -> effective r1, calibration r1
    gw.issue()  # seq 2 -> effective r1, calibration r1

    # Dual-source timeout rounds 2..4 (sources stopped).
    primary.configure(stopped=True)
    secondary.configure(stopped=True)
    gw.run_round()  # seq 2 timeout
    timeout_r3 = gw.run_round()  # seq 3 timeout
    assert timeout_r3.seq == 3 and timeout_r3.chosen is None
    gw.issue()  # seq 3 -> effective r3 (latest completed), calibration r1
    timeout_r4 = gw.run_round()  # seq 4 timeout
    assert timeout_r4.seq == 4 and timeout_r4.chosen is None
    gw.issue()  # seq 4 -> effective r4, calibration r1

    # Roll the probe list far enough to evict rounds 1 and 4 (capacity 4).
    for _ in range(4):
        gw.run_round()  # seq 5..8, all timeouts
    assert [h["seq"] for h in gw.history] == [5, 6, 7, 8]
    assert gw.rounds_range()["first_seq"] == 5

    # The timeout-era issuances are still within the issuance log horizon.
    rng = gw.issued_range()
    assert rng["first_seq"] == 1 and rng["last_seq"] == 4

    # Package for seq 4: the latest timeout round (r4) is the effective round
    # and r1 is the last successful calibration -- both fully detailed even
    # though neither is in the rolling probe list anymore.
    pkg = gw.forensics_package(4, 4)
    item = pkg["issuances"][0]
    eff = item["effective_round"]
    cal = item["last_calibration_round"]
    assert eff["seq"] == 4
    assert eff["chosen"] is None
    assert "both sources timed out" in eff["reason"]
    assert eff["primary"]["ok"] is False and eff["secondary"]["ok"] is False
    assert eff["primary"]["offset"] is None and eff["secondary"]["rtt"] is None
    assert cal["seq"] == 1
    assert cal["chosen"] == "primary"
    assert cal["primary"]["ok"] is True
    assert cal["primary"]["server_epoch_at_arrival"] is not None

    # Seq 3 links to timeout round 3 (also evicted later) and calibration r1.
    pkg3 = gw.forensics_package(3, 3)
    item3 = pkg3["issuances"][0]
    assert item3["effective_round"]["seq"] == 3
    assert item3["effective_round"]["chosen"] is None
    assert item3["last_calibration_round"]["seq"] == 1

    # The archive still physically retains the two evicted-but-referenced
    # rounds, while an unreferenced evicted round (r2) was reclaimed and the
    # rounds still in the probe list (r5..r8) are retained.
    archived = set(gw._archive.rounds)
    assert 1 in archived and 3 in archived and 4 in archived
    assert {5, 6, 7, 8} <= archived
    assert 2 not in archived  # rolled out and no issuance references it


# ----- range rejection ----------------------------------------------------
def test_range_missing_one_record_is_rejected_with_available_range(sources):
    gw = _make_gw(sources, issued_log_limit=5)
    gw.run_round()
    for _ in range(8):
        gw.issue()  # seqs 1..8; log keeps 4..8

    with pytest.raises(ForensicRangeUnavailable) as excinfo:
        gw.forensics_package(1, 8)
    exc = excinfo.value
    assert exc.kind == "range_not_fully_available"
    assert exc.available_range == {
        "first_seq": 4,
        "last_seq": 8,
        "retained": 5,
        "capacity": 5,
    }
    body = exc.error_body()
    assert body["available_range"]["first_seq"] == 4
    assert "4–8" in body["message"] or "4-8" in body["message"]

    # A fully available range (including both ends) still works.
    pkg = gw.forensics_package(4, 8)
    assert [i["seq"] for i in pkg["issuances"]] == [4, 5, 6, 7, 8]

    # Tail overshoot is rejected too.
    with pytest.raises(ForensicRangeUnavailable) as exc2:
        gw.forensics_package(7, 9)
    assert exc2.value.available_range["last_seq"] == 8

    # Reversed range is a 400-class error with the horizon attached.
    with pytest.raises(ForensicRangeUnavailable) as exc3:
        gw.forensics_package(8, 7)
    assert exc3.value.kind == "invalid_order"


def test_empty_log_range_reports_no_records(sources):
    gw = _make_gw(sources)
    with pytest.raises(ForensicRangeUnavailable) as excinfo:
        gw.forensics_package(1, 1)
    assert excinfo.value.available_range["first_seq"] is None
    assert excinfo.value.available_range["last_seq"] is None


# ----- concurrency / rolling during export --------------------------------
def test_exports_stay_consistent_while_tables_roll(sources):
    primary, secondary = sources
    gw = _make_gw(sources, history_limit=6, issued_log_limit=12, timeout=0.15)
    gw.run_round()  # calibrate on primary (round 1)
    primary.configure(stopped=True)
    secondary.configure(stopped=True)  # everything after is dual-timeout

    errors: list[BaseException] = []
    stop = threading.Event()

    def writer() -> None:
        i = 0
        while not stop.is_set():
            try:
                if i % 3 == 0:
                    gw.run_round()
                else:
                    gw.issue()
            except BaseException as exc:  # noqa: BLE001 - recorded for assertion
                errors.append(exc)
            i += 1

    thread = threading.Thread(target=writer, name="forensic-roller", daemon=True)
    thread.start()
    try:
        deadline = time.time() + 2.5
        exports = 0
        while time.time() < deadline:
            rng = gw.issued_range()
            if rng["first_seq"] is not None:
                try:
                    pkg = gw.forensics_package(rng["first_seq"], rng["last_seq"])
                except ForensicRangeUnavailable:
                    # The horizon moved between reading the range and the
                    # snapshot; that is the documented rejection path.
                    continue
                exports += 1
                assert len(pkg["issuances"]) == (
                    rng["last_seq"] - rng["first_seq"] + 1
                )
                for item in pkg["issuances"]:
                    eff = item["effective_round"]
                    cal = item["last_calibration_round"]
                    assert eff["primary"] is not None and eff["secondary"] is not None
                    assert cal["chosen"] in {"primary", "secondary"}
                    assert cal["primary"]["ok"] is True
                json.dumps(pkg)
            time.sleep(0.005)
        assert exports > 0
    finally:
        stop.set()
        thread.join(timeout=3)

    assert not errors, errors
    # Final atomic snapshot of the current horizon must be fully resolvable.
    rng = gw.issued_range()
    pkg = gw.forensics_package(rng["first_seq"], rng["last_seq"])
    assert len(pkg["issuances"]) == rng["retained"]


# ----- HTTP contract ------------------------------------------------------
@pytest.fixture
def client(sources):
    primary, secondary = sources
    app = create_app(
        primary_source=primary,
        secondary_source=secondary,
        start_probing=False,
        history_limit=8,
        issued_log_limit=12,
    )
    with TestClient(app) as client:
        client.post("/api/probe")  # calibrate
        yield client


def test_state_exposes_continuous_issued_numbers_and_ranges(client):
    for _ in range(3):
        res = client.get("/api/time")
        assert res.status_code == 200
        assert "seq" in res.json()
    state = client.get("/api/state").json()
    seqs = [e["seq"] for e in state["issued"]]
    assert seqs == sorted(seqs) and seqs[-1] >= 3
    assert state["issued_range"]["first_seq"] == 1
    assert state["issued_range"]["last_seq"] == seqs[-1]
    assert state["rounds_range"]["capacity"] == 8
    assert all("seq" in r for r in state["rounds"])


def test_forensics_endpoint_downloads_package_with_attachment(client):
    for _ in range(3):
        client.get("/api/time")
    res = client.get("/api/forensics", params={"from_seq": 1, "to_seq": 3})
    assert res.status_code == 200
    assert "attachment" in res.headers.get("content-disposition", "")
    assert "time-gateway-forensics-1-3.json" in res.headers["content-disposition"]
    pkg = res.json()
    assert [i["seq"] for i in pkg["issuances"]] == [1, 2, 3]
    for item in pkg["issuances"]:
        assert item["effective_round"]["primary"] is not None
        assert item["last_calibration_round"]["secondary"] is not None


def test_forensics_endpoint_accepts_aliases_and_rejects_gaps(client):
    for _ in range(2):
        res = client.get("/api/time")
        assert res.status_code == 200

    res = client.get("/api/forensics", params={"from": 1, "to": 1})
    assert res.status_code == 200
    assert res.json()["range"]["from_seq"] == 1

    res = client.get("/api/forensics", params={"start": 1, "end": 2})
    assert res.status_code == 200

    # One record missing -> 409 with the current available range.
    res = client.get("/api/forensics", params={"from_seq": 1, "to_seq": 999})
    assert res.status_code == 409
    body = res.json()
    assert body["error"] == "range_not_fully_available"
    assert body["available_range"]["first_seq"] == 1
    assert body["available_range"]["last_seq"] == 2

    # Missing parameters -> 400.
    res = client.get("/api/forensics")
    assert res.status_code == 400
    assert res.json()["error"] == "missing_range"

    # Reversed -> 400.
    res = client.get("/api/forensics", params={"from_seq": 5, "to_seq": 1})
    assert res.status_code == 400


def test_page_contains_forensic_controls(client):
    html = client.get("/").text
    assert "取证包" in html
    assert 'id="forensic-from"' in html
    assert 'id="forensic-to"' in html
    assert 'id="forensic-download"' in html
    assert "forensics" in html
